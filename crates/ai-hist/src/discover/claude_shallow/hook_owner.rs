//! Keep the owner proven by a complete hook snapshot when a bounded read sees only its parent.
use super::{locator, read_claude_shallow, Candidate, ShallowSession, RETRY, SETTLED};
use crate::discover::{read_bounded_jsonl, DiscoveryEnv, ShallowSessionProvider};
use crate::ingest::transcript_cursor::{
    file_identity, prefix_window_digest_of, TranscriptFileCursor,
};
use anyhow::Result;
use std::{fs::Metadata, path::Path};

pub(super) const HOOK_OWNER: &str = ":claude-hook-owner:";

pub(super) fn snapshot_stamp(basis: &str, metadata: &Metadata, bytes: &[u8]) -> Result<String> {
    let size = metadata.len();
    if size != bytes.len() as u64 {
        return Ok(format!(
            "{}{RETRY}",
            basis.strip_suffix(SETTLED).unwrap_or(basis)
        ));
    }
    let (device, inode) = file_identity(metadata);
    let cursor = TranscriptFileCursor {
        device,
        inode,
        size,
        offset: size,
        mtime_ns: crate::ingest::metadata_mtime_ns(metadata),
        prefix_hash: prefix_window_digest_of(bytes, size)?,
        ..Default::default()
    };
    Ok(format!(
        "{basis}{HOOK_OWNER}{}",
        serde_json::to_string(&cursor)?
    ))
}

// A native-store change or an append can require a new shallow read even if
// the previously captured fork record is still in this file. Apply its owner
// to the bounded metadata only while the original snapshot prefix matches.
// File and parse errors belong to the candidate read. Catalog errors propagate
// to the caller so that a failed database operation still rolls back the window.
pub(in crate::discover) fn recover_hook_owner(
    env: &DiscoveryEnv<'_>,
    provider: &dyn ShallowSessionProvider,
    candidate: &Candidate,
    read: &mut Result<Option<ShallowSession>>,
) -> Result<()> {
    let Ok(Some(row)) = read else { return Ok(()) };
    if !super::local_provider(provider) || candidate.session_id.is_some() {
        return Ok(());
    }
    let Some(read_stamp) = row.source_stamp.as_deref() else {
        return Ok(());
    };
    let provisional = read_stamp.split_once(locator::PROVISIONAL);
    let basis = if let Some((basis, _)) = provisional {
        basis
    } else if let Some(basis) = read_stamp.strip_suffix(locator::CONFIRMED_OWNER) {
        basis
    } else if read_stamp.ends_with(super::VERIFIED_FORK) {
        read_stamp
    } else {
        return Ok(());
    };
    let path = Path::new(&candidate.locator);
    let Some(owner) = crate::ingest::claude_primary_stem(path) else {
        return Ok(());
    };
    let Some(stamp) = locator::owner_stamp(env.conn(), &owner, &candidate.locator)? else {
        return Ok(());
    };
    let Some((_, encoded)) = stamp.split_once(HOOK_OWNER) else {
        return Ok(());
    };
    let scan = env.scan();
    let recovered = if provisional.is_some() {
        match read_bounded_jsonl(&scan, path)
            .and_then(|bounded| read_claude_shallow(candidate, path, &bounded, (Some(owner), true)))
        {
            Ok(owned) => owned,
            Err(error) => {
                *read = Err(error);
                return Ok(());
            }
        }
    } else {
        None
    };
    if locator::same_generation(&scan, &stamp, HOOK_OWNER, path) {
        let stamp = format!("{basis}{HOOK_OWNER}{encoded}");
        if let Some(owned) = recovered {
            *row = owned;
        } else if provisional.is_some() {
            return Ok(());
        }
        row.source_stamp = Some(stamp);
    }
    Ok(())
}
