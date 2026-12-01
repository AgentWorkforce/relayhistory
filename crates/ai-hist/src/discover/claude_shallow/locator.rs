//! Evidence for retiring a provisional parent binding at a Claude fork's path.
use super::hook_owner::HOOK_OWNER;
use crate::discover::{
    self as discovery, DiscoveryEnv, ScanEnv, ShallowSession, ShallowSessionProvider,
};
use crate::ingest::transcript_cursor::{
    committed_prefix_matches, whole_file_cursor, TranscriptFileCursor,
};
use anyhow::Result;
use std::path::Path;

// A read-time hint; removed before persisting the source stamp.
pub(super) const CONFIRMED_OWNER: &str = ":claude-confirmed-owner";
pub(super) const PROVISIONAL: &str = ":claude-provisional:";
const SHARED_OWNER: &str = ":claude-shared-owner:";

pub(super) fn stamp_basis(stamp: &str) -> &str {
    stamp
        .split_once(PROVISIONAL)
        .or_else(|| stamp.split_once(SHARED_OWNER))
        .or_else(|| stamp.split_once(HOOK_OWNER))
        .map_or(stamp, |(basis, _)| basis)
}

// Keep file-generation evidence only while the locator is disputed.
pub(super) fn witnessed_stamp(
    scan: &ScanEnv<'_>,
    path: &Path,
    raw: &str,
    basis: &str,
    kind: &str,
) -> Result<String> {
    let (cursor, bytes) = whole_file_cursor(path)?;
    scan.note_open();
    scan.note_bytes(bytes);
    anyhow::ensure!(
        format!("{}:{}", cursor.mtime_ns, cursor.size) == raw
            && crate::file_stamp_and_modified(path)?.0 == raw,
        "Claude transcript changed during discovery"
    );
    let encoded = serde_json::to_string(&cursor)?;
    Ok(format!("{basis}{kind}{encoded}"))
}

pub(super) fn same_generation(scan: &ScanEnv<'_>, previous: &str, kind: &str, path: &Path) -> bool {
    let Some((_, encoded)) = previous.split_once(kind) else {
        return false;
    };
    let Ok(cursor) = serde_json::from_str::<TranscriptFileCursor>(encoded) else {
        return false;
    };
    let check = committed_prefix_matches(&cursor, path);
    if check.bytes_read != 0 {
        scan.note_open();
        scan.note_bytes(check.bytes_read);
    }
    check.valid
}

fn owner_generation(scan: &ScanEnv<'_>, stamp: &str, path: &Path) -> bool {
    let kind = if stamp.contains(HOOK_OWNER) {
        HOOK_OWNER
    } else {
        SHARED_OWNER
    };
    same_generation(scan, stamp, kind, path)
}

pub(super) fn owner_stamp(
    conn: &rusqlite::Connection,
    owner: &str,
    locator: &str,
) -> Result<Option<String>> {
    use rusqlite::OptionalExtension;

    Ok(conn
        .prepare_cached(
            "SELECT o.source_stamp FROM session_observations o
         JOIN sessions s ON s.source=o.source AND s.session_id=o.session_id
         WHERE o.source='claude' AND o.session_id=?1 AND o.location='local'
           AND o.connector_id='claude' AND o.connector_instance='default'
           AND o.raw_locator=?2 AND o.access_state='available' AND o.source_stamp IS NOT NULL",
        )?
        .query_row(rusqlite::params![owner, locator], |r| r.get(0))
        .optional()?)
}

// Two historical sessions can legitimately retain a reused pathname. When a
// locator lookup selects the provisional alias, prefer the filename's owner
// only if its available observation covers this locator and the current stamp.
pub(in crate::discover) fn preferred_cached_owner(
    env: &DiscoveryEnv<'_>,
    provider: &dyn ShallowSessionProvider,
    candidate: &discovery::Candidate,
) -> Result<Option<(String, Option<String>)>> {
    let cached =
        discovery::observed_stamps::observed_candidate_stamp(env.conn(), provider, candidate)?;
    let Some((matched, selected_stamp)) = cached else {
        return Ok(None);
    };
    let selected = (matched.session_id, selected_stamp);
    if candidate.session_id.is_some() || !super::local_provider(provider) {
        return Ok(Some(selected));
    }
    let path = Path::new(&candidate.locator);
    let Some(owner) = path.file_stem().and_then(|s| s.to_str()) else {
        return Ok(Some(selected));
    };
    if crate::ingest::is_claude_sidecar_file(path) {
        return Ok(Some(selected));
    }
    if !matched.shared {
        if let Some(stamp) = selected
            .1
            .as_deref()
            .filter(|s| s.contains(SHARED_OWNER) || s.contains(HOOK_OWNER))
        {
            if !owner_generation(&env.scan(), stamp, path) {
                return Ok(None);
            }
        }
        return Ok(Some(selected));
    }

    // A shared path requires the filename owner's generation even if that
    // owner sorts first. Older catalogs may have only its size and mtime.
    let stamp = if selected.0 == owner {
        selected.1
    } else {
        owner_stamp(env.conn(), owner, &candidate.locator)?
    };
    let Some(stamp) = stamp else { return Ok(None) };
    let expected = discovery::stored_stamp(&candidate.stamp);
    Ok(
        (super::same_transcript(&stamp, &expected) && owner_generation(&env.scan(), &stamp, path))
            .then(|| (owner.to_owned(), Some(stamp))),
    )
}

// Before native evidence arrived, the only visible id may have been the
// parent's. Retire that binding in this window's transaction while retaining
// the parent's historical session and observations from any other source.
pub(super) fn reconcile_owner(
    env: &DiscoveryEnv<'_>,
    provider: &dyn ShallowSessionProvider,
    row: &ShallowSession,
    base: &str,
    stamp: &str,
    confirmed: bool,
) -> Result<String> {
    let Some(locator) = row.raw_path.as_deref() else {
        return Ok(stamp.to_owned());
    };
    let path = Path::new(locator);
    if path.file_stem().and_then(|stem| stem.to_str()) != Some(row.session_id.as_str()) {
        return Ok(stamp.to_owned());
    }
    let conn = env.conn();
    let mut query = conn.prepare_cached(
        "SELECT session_id, source_stamp FROM session_observations
         WHERE source='claude' AND location='local' AND connector_id='claude'
           AND connector_instance='default' AND access_state='available'
           AND raw_locator=?1 AND session_id<>?2",
    )?;
    let rows = query
        .query_map(rusqlite::params![locator, row.session_id], |record| {
            Ok((
                record.get::<_, String>(0)?,
                record.get::<_, Option<String>>(1)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(stamp.to_owned());
    }
    let retry_stamp = || format!("{base}{}", super::RETRY);
    let Some((_, scanned)) = base.split_once(':') else {
        return Ok(retry_stamp());
    };
    // Capture the generation once, before retiring aliases. A writer can
    // append after the candidate was enumerated or while its cursor is read.
    let shared_stamp = if stamp.contains(HOOK_OWNER) {
        // Only the validated hook handle can vouch for these bytes. A new
        // cursor taken from the pathname could describe a replacement.
        if !owner_generation(&env.scan(), stamp, path)
            || crate::file_stamp_and_modified(path)
                .ok()
                .map(|s| s.0)
                .as_deref()
                != Some(scanned)
        {
            return Ok(retry_stamp());
        }
        stamp.to_owned()
    } else {
        let Ok(shared) = witnessed_stamp(&env.scan(), path, scanned, stamp, SHARED_OWNER) else {
            return Ok(retry_stamp());
        };
        shared
    };
    let mut shared = false;
    for (id, previous) in rows {
        if !confirmed
            || !previous
                .as_deref()
                .is_some_and(|previous| same_generation(&env.scan(), previous, PROVISIONAL, path))
        {
            shared = true;
            continue;
        }
        // Hydration reads the local presence, which can project an unavailable
        // observation when it is the only one. Clear the disproven locator
        // at its source so projection cannot offer the child's file again.
        crate::observations::upsert_preserving_previews(
            conn,
            &crate::observations::SessionObservation {
                key: discovery::observation_key(provider, "claude", &id),
                raw_locator: None,
                source_stamp: None,
                discovery_state: "shallow".into(),
                access_state: "unavailable".into(),
                updated_ms: crate::now_ms(),
                first_prompt: None,
                last_assistant_text: None,
            },
        )?;
        conn.execute(
            "UPDATE sessions SET raw_path=NULL WHERE source='claude' AND session_id=?1 AND raw_path=?2",
            rusqlite::params![id, locator],
        )?;
        discovery::observed_stamps::note_observation(conn, provider, "claude", &id, locator);
    }
    Ok(if shared {
        shared_stamp
    } else {
        stamp.to_owned()
    })
}
