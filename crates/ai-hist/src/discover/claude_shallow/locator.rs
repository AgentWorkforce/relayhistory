//! Evidence for retiring a provisional parent binding at a Claude fork's path.
use crate::discover::{self as discovery, ScanEnv, ShallowSession, ShallowSessionProvider};
use crate::ingest::transcript_cursor::{
    committed_prefix_matches, whole_file_cursor, TranscriptFileCursor,
};
use anyhow::Result;
use std::path::Path;

// A read-time hint; removed before persisting the source stamp.
pub(super) const CONFIRMED_OWNER: &str = ":claude-confirmed-owner";
const PROVISIONAL: &str = ":claude-provisional:";

pub(super) fn provisional_parts(stamp: &str) -> Option<(&str, &str)> {
    stamp.split_once(PROVISIONAL)
}

// Only a file attributed to a different session than its filename needs an
// append witness. Use the cursor's bounded digest and its file identity.
pub(super) fn provisional_stamp(
    scan: &ScanEnv<'_>,
    path: &Path,
    raw: &str,
    basis: String,
) -> String {
    let Ok((cursor, bytes)) = whole_file_cursor(path) else {
        return basis;
    };
    scan.note_open();
    scan.note_bytes(bytes);
    if format!("{}:{}", cursor.mtime_ns, cursor.size) != raw {
        return basis;
    }
    match serde_json::to_string(&cursor) {
        Ok(encoded) => format!("{basis}{PROVISIONAL}{encoded}"),
        Err(_) => basis,
    }
}

fn same_generation(previous: &str, path: &Path) -> bool {
    // A pre-upgrade stat alone cannot distinguish a reused path. Keep that
    // historical observation until the scanner can tie it to a generation.
    let Some((_, encoded)) = provisional_parts(previous) else {
        return false;
    };
    let Ok(cursor) = serde_json::from_str::<TranscriptFileCursor>(encoded) else {
        return false;
    };
    committed_prefix_matches(&cursor, path).valid
}

// Two historical sessions can legitimately retain a reused pathname. When a
// locator lookup selects the provisional alias, prefer the filename's owner
// only if its available observation covers this locator and the current stamp.
pub(in crate::discover) fn preferred_cached_owner(
    conn: &rusqlite::Connection,
    provider: &dyn ShallowSessionProvider,
    candidate: &discovery::Candidate,
    cached: Option<(String, Option<String>)>,
) -> Result<Option<(String, Option<String>)>> {
    use rusqlite::OptionalExtension;

    let Some((selected, _)) = &cached else {
        return Ok(cached);
    };
    if candidate.session_id.is_some() || !super::local_provider(provider) {
        return Ok(cached);
    }
    let path = Path::new(&candidate.locator);
    let Some(owner) = path.file_stem().and_then(|s| s.to_str()) else {
        return Ok(cached);
    };
    if selected == owner || crate::ingest::is_claude_sidecar_file(path) {
        return Ok(cached);
    }
    let verified: Option<String> = conn
        .prepare_cached(
            "SELECT o.source_stamp FROM session_observations o
         JOIN sessions s ON s.source=o.source AND s.session_id=o.session_id
         WHERE o.source='claude' AND o.session_id=?1 AND o.location='local'
           AND o.connector_id='claude' AND o.connector_instance='default'
           AND o.raw_locator=?2 AND o.access_state='available' AND o.source_stamp IS NOT NULL",
        )?
        .query_row(rusqlite::params![owner, candidate.locator], |r| r.get(0))
        .optional()?;
    if let Some(stamp) =
        verified.filter(|s| super::same_transcript(s, &discovery::stored_stamp(&candidate.stamp)))
    {
        return Ok(Some((owner.to_owned(), Some(stamp))));
    }
    Ok(cached)
}

// Before native evidence arrived, the only visible id may have been the
// parent's. Retire that binding in this window's transaction while retaining
// the parent's historical session and observations from any other source.
pub(super) fn retire_inherited_locator(
    conn: &rusqlite::Connection,
    provider: &dyn ShallowSessionProvider,
    row: &ShallowSession,
    base: &str,
) -> Result<()> {
    let Some(path) = row.raw_path.as_deref() else {
        return Ok(());
    };
    let mut query = conn.prepare_cached(
        "SELECT session_id, source_stamp FROM session_observations
         WHERE source='claude' AND location='local' AND connector_id='claude'
           AND connector_instance='default' AND access_state='available'
           AND raw_locator=?1 AND session_id<>?2 AND source_stamp IS NOT NULL",
    )?;
    let rows = query
        .query_map(rusqlite::params![path, row.session_id], |record| {
            Ok((record.get::<_, String>(0)?, record.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !rows.is_empty()
        && !crate::file_stamp_and_modified(Path::new(path)).is_ok_and(|(raw, _)| {
            base.split_once(':')
                .is_some_and(|(_, scanned)| scanned == raw)
        })
    {
        return Ok(());
    }
    for (id, previous) in rows {
        if !same_generation(&previous, Path::new(path)) {
            continue;
        }
        let key = discovery::observation_key(provider, "claude", &id);
        crate::observations::set_access(conn, &key, "unavailable")?;
        conn.execute(
            "UPDATE sessions SET raw_path=NULL WHERE source='claude' AND session_id=?1 AND raw_path=?2",
            rusqlite::params![id, path],
        )?;
        discovery::observed_stamps::note_observation(conn, provider, "claude", &id, path);
    }
    Ok(())
}
