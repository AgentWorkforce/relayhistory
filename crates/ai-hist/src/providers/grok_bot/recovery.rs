//! Whether the app's replica still holds everything stored for a session.
//!
//! The app keeps a bounded tail, so a replica hydration accepts can lack
//! entries earlier captures stored. Those exist nowhere else locally.
use super::*;
use std::collections::HashSet;

/// Whether hydrating from `replica` writes back every event and marker stored
/// for `session_id`. The adapter's own writer answers, on `scratch`, an empty
/// store whose transaction is rolled back, so the row ids are never derived a
/// second way. Window markers are left out: they describe a capture, not an
/// entry, and the next capture records its own.
pub(crate) fn restores(
    conn: &Connection,
    scratch: &mut Connection,
    session_id: &str,
    replica: &AcquiredSession,
    path: &Path,
) -> Result<bool> {
    let tx = scratch.transaction()?;
    normalize::write(&tx, &replica.payload, path)?;
    let written = stored(&tx, None)?;
    tx.rollback()?;
    Ok(stored(conn, Some(session_id))?.is_subset(&written))
}

/// The ids of the stored events and entry markers, each with its table, of
/// one session or of every session in the store.
fn stored(conn: &Connection, session_id: Option<&str>) -> Result<HashSet<(bool, String)>> {
    let mut statement = conn.prepare_cached(
        "SELECT 0, event_uid FROM session_events \
         WHERE source=?1 AND (?2 IS NULL OR session_id=?2) \
         UNION ALL \
         SELECT 1, marker_uid FROM session_markers \
         WHERE source=?1 AND (?2 IS NULL OR session_id=?2) \
           AND kind NOT IN ('truncated_tail','lost_tail')",
    )?;
    let rows = statement.query_map(rusqlite::params![ID, session_id], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
