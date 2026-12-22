//! Aside messages are pi-ai messages, so the projected envelope is written by
//! the shared Pi v3 writer: text, thinking, tool calls and results, per-message
//! usage and markers for every non-message event.
use super::*;
use crate::providers::file_history::pi_v3;
use anyhow::Context;
const WRITER: pi_v3::Writer = pi_v3::Writer {
    source: ID,
    code: "ASIDE",
    retire_locator: false,
    preserve_result_blocks: false,
};

pub(super) fn write(conn: &Connection, payload: &Value, path: &Path) -> Result<usize> {
    let entries = payload["entries"]
        .as_array()
        .context("Aside entries missing")?;
    anyhow::ensure!(!entries.is_empty(), "Aside header missing");
    // Callers normally own a transaction; a direct call still writes atomically.
    let transaction = crate::store::immediate_transaction_if_autocommit(conn)?;
    let shared = {
        let sid = WRITER.string(&entries[0], "id")?;
        crate::providers::shared_evidence::Snapshot::capture(conn, ID, sid)?
    };
    let inserted = WRITER.write(conn, entries, path, true, refresh_metadata)?;
    shared.ensure_unchanged(conn, WRITER.string(&entries[0], "id")?)?;
    if let Some(transaction) = transaction {
        transaction.commit()?;
    }
    Ok(inserted)
}

fn refresh_metadata(conn: &Connection, sid: &str, header: &Value, entries: &[Value]) -> Result<()> {
    let title = header["aside"]["title"].as_str();
    crate::ingest::set_session_title(conn, ID, sid, title)?;
    let first_prompt = pi_v3::first_prompt(entries);
    let models = serde_json::to_string(
        &header["aside"]["model"]
            .as_str()
            .into_iter()
            .collect::<Vec<_>>(),
    )?;
    conn.execute(
        "UPDATE sessions SET first_prompt=?3,models_json=?4 WHERE source=?1 AND session_id=?2 AND (first_prompt IS NOT ?3 OR models_json IS NOT ?4)",
        rusqlite::params![ID, sid, first_prompt, models],
    )?;
    Ok(())
}

/// Retire every local session recorded at `path` that the complete snapshot
/// no longer holds live: deleted in Aside, or gone with its database.
pub(super) fn retire_absent(conn: &Connection, path: &Path, live: &[String]) -> Result<()> {
    let keep = serde_json::to_string(live)?;
    let mut stmt = conn.prepare("SELECT session_id FROM (SELECT session_id FROM sessions WHERE source=?1 AND raw_path=?2 UNION SELECT session_id FROM session_observations WHERE source=?1 AND location='local' AND raw_locator=?2 UNION SELECT session_id FROM session_presences WHERE source=?1 AND location='local' AND raw_locator=?2) WHERE session_id NOT IN (SELECT value FROM json_each(?3))")?;
    let absent = stmt
        .query_map(rusqlite::params![ID, path.to_string_lossy(), keep], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in absent {
        crate::ingest::check_capture_cancelled()?;
        crate::providers::file_history::retire_local_session(conn, ID, &id)?;
    }
    Ok(())
}
