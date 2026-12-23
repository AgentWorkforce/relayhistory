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
    // Record native event order so equal-time blocks keep their sequence
    // through export and remote intake.
    let order =
        crate::ingest::native_order::begin(conn, ID, Some(WRITER.string(&entries[0], "id")?))?;
    let inserted = WRITER.write(conn, entries, path, true, refresh_metadata)?;
    order.finish()?;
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
    // The snapshot is complete: a cleared cwd clears the catalog's too, with
    // any identity derived only from that path. Remote, inherited and
    // remote-owned evidence keep theirs.
    let cwd = header["cwd"].as_str();
    if cwd.is_none() {
        conn.execute(
            "UPDATE sessions SET project_key=NULL,project_key_method=NULL,project_key_origin=NULL,repo_url=NULL WHERE source=?1 AND session_id=?2 AND project_key_method='path'",
            rusqlite::params![ID, sid],
        )?;
        conn.execute(
            "UPDATE session_events SET project_key=NULL,project_key_method=NULL WHERE source=?1 AND session_id=?2 AND location='local' AND project_key_method='path'",
            rusqlite::params![ID, sid],
        )?;
    }
    conn.execute(
        "UPDATE sessions SET first_prompt=?3,models_json=?4,cwd=?5 WHERE source=?1 AND session_id=?2 AND (first_prompt IS NOT ?3 OR models_json IS NOT ?4 OR cwd IS NOT ?5)",
        rusqlite::params![ID, sid, first_prompt, models, cwd],
    )?;
    Ok(())
}

/// Every local session currently recorded at `path`.
pub(super) fn recorded(conn: &Connection, path: &Path) -> Result<Vec<String>> {
    let mut stmt = conn.prepare("SELECT session_id FROM sessions WHERE source=?1 AND raw_path=?2 UNION SELECT session_id FROM session_observations WHERE source=?1 AND location='local' AND raw_locator=?2 UNION SELECT session_id FROM session_presences WHERE source=?1 AND location='local' AND raw_locator=?2")?;
    let rows = stmt
        .query_map(rusqlite::params![ID, path.to_string_lossy()], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Retire the local sessions at `path` that a complete snapshot proves are
/// not tasks: tombstoned or message-less in the snapshot (whenever they were
/// admitted, even by a discovery that read them before the delete), or
/// recorded before the scan began and absent from it. A session first
/// admitted after the scan and unknown to its snapshot is left alone.
pub(super) fn retire_absent(
    conn: &Connection,
    path: &Path,
    before: &[String],
    scanned: &storage::Scanned,
) -> Result<()> {
    use std::collections::BTreeSet;
    let before: BTreeSet<_> = before.iter().collect();
    let live: BTreeSet<_> = scanned.live.iter().collect();
    let dead: BTreeSet<_> = scanned.dead.iter().collect();
    for id in recorded(conn, path)? {
        if dead.contains(&id) || (before.contains(&id) && !live.contains(&id)) {
            crate::ingest::check_capture_cancelled()?;
            crate::providers::file_history::retire_local_session(conn, ID, &id)?;
        }
    }
    Ok(())
}
