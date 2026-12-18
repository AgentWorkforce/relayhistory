//! A prompt can span several text blocks. Track the provider record key
//! (session, message UUID) behind its anonymous history projection.

use super::*;

pub(in crate::ingest) fn record(
    conn: &Connection,
    locator: Option<&str>,
    uuid: &str,
    history_id: i64,
) -> Result<()> {
    let mut insert = conn.prepare_cached(
        "INSERT INTO claude_project_prompts(locator, history_id, owner, message_uuid)
         SELECT ?1, id, session_id, ?3 FROM history
         WHERE id=?2 AND source='claude' AND session_id IS NOT NULL",
    )?;
    insert.execute(params![locator, history_id, uuid])?;
    Ok(())
}

/// Only affirmative replay can supersede a prompt. An omitted record may
/// simply have been compacted away. Claude can also reuse a UUID at another
/// timestamp, so preserve those distinct historical observations.
pub(in crate::ingest) fn reconcile(
    conn: &Connection,
    session: &str,
    uuid: &str,
    ts: i64,
    current: Option<&str>,
) -> Result<()> {
    let mut query = conn.prepare_cached(
        "SELECT h.prompt FROM claude_project_prompts p CROSS JOIN history h ON h.id=p.history_id
         WHERE p.owner=?1 AND p.message_uuid=?2 AND h.timestamp_ms=?3 AND h.prompt IS NOT ?4
           AND h.session_id=p.owner AND p.flat_observed=0",
    )?;
    let old = query
        .query_map(params![session, uuid, ts, current], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for prompt in old {
        retire_claude_history_row(conn, session, uuid, ts, &prompt)?;
    }
    Ok(())
}

/// Flat history may arrive before, during or after the project capture.
pub(in crate::ingest) fn remember_flat_collision(
    conn: &Connection,
    entry: &HistoryEntry,
) -> Result<()> {
    crate::source_intake::retirement::reclaim_claude_prompt(
        conn,
        entry.timestamp_ms,
        &entry.prompt,
    )?;
    let mut lookup = conn.prepare_cached(
        "SELECT h.id, p.locator IS NULL FROM history h JOIN claude_project_prompts p ON p.history_id=h.id
         WHERE h.source='claude' AND h.event_uid IS NULL AND h.timestamp_ms=?1 AND h.prompt=?2 AND p.flat_observed=0",
    )?;
    let id: Option<(i64, bool)> = lookup
        .query_row(params![entry.timestamp_ms, entry.prompt], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    if let Some((id, detached)) = id {
        conn.prepare_cached(
            "INSERT OR IGNORE INTO claude_pending_flat_prompts(history_id,session_id,project,prompt_hash)
             VALUES(?1,?2,?3,?4)",
        )?.execute(params![id, entry.session_id, entry.project, entry.prompt_hash])?;
        if detached {
            restore_flat_observation(conn, id)?;
        }
    }
    Ok(())
}

pub(in crate::ingest) fn restore_flat_observation(conn: &Connection, id: i64) -> Result<bool> {
    let restored = conn.prepare_cached(
        "UPDATE history SET (session_id,project,prompt_hash)=(
             SELECT session_id,project,prompt_hash FROM claude_pending_flat_prompts WHERE history_id=?1)
         WHERE id=?1 AND source='claude' AND event_uid IS NULL
           AND EXISTS(SELECT 1 FROM claude_pending_flat_prompts WHERE history_id=?1)",
    )?.execute([id])?;
    if restored != 0 {
        // Even a flat observation with the same session ID must survive a
        // later control-kind reclassification by the regular reader.
        conn.prepare_cached(
            "UPDATE claude_project_prompts SET locator=NULL, flat_observed=1 WHERE history_id=?1",
        )?
        .execute([id])?;
        conn.prepare_cached("DELETE FROM claude_pending_flat_prompts WHERE history_id=?1")?
            .execute([id])?;
    }
    Ok(restored != 0)
}

/// Leave the native identity tied to history, independent of the cursor.
/// Regular-reader fallback can be interrupted after the locator is gone.
pub(crate) fn settle(conn: &Connection, locator: &str) -> Result<bool> {
    let mut select = conn.prepare_cached(
        "SELECT p.history_id,f.history_id IS NOT NULL FROM claude_project_prompts p
         LEFT JOIN claude_pending_flat_prompts f USING(history_id)
         WHERE p.locator=?1 ORDER BY p.history_id LIMIT ?2",
    )?;
    let rows = select
        .query_map(params![locator, JSONL_CHUNK_LINES], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut detach =
        conn.prepare_cached("UPDATE claude_project_prompts SET locator=NULL WHERE history_id=?1")?;
    for &(id, flat) in &rows {
        check_capture_cancelled()?;
        if flat {
            restore_flat_observation(conn, id)?;
        } else {
            detach.execute([id])?;
        }
    }
    Ok(rows.len() < JSONL_CHUNK_LINES)
}
