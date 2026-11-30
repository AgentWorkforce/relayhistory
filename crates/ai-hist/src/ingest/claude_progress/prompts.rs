//! Track prompt projections created by this provisional project transcript.

use super::*;

pub(in crate::ingest) enum Note {
    Inserted(i64),
    Retained(i64, String),
}

pub(in crate::ingest) fn record(
    conn: &Connection,
    locator: &str,
    generation: i64,
    notes: Vec<Note>,
) -> Result<()> {
    let mut insert = conn.prepare_cached(
        "INSERT INTO claude_pending_prompts(locator, history_id, owner, generation)
         SELECT ?1, id, session_id, ?3 FROM history
         WHERE id=?2 AND source='claude' AND session_id IS NOT NULL
         ON CONFLICT DO UPDATE SET generation=excluded.generation",
    )?;
    let mut retained = conn.prepare_cached(
        "UPDATE claude_pending_prompts SET generation=?3
         WHERE locator=?1 AND history_id=(SELECT id FROM history
              WHERE source='claude' AND event_uid IS NULL AND timestamp_ms=?2 AND prompt=?4)",
    )?;
    for note in notes {
        match note {
            Note::Inserted(id) => {
                // A later record in the same slice may have retired it.
                insert.execute(params![locator, id, generation])?;
            }
            Note::Retained(timestamp, prompt) if generation != 0 => {
                retained.execute(params![locator, timestamp, generation, prompt])?;
            }
            Note::Retained(_, _) => {}
        }
    }
    Ok(())
}

pub(super) fn settle(conn: &Connection, locator: &str, generation: i64) -> Result<bool> {
    let mut select = conn.prepare_cached(
        "SELECT history_id, generation, owner FROM claude_pending_prompts
         WHERE locator=?1 ORDER BY history_id LIMIT ?2",
    )?;
    let rows = select
        .query_map(params![locator, JSONL_CHUNK_LINES], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut forget = conn
        .prepare_cached("DELETE FROM claude_pending_prompts WHERE locator=?1 AND history_id=?2")?;
    let mut find = conn.prepare_cached(
        "SELECT timestamp_ms,prompt FROM history
         WHERE id=?1 AND source='claude' AND session_id=?2 AND event_uid IS NULL",
    )?;
    for (id, seen, owner) in &rows {
        check_capture_cancelled()?;
        if *seen != generation {
            let prompt: Option<(i64, String)> = find
                .query_row(params![id, owner], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()?;
            if let Some((timestamp, prompt)) = prompt {
                retire_claude_history_row(conn, owner, timestamp, &prompt)?;
            }
        }
        forget.execute(params![locator, id])?;
    }
    Ok(rows.len() < JSONL_CHUNK_LINES)
}
