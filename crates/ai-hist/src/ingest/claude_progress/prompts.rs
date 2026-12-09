//! Track prompt projections created by this provisional project transcript.

use super::*;

pub(in crate::ingest) enum Note {
    Inserted(i64),
    Retained(i64, String),
}

/// The flat log owns an independent observation even if the anonymous key
/// was already inserted by a provisional project transcript.
pub(in crate::ingest) fn remember_flat_collision(
    conn: &Connection,
    entry: &HistoryEntry,
) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO claude_pending_flat_prompts(locator,history_id,session_id,project,prompt_hash)
         SELECT p.locator,h.id,?3,?4,?5 FROM history h
         JOIN claude_pending_prompts p ON p.history_id=h.id
         WHERE h.source='claude' AND h.event_uid IS NULL AND h.timestamp_ms=?1 AND h.prompt=?2
         ON CONFLICT DO NOTHING",
    )?
    .execute(params![
        entry.timestamp_ms,
        entry.prompt,
        entry.session_id,
        entry.project,
        entry.prompt_hash,
    ])?;
    Ok(())
}

pub(in crate::ingest) fn restore_flat_observation(
    conn: &Connection,
    history_id: i64,
    session: &str,
) -> Result<bool> {
    let restored = conn
        .prepare_cached(
            "UPDATE history SET (session_id,project,prompt_hash)=(
             SELECT f.session_id,f.project,f.prompt_hash FROM claude_pending_flat_prompts f
             WHERE f.history_id=history.id ORDER BY f.locator LIMIT 1)
         WHERE id=?1 AND source='claude' AND event_uid IS NULL AND session_id=?2
           AND EXISTS(SELECT 1 FROM claude_pending_flat_prompts f WHERE f.history_id=history.id)",
        )?
        .execute(params![history_id, session])?;
    Ok(restored != 0)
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

/// Retire project-only prompts only after a complete generation replay. When
/// abandoning a walk, release its claims and keep the historical evidence.
pub(super) fn settle(conn: &Connection, locator: &str, generation: Option<i64>) -> Result<bool> {
    let mut select = conn.prepare_cached(
        "SELECT p.history_id,p.generation,p.owner,f.history_id IS NOT NULL
         FROM claude_pending_prompts p LEFT JOIN claude_pending_flat_prompts f
              ON f.locator=p.locator AND f.history_id=p.history_id
         WHERE p.locator=?1 ORDER BY p.history_id LIMIT ?2",
    )?;
    let rows = select
        .query_map(params![locator, JSONL_CHUNK_LINES], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut forget = conn
        .prepare_cached("DELETE FROM claude_pending_prompts WHERE locator=?1 AND history_id=?2")?;
    let mut find = conn.prepare_cached(
        "SELECT timestamp_ms,prompt FROM history
         WHERE id=?1 AND source='claude' AND session_id=?2 AND event_uid IS NULL",
    )?;
    for (id, seen, owner, flat) in &rows {
        check_capture_cancelled()?;
        if *flat {
            // Retain the separately observed flat entry before dropping its
            // bookkeeping, even if this generation saw the same project prompt.
            restore_flat_observation(conn, *id, owner)?;
        } else if generation.is_some_and(|generation| generation != *seen) {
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
