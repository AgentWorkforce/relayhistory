//! Retirement of the anonymous prompt projections written by older parsers.
use super::*;

/// Anonymous history is unique on (source, timestamp_ms, prompt). Keep a
/// shared projection when its original owner changes, including flat logs,
/// surviving native records and connector snapshots.
pub(super) fn retire_claude_history_row(
    conn: &Connection,
    session_id: &str,
    uuid: &str,
    ts_ms: i64,
    raw: &str,
) -> Result<()> {
    let owned: Option<i64> = conn.query_row(
        "SELECT id FROM history \
         WHERE source = 'claude' AND session_id = ?1 AND timestamp_ms = ?2 AND prompt = ?3 AND event_uid IS NULL \
         AND NOT EXISTS(SELECT 1 FROM claude_project_prompts p WHERE p.history_id=history.id AND p.flat_observed=1)",
        params![session_id, ts_ms, raw],
        |row| row.get(0),
    ).optional()?;
    let Some(history_id) = owned else {
        return Ok(());
    };
    if claude_progress::prompts::restore_flat_observation(conn, history_id)? {
        return Ok(());
    }
    // Reconciliation precedes the event upsert, so the old event for this
    // UUID can still be visible. Transfer its claim to a surviving record
    // so replay of the last contributor can retire the projection too.
    let survivor: Option<String> = conn
        .query_row(
            "SELECT message_id FROM session_events WHERE source='claude'
         AND session_id=?1 AND ts_ms=?2 AND message_id<>?3 AND role='user'
         AND kind='text' AND control_kind IS NULL AND TRIM(text)=?4
         ORDER BY message_id LIMIT 1",
            params![session_id, ts_ms, uuid, raw],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(other) = survivor {
        conn.execute(
            "UPDATE claude_project_prompts SET message_uuid=?1 WHERE history_id=?2",
            params![other, history_id],
        )?;
        return Ok(());
    }
    if crate::source_intake::retirement::retain_claude_prompt(conn, session_id, ts_ms, raw)? {
        conn.execute(
            "DELETE FROM claude_project_prompts WHERE history_id=?1",
            [history_id],
        )?;
        return Ok(());
    }
    let handed_over = conn.execute(
        "UPDATE history SET session_id = ( \
             SELECT e.session_id FROM session_events e \
             WHERE e.source = 'claude' AND e.session_id <> ?1 AND e.ts_ms = ?2 \
               AND e.role = 'user' AND e.kind = 'text' AND e.control_kind IS NULL \
               AND TRIM(e.text) = ?3 \
             ORDER BY e.session_id LIMIT 1), \
           project = COALESCE(( \
             SELECT e.project FROM session_events e \
             WHERE e.source = 'claude' AND e.session_id <> ?1 AND e.ts_ms = ?2 \
               AND e.role = 'user' AND e.kind = 'text' AND e.control_kind IS NULL \
               AND TRIM(e.text) = ?3 \
             ORDER BY e.session_id LIMIT 1), project) \
         WHERE source = 'claude' AND session_id = ?1 AND timestamp_ms = ?2 AND prompt = ?3 AND event_uid IS NULL \
           AND EXISTS( \
             SELECT 1 FROM session_events e \
             WHERE e.source = 'claude' AND e.session_id <> ?1 AND e.ts_ms = ?2 \
               AND e.role = 'user' AND e.kind = 'text' AND e.control_kind IS NULL \
               AND TRIM(e.text) = ?3)",
        params![session_id, ts_ms, raw],
    )?;
    if handed_over == 0 {
        conn.execute(
            "DELETE FROM history \
             WHERE source = 'claude' AND session_id = ?1 AND timestamp_ms = ?2 AND prompt = ?3 AND event_uid IS NULL",
            params![session_id, ts_ms, raw],
        )?;
    }
    Ok(())
}
