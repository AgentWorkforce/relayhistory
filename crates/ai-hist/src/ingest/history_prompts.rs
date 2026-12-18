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
    let existing: Option<(i64, Option<String>)> = conn
        .prepare_cached(
            "SELECT id, session_id FROM history
             WHERE source='claude' AND timestamp_ms=?1 AND prompt=?2 AND event_uid IS NULL",
        )?
        .query_row(params![ts_ms, raw], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let Some((history_id, current_owner)) = existing else {
        return Ok(());
    };
    if claude_progress::prompts::restore_flat_observation(conn, history_id)? {
        return Ok(());
    }
    conn.prepare_cached(
        "DELETE FROM claude_project_prompts
         WHERE history_id=?1 AND owner=?2 AND message_uuid=?3 AND flat_observed=0",
    )?
    .execute(params![history_id, session_id, uuid])?;
    if current_owner.as_deref() != Some(session_id)
        || conn
            .prepare_cached(
                "SELECT 1 FROM claude_project_prompts WHERE history_id=?1 AND flat_observed=1 LIMIT 1",
            )?
            .exists([history_id])?
    {
        return Ok(());
    }
    // Every contributing native record records its exact normalized prompt
    // claim, including multi-block and deduplicated inserts. Keep the row as
    // long as any other contributor remains, transferring ownership if needed.
    let survivor: Option<(String, String)> = conn
        .prepare_cached(
            "SELECT owner, message_uuid FROM claude_project_prompts
             WHERE history_id=?1
             ORDER BY (owner=?2) DESC, owner, message_uuid LIMIT 1",
        )?
        .query_row(params![history_id, session_id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    if let Some((other_owner, other_uuid)) = survivor {
        if other_owner != session_id {
            conn.prepare_cached(
                "UPDATE history SET session_id=?1,
                   project=COALESCE((
                     SELECT project FROM session_events
                     WHERE source='claude' AND session_id=?1 AND message_id=?2 LIMIT 1
                   ), project)
                 WHERE id=?3",
            )?
            .execute(params![other_owner, other_uuid, history_id])?;
        }
        return Ok(());
    }
    if crate::source_intake::retirement::retain_claude_prompt(conn, session_id, ts_ms, raw)? {
        return Ok(());
    }
    // Pre-EO183 rows in another session may lack a prompt claim; match their
    // complete joined text blocks rather than a single block.
    let legacy_other: Option<(String, String, Option<String>)> = conn
        .prepare_cached(
            "SELECT session_id, message_id, project FROM (
               SELECT session_id, message_id, MIN(project) AS project,
                      GROUP_CONCAT(TRIM(text), char(10)) AS full_prompt
               FROM (
                 SELECT session_id, message_id, project, text FROM session_events
                 WHERE source='claude' AND session_id<>?1 AND ts_ms=?2
                   AND role='user' AND kind='text' AND control_kind IS NULL AND TRIM(text)<>''
                 ORDER BY session_id, message_id, id
               )
               GROUP BY session_id, message_id
             )
             WHERE full_prompt=?3
             ORDER BY session_id, message_id LIMIT 1",
        )?
        .query_row(params![session_id, ts_ms, raw], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?;
    if let Some((other_session, other_uuid, other_project)) = legacy_other {
        conn.prepare_cached(
            "UPDATE history SET session_id=?1, project=COALESCE(?2, project) WHERE id=?3",
        )?
        .execute(params![other_session, other_project, history_id])?;
        claude_progress::prompts::record(conn, None, &other_session, &other_uuid, history_id)?;
        return Ok(());
    }
    conn.execute("DELETE FROM history WHERE id=?1", [history_id])?;
    Ok(())
}
