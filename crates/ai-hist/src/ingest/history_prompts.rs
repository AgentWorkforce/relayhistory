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
    let Some((history_id, current_owner)) = find_anonymous_history(conn, ts_ms, raw)? else {
        return Ok(());
    };
    if claude_progress::prompts::restore_flat_observation(conn, history_id)? {
        return Ok(());
    }
    delete_record_claim(conn, history_id, session_id, uuid)?;
    if current_owner.as_deref() != Some(session_id) || has_flat_claim(conn, history_id)? {
        return Ok(());
    }
    if transfer_tracked_survivor(conn, history_id, session_id)? {
        return Ok(());
    }
    if crate::source_intake::retirement::retain_claude_prompt(conn, session_id, ts_ms, raw)? {
        return Ok(());
    }
    if transfer_legacy_survivor(conn, history_id, session_id, uuid, ts_ms, raw)? {
        return Ok(());
    }
    conn.execute("DELETE FROM history WHERE id=?1", [history_id])?;
    Ok(())
}

fn find_anonymous_history(
    conn: &Connection,
    ts_ms: i64,
    raw: &str,
) -> Result<Option<(i64, Option<String>)>> {
    Ok(conn
        .prepare_cached(
            "SELECT id, session_id FROM history
             WHERE source='claude' AND timestamp_ms=?1 AND prompt=?2 AND event_uid IS NULL",
        )?
        .query_row(params![ts_ms, raw], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?)
}

fn delete_record_claim(
    conn: &Connection,
    history_id: i64,
    session_id: &str,
    uuid: &str,
) -> Result<()> {
    conn.prepare_cached(
        "DELETE FROM claude_project_prompts
         WHERE history_id=?1 AND owner=?2 AND message_uuid=?3 AND flat_observed=0",
    )?
    .execute(params![history_id, session_id, uuid])?;
    Ok(())
}

fn has_flat_claim(conn: &Connection, history_id: i64) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM claude_project_prompts WHERE history_id=?1 AND flat_observed=1 LIMIT 1",
        )?
        .exists([history_id])?)
}

fn transfer_tracked_survivor(conn: &Connection, history_id: i64, session_id: &str) -> Result<bool> {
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
    let Some((other_owner, other_uuid)) = survivor else {
        return Ok(false);
    };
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
    Ok(true)
}

/// Pre-EO183 databases can have user events without prompt claims. Match
/// untracked records by their complete trimmed-block prompt using the exact
/// same whitespace rules as `claude_user_text`, skipping NULL `message_id`s
/// and records whose current projection is already tracked.
fn transfer_legacy_survivor(
    conn: &Connection,
    history_id: i64,
    session_id: &str,
    uuid: &str,
    ts_ms: i64,
    raw: &str,
) -> Result<bool> {
    let mut stmt = conn.prepare_cached(
        "SELECT e.session_id, e.message_id, e.project, e.text FROM session_events e
         WHERE e.source='claude' AND e.ts_ms=?1 AND e.message_id IS NOT NULL
           AND NOT (e.session_id=?2 AND e.message_id=?3)
           AND e.role='user' AND e.kind='text' AND e.control_kind IS NULL
           AND NOT EXISTS(
             SELECT 1 FROM claude_project_prompts p
             WHERE p.owner=e.session_id AND p.message_uuid=e.message_id
           )
         ORDER BY (e.session_id=?2) DESC, e.session_id, e.message_id, e.id",
    )?;
    let rows = stmt
        .query_map(params![ts_ms, session_id, uuid], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let Some((other_session, other_uuid, other_project)) = matching_legacy_record(&rows, raw)
    else {
        return Ok(false);
    };
    if other_session != session_id {
        conn.prepare_cached(
            "UPDATE history SET session_id=?1, project=COALESCE(?2, project) WHERE id=?3",
        )?
        .execute(params![other_session, other_project, history_id])?;
    }
    claude_progress::prompts::record(conn, None, &other_session, &other_uuid, history_id)?;
    Ok(true)
}

fn matching_legacy_record(
    rows: &[(String, String, Option<String>, Option<String>)],
    expected: &str,
) -> Option<(String, String, Option<String>)> {
    let mut index = 0;
    while index < rows.len() {
        let (sid, mid, project, _) = &rows[index];
        let mut blocks = Vec::new();
        while index < rows.len() && rows[index].0 == *sid && rows[index].1 == *mid {
            if let Some(text) = rows[index].3.as_deref().map(str::trim) {
                if !text.is_empty() {
                    blocks.push(text);
                }
            }
            index += 1;
        }
        if !blocks.is_empty() && blocks.join("\n") == expected {
            return Some((sid.clone(), mid.clone(), project.clone()));
        }
    }
    None
}
