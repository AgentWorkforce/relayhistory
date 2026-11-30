//! Check native timestamp-bucket order after both source walks reach EOF.

use super::*;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Position {
    session: String,
    pub(super) ts_ms: i64,
    pub(super) ordinal: i64,
    pub(super) last_rank: i64,
}

/// The upsert already appends known local ranks in the usual case. Confirm
/// that these ranks agree with the complete native sequence in bounded units.
/// A changed sequence or a retained prior generation uses the existing
/// atomic planner, which also preserves surviving ranks and remote anchors.
pub(super) fn settle(conn: &Connection, locator: &str, progress: &mut Progress) -> Result<bool> {
    if !progress.complete_order || progress.order_verified {
        let removed = conn.execute(
            "DELETE FROM claude_pending_order WHERE position IN
             (SELECT position FROM claude_pending_order WHERE locator=?1 LIMIT ?2)",
            params![locator, JSONL_CHUNK_LINES],
        )?;
        progress.order_done = removed < JSONL_CHUNK_LINES;
        return Ok(true);
    }
    if !progress.restarting && verify_batch(conn, locator, progress)? {
        return Ok(true);
    }
    settle_constrained(conn, locator)?;
    progress.order_done = true;
    Ok(false)
}

fn verify_batch(conn: &Connection, locator: &str, progress: &mut Progress) -> Result<bool> {
    let mut stmt = conn.prepare_cached(
        "SELECT p.session_id,p.ts_ms,p.position,e.source_order FROM claude_pending_order p
         LEFT JOIN session_events e ON e.source='claude' AND e.session_id=p.session_id
              AND e.event_uid=p.event_uid AND e.ts_ms=p.ts_ms AND e.location='local'
         WHERE p.locator=?1 AND (p.session_id,p.ts_ms,p.position)>(?2,?3,?4)
         ORDER BY p.session_id,p.ts_ms,p.position LIMIT ?5",
    )?;
    let (session, ts, ordinal) = progress
        .order
        .as_ref()
        .map_or(("", i64::MIN, i64::MIN), |pos| {
            (pos.session.as_str(), pos.ts_ms, pos.ordinal)
        });
    let mut rows = stmt.query(params![locator, session, ts, ordinal, JSONL_CHUNK_LINES])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let Some(position) = verified_position(row, progress.order.as_ref())? else {
            return Ok(false);
        };
        progress.order = Some(position);
        count += 1;
    }
    progress.order_verified = count < JSONL_CHUNK_LINES;
    Ok(true)
}

fn verified_position(
    row: &rusqlite::Row<'_>,
    previous: Option<&Position>,
) -> Result<Option<Position>> {
    let Some(last_rank) = row.get::<_, Option<i64>>(3)? else {
        return Ok(None);
    };
    let position = Position {
        session: row.get(0)?,
        ts_ms: row.get(1)?,
        ordinal: row.get(2)?,
        last_rank,
    };
    if previous.is_some_and(|last| {
        last.session == position.session
            && last.ts_ms == position.ts_ms
            && last.last_rank >= last_rank
    }) {
        return Ok(None);
    }
    Ok(Some(position))
}

fn settle_constrained(conn: &Connection, locator: &str) -> Result<()> {
    let mut stmt = conn.prepare_cached(
        "SELECT session_id,ts_ms,event_uid FROM claude_pending_order
         WHERE locator=?1 ORDER BY session_id,position",
    )?;
    let mut groups: std::collections::BTreeMap<String, Vec<_>> = Default::default();
    let mut rows = stmt.query([locator])?;
    while let Some(row) = rows.next()? {
        groups
            .entry(row.get(0)?)
            .or_default()
            .push((row.get(1)?, row.get(2)?));
    }
    for (session, ordered) in groups {
        crate::providers::file_history::reconcile_event_order(conn, "claude", &session, &ordered)?;
    }
    clear_order(conn, locator)
}
