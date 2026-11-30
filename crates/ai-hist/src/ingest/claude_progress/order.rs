//! Check native timestamp-bucket order after both source walks reach EOF.

use super::*;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Position {
    session: String,
    pub(super) ts_ms: i64,
    pub(super) ordinal: i64,
    pub(super) last_rank: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Repair {
    session: String,
    timestamp: i64,
    after: i64,
    next_rank: Option<i64>,
}

impl Repair {
    fn new(session: String, timestamp: i64) -> Self {
        Self {
            session,
            timestamp,
            after: i64::MIN,
            next_rank: None,
        }
    }
}

/// Fresh local captures own every rank they observed. When record upserts
/// left a bucket out of order, clear its provisional ranks before assigning
/// the dense native sequence. Known ranks are unique at every commit. Prior
/// evidence still goes through the existing planner's atomic anchor checks.
pub(super) fn settle(conn: &Connection, locator: &str, progress: &mut Progress) -> Result<()> {
    if !progress.complete_order || progress.order_verified {
        if clear_batch(conn, locator)? {
            progress.order_done = prompts::settle(conn, locator, Some(progress.prompt_generation))?;
        }
        return Ok(());
    }
    if progress.order_constrained.unwrap_or(progress.restarting) {
        settle_constrained(conn, locator)?;
        progress.order_verified = true;
        return Ok(());
    }
    if let Some(mut repair) = progress.order_repair.take() {
        if repair_batch(conn, locator, &mut repair)? {
            progress.order = Some(Position {
                session: repair.session,
                ts_ms: repair.timestamp,
                ordinal: i64::MAX,
                last_rank: 0,
            });
        } else {
            progress.order_repair = Some(repair);
        }
    } else {
        verify_batch(conn, locator, progress)?;
    }
    Ok(())
}

pub(super) fn clear_batch(conn: &Connection, locator: &str) -> Result<bool> {
    let removed = conn.execute(
        "DELETE FROM claude_pending_order WHERE position IN
         (SELECT position FROM claude_pending_order WHERE locator=?1 LIMIT ?2)",
        params![locator, JSONL_CHUNK_LINES],
    )?;
    Ok(removed < JSONL_CHUNK_LINES)
}

fn verify_batch(conn: &Connection, locator: &str, progress: &mut Progress) -> Result<()> {
    let mut stmt = conn.prepare_cached(
        "SELECT p.session_id,p.ts_ms,p.position,e.source_order,e.location
         FROM claude_pending_order p
         LEFT JOIN session_events e ON e.source='claude' AND e.session_id=p.session_id
              AND e.event_uid=p.event_uid AND e.ts_ms=p.ts_ms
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
        check_capture_cancelled()?;
        anyhow::ensure!(
            row.get::<_, Option<String>>(4)?.as_deref() == Some("local"),
            "FILE_HISTORY_ORDER_OBSERVATION_CHANGED: a fresh Claude event is no longer local"
        );
        if let Some(position) = verified_position(row, progress.order.as_ref())? {
            progress.order = Some(position);
            count += 1;
        } else {
            progress.order_repair = Some(Repair::new(row.get(0)?, row.get(1)?));
            return Ok(());
        }
    }
    progress.order_verified = count < JSONL_CHUNK_LINES;
    Ok(())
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

/// While clearing, next_rank is absent. Assignment begins only once the
/// entire bucket has been cleared and resumes at the next journal ordinal.
fn repair_batch(conn: &Connection, locator: &str, repair: &mut Repair) -> Result<bool> {
    let mut select = conn.prepare_cached(
        "SELECT position,event_uid FROM claude_pending_order
         WHERE locator=?1 AND session_id=?2 AND ts_ms=?3 AND position>?4
         ORDER BY position LIMIT ?5",
    )?;
    let mut rows = select.query(params![
        locator,
        repair.session,
        repair.timestamp,
        repair.after,
        JSONL_CHUNK_LINES,
    ])?;
    let mut update = conn.prepare_cached(
        "UPDATE session_events SET source_order=?1
         WHERE source='claude' AND session_id=?2 AND ts_ms=?3 AND event_uid=?4 AND location='local'",
    )?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        check_capture_cancelled()?;
        let uid: String = row.get(1)?;
        anyhow::ensure!(
            update.execute(params![
                repair.next_rank,
                repair.session,
                repair.timestamp,
                uid
            ])? == 1,
            "FILE_HISTORY_ORDER_OBSERVATION_CHANGED: a fresh Claude event is no longer local"
        );
        repair.after = row.get(0)?;
        repair.next_rank = advance_rank(repair.next_rank)?;
        count += 1;
    }
    if count == JSONL_CHUNK_LINES {
        return Ok(false);
    }
    if repair.next_rank.is_some() {
        return Ok(true);
    }
    repair.after = i64::MIN;
    repair.next_rank = Some(0);
    Ok(false)
}

fn advance_rank(rank: Option<i64>) -> Result<Option<i64>> {
    rank.map(|rank| {
        rank.checked_add(1)
            .context("FILE_HISTORY_SOURCE_ORDER_OVERFLOW")
    })
    .transpose()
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
    Ok(())
}
