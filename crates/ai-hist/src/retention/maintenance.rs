use super::{targets, RetentionOptions, RetentionReport};
use crate::{Error, SessionStore};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::time::Duration;

const DAY_MS: i64 = 86_400_000;

pub(super) fn run(
    store: &SessionStore,
    opts: &RetentionOptions,
    now: i64,
) -> Result<RetentionReport, Error> {
    let (plan, after) = match prepare(store, opts, now)? {
        Prepared::Skip(report) => return Ok(report),
        Prepared::Ready(plan, after) => (plan, after),
    };
    // The SessionStore already migrated the schema. Do not run init/migrations
    // or wait behind a writer on the maintenance path.
    let mut conn = Connection::open(store.db_path()).map_err(Error::sql)?;
    conn.busy_timeout(Duration::ZERO).map_err(Error::sql)?;
    conn.pragma_update(None, "recursive_triggers", true)
        .map_err(Error::sql)?;
    warm_connection(&conn).map_err(Error::query)?;
    let lock = crate::ingest::try_acquire_sync_lock(store.db_path()).map_err(Error::query)?;
    let Some(_lock) = lock else {
        return Ok(RetentionReport {
            busy: true,
            ..Default::default()
        });
    };
    let Some(_claude_write) = capture_guard(&conn)? else {
        return Ok(RetentionReport {
            busy: true,
            ..Default::default()
        });
    };
    let tx = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
        Ok(tx) => tx,
        Err(error) if busy(&error) => {
            return Ok(RetentionReport {
                busy: true,
                ..Default::default()
            })
        }
        Err(error) => return Err(Error::sql(error)),
    };
    if let Some(report) = recheck_plan(&tx, &plan, &after, opts, now)? {
        return Ok(report);
    }
    let head = crate::change_feed::read_head(&tx).map_err(Error::query)?;
    let mut affected = super::changes::Affected::new();
    let (report, catalog_changed) = apply_batch(&tx, &plan, opts, now, &mut affected)?;
    super::generation::advance_if_evicted(&tx, report.rows, catalog_changed, &affected)
        .map_err(Error::query)?;
    // This IMMEDIATE transaction is the sole writer since head was read.
    // Exactly its eviction tombstones are removed; older real deletions stay.
    suppress_tombstones(&tx, head.revision as i64).map_err(Error::query)?;
    record_batch_time(&tx, &report, now).map_err(Error::query)?;
    tx.commit().map_err(Error::sql)?;
    Ok(report)
}

fn recheck_plan(
    conn: &Connection,
    plan: &Plan,
    after: &targets::Key,
    opts: &RetentionOptions,
    now: i64,
) -> Result<Option<RetentionReport>, Error> {
    // Settings/cursor can change while planning. Start over instead of applying
    // an obsolete policy or skipping another worker's batch.
    if super::policy(conn).map_err(Error::query)?.days != Some(plan.days)
        || targets::cursor(conn).map_err(Error::query)? != *after
    {
        return Ok(Some(RetentionReport::default()));
    }
    if cooling_down(conn, opts, now).map_err(Error::query)? {
        return Ok(Some(RetentionReport {
            deferred: true,
            ..Default::default()
        }));
    }
    Ok(None)
}

fn capture_guard(
    conn: &Connection,
) -> Result<Option<crate::ingest::claude_write_fence::Guard>, Error> {
    match crate::ingest::claude_write_fence::acquire(conn, "claude") {
        Ok(guard) => Ok(Some(guard)),
        Err(error) if error.downcast_ref::<rusqlite::Error>().is_some_and(busy) => Ok(None),
        Err(error) => Err(Error::query(error)),
    }
}

fn record_batch_time(conn: &Connection, report: &RetentionReport, now: i64) -> anyhow::Result<()> {
    if report.rows > 0 || !report.awaiting_upload_ack {
        conn.execute("INSERT INTO store_settings(key,value) VALUES ('retention.last_batch_ms',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value", [crate::now_ms().max(now).to_string()])?;
    }
    Ok(())
}

enum Prepared {
    Skip(RetentionReport),
    Ready(Plan, targets::Key),
}
fn prepare(store: &SessionStore, opts: &RetentionOptions, now: i64) -> Result<Prepared, Error> {
    if store.read_only() {
        return Err(Error::read_only("prune_expired"));
    }
    if opts.max_rows == 0 || opts.max_rows > 1024 {
        return Err(Error::InvalidArgument(
            "retention max_rows must be 1..=1024".into(),
        ));
    }
    // Do not borrow the foreground pool: maintenance can otherwise take its
    // warm connection and force a simultaneous catalog read through cold open.
    let reader = crate::store::open_db_readonly(store.db_path()).map_err(Error::query)?;
    let Some(days) = super::policy(&reader).map_err(Error::query)?.days else {
        return Ok(Prepared::Skip(RetentionReport {
            cycle_complete: true,
            ..Default::default()
        }));
    };
    if cooling_down(&reader, opts, now).map_err(Error::query)? {
        return Ok(Prepared::Skip(RetentionReport {
            deferred: true,
            ..Default::default()
        }));
    }
    let after = targets::cursor(&reader).map_err(Error::query)?;
    let plan = plan(&reader, &after, days, now).map_err(Error::query)?;
    drop(reader);
    Ok(Prepared::Ready(plan, after))
}

fn cooling_down(conn: &Connection, opts: &RetentionOptions, now: i64) -> anyhow::Result<bool> {
    if opts.min_interval_ms == 0 {
        return Ok(false);
    }
    let last: Option<String> = conn
        .query_row(
            "SELECT value FROM store_settings WHERE key='retention.last_batch_ms'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    Ok(last.is_some_and(|last| {
        last.parse::<i64>()
            .is_ok_and(|last| now.saturating_sub(last) < i64::from(opts.min_interval_ms))
    }))
}

struct Plan {
    days: std::num::NonZeroU32,
    candidate: Option<targets::Key>,
    scanned_through: Option<targets::Key>,
}

fn plan(
    conn: &Connection,
    after: &targets::Key,
    days: std::num::NonZeroU32,
    now: i64,
) -> anyhow::Result<Plan> {
    let cutoff = now.saturating_sub(i64::from(days.get()) * DAY_MS);
    let mut plan = Plan {
        days,
        candidate: None,
        scanned_through: None,
    };
    for key in targets::candidates(conn, after)? {
        plan.scanned_through = Some(key.clone());
        if targets::expired(conn, &key, cutoff)? {
            plan.candidate = Some(key);
            break;
        }
    }
    Ok(plan)
}

fn process_session(
    conn: &Connection,
    key: &targets::Key,
    cutoff: i64,
    floor: i64,
    opts: &RetentionOptions,
    report: &mut RetentionReport,
    affected: &mut super::changes::Affected,
) -> Result<(bool, bool), Error> {
    if !targets::expired(conn, key, cutoff).map_err(Error::query)? {
        return Ok((true, false));
    }
    if !opts.allow_unuploaded && !targets::uploaded(conn, key, floor).map_err(Error::query)? {
        report.protected_sessions += 1;
        return Ok((true, false));
    }
    evict(conn, key, opts.max_rows as u64, report, affected).map_err(Error::query)
}

fn apply_batch(
    conn: &Connection,
    plan: &Plan,
    opts: &RetentionOptions,
    now: i64,
    affected: &mut super::changes::Affected,
) -> Result<(RetentionReport, bool), Error> {
    let head = crate::change_feed::read_head(conn).map_err(Error::query)?;
    let floor = upload_floor(conn, head.epoch).map_err(Error::query)?;
    if !opts.allow_unuploaded && floor.is_none() {
        return Ok((
            RetentionReport {
                awaiting_upload_ack: true,
                ..Default::default()
            },
            false,
        ));
    }
    let cutoff = now.saturating_sub(i64::from(plan.days.get()) * DAY_MS);
    let mut report = RetentionReport::default();
    let mut catalog_changed = false;
    if let Some(key) = &plan.candidate {
        affected.insert(key.clone());
        let (complete, changed) = process_session(
            conn,
            key,
            cutoff,
            floor.unwrap_or(0),
            opts,
            &mut report,
            affected,
        )?;
        catalog_changed = changed;
        if !complete {
            return Ok((report, catalog_changed));
        }
    }
    if let Some(key) = &plan.scanned_through {
        targets::advance(conn, key).map_err(Error::query)?;
    } else {
        let (removed, inspected) = super::anonymous::prune(
            conn,
            cutoff,
            if opts.allow_unuploaded {
                head.revision as i64
            } else {
                floor.unwrap_or(0)
            },
            opts.max_rows.min(32),
        )
        .map_err(Error::query)?;
        report.rows += removed;
        report.awaiting_upload_ack = removed < inspected;
        report.cycle_complete = inspected < u64::from(opts.max_rows.min(32));
        // Drain full acknowledged anonymous batches, but a blocked batch must
        // not pin the session cursor as activity and acknowledgements change.
        if report.cycle_complete || report.awaiting_upload_ack {
            conn.execute("DELETE FROM retention_sweep", [])
                .map_err(Error::sql)?;
        }
    }
    Ok((report, catalog_changed))
}

fn busy(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(code, _) if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
}
fn upload_floor(conn: &Connection, epoch: u64) -> anyhow::Result<Option<i64>> {
    let (count, valid, floor): (i64, i64, Option<i64>) = conn.query_row(
        "SELECT COUNT(*),COALESCE(SUM(epoch=?1),0),MIN(revision) FROM retention_consumers",
        [epoch as i64],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    Ok(if count > 0 && count == valid {
        floor
    } else {
        None
    })
}

/// Split large sessions across transactions. Do not advance the sweep cursor
/// until every payload row is gone, so restart resumes the same session.
pub(super) fn evict(
    conn: &Connection,
    key: &targets::Key,
    budget: u64,
    report: &mut RetentionReport,
    affected: &mut super::changes::Affected,
) -> anyhow::Result<(bool, bool)> {
    if let Some(activity) = targets::activity(conn, key)? {
        conn.execute("INSERT INTO retention_pending VALUES (?1,?2,?3) ON CONFLICT(source,session_id) DO UPDATE SET last_activity_ms=MAX(last_activity_ms,excluded.last_activity_ms)", params![key.0,key.1,activity])?;
    }
    let mut remaining = budget;
    if !drain_hydration_checkpoints(conn, key, &mut remaining, report, affected)? {
        return Ok((false, false));
    }
    for (table, _) in targets::PAYLOADS {
        if !delete_part(
            conn,
            table,
            "session_id",
            key,
            &mut remaining,
            report,
            affected,
        )? {
            return Ok((false, false));
        }
    }
    for (table, column) in AUXILIARY {
        if !delete_part(conn, table, column, key, &mut remaining, report, affected)? {
            return Ok((false, false));
        }
    }
    if key.0 == "grok" && !delete_grok_state(conn, key, &mut remaining, report)? {
        return Ok((false, false));
    }
    // Only fixed-size catalog/presence rows remain. All potentially large
    // trigger cascades were drained above. Keep user tags/commit links and
    // provider byte cursors: they are not session logs.
    delete_registered_agent_name(conn, key)?;
    let mut catalog_changed = false;
    for table in ["sessions", "session_presences", "retention_pending"] {
        let removed = conn
            .prepare_cached(&format!(
                "DELETE FROM {table} WHERE source=?1 AND session_id=?2"
            ))?
            .execute(params![key.0, key.1])?;
        catalog_changed |= table != "retention_pending" && removed > 0;
    }
    report.sessions += 1;
    Ok((true, catalog_changed))
}

const CHECKPOINTS: &[&str] = &[
    "session_hydration_checkpoints",
    "observation_hydration_checkpoints",
];

/// Drain hydration checkpoints within the transaction row budget before any
/// payload rows are deleted, so a concurrent `hydrate` between multi-batch
/// eviction commits cannot short-circuit as `unchanged` over a partially
/// evicted session. Neither checkpoint table is in the change feed, so this
/// does not advance `sessions.revision` past the retention upload floor.
fn drain_hydration_checkpoints(
    conn: &Connection,
    key: &targets::Key,
    remaining: &mut u64,
    report: &mut RetentionReport,
    affected: &mut super::changes::Affected,
) -> anyhow::Result<bool> {
    for table in CHECKPOINTS {
        if !delete_part(conn, table, "session_id", key, remaining, report, affected)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Remove any lazily-created `registered_agent_names` row when evicting a
/// session, covering stores created before the `AFTER DELETE` trigger existed.
fn delete_registered_agent_name(conn: &Connection, key: &targets::Key) -> anyhow::Result<()> {
    let exists: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='registered_agent_names')",
        )?
        .query_row([], |row| row.get(0))?;
    if exists {
        conn.prepare_cached(
            "DELETE FROM registered_agent_names WHERE source=?1 AND session_id=?2",
        )?
        .execute(params![key.0, key.1])?;
    }
    Ok(())
}

const AUXILIARY: &[(&str, &str)] = &[
    ("canonical_evidence_protection", "session_id"),
    ("session_continuity_evidence", "session_id"),
    ("session_observations", "session_id"),
    ("session_relationships", "parent_session_id"),
    ("session_relationships", "child_session_id"),
    ("session_identity_correlations", "local_session_id"),
];
fn delete_sql(table: &str, column: &str) -> String {
    format!("DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE source=?1 AND {column}=?2 LIMIT ?3)")
}

/// Compile the trigger-heavy deletes and parse the schema before taking either
/// writer lock. SQLite statement compilation, not deletion, can dominate a batch.
fn warm_connection(conn: &Connection) -> anyhow::Result<()> {
    conn.set_prepared_statement_cache_capacity(128);
    let unused = ("[retention-warmup]".into(), String::new());
    targets::activity(conn, &unused)?;
    targets::uploaded(conn, &unused, 0)?;
    for table in CHECKPOINTS {
        drop(conn.prepare_cached(&delete_sql(table, "session_id"))?);
    }
    for (table, _) in targets::PAYLOADS {
        drop(conn.prepare_cached(&delete_sql(table, "session_id"))?);
    }
    for (table, column) in AUXILIARY {
        drop(conn.prepare_cached(&delete_sql(table, column))?);
    }
    super::relationships::warm(conn)?;
    super::anonymous::warm(conn)?;
    super::replay::warm(conn)?;
    drop(conn.prepare_cached(SUPPRESS_TOMBSTONES)?);
    for table in ["sessions", "session_presences", "retention_pending"] {
        drop(conn.prepare_cached(&format!(
            "DELETE FROM {table} WHERE source=?1 AND session_id=?2"
        ))?);
    }
    drop(conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='registered_agent_names')",
    )?);
    for table in ["grok_unified_usage", "grok_session_turns"] {
        drop(conn.prepare_cached(&format!("DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE session_id=?1 LIMIT ?2)"))?);
    }
    Ok(())
}

fn delete_part(
    conn: &Connection,
    table: &str,
    column: &str,
    key: &targets::Key,
    remaining: &mut u64,
    report: &mut RetentionReport,
    affected: &mut super::changes::Affected,
) -> anyhow::Result<bool> {
    let limit = (*remaining).min(32);
    let removed = if table == "session_relationships" {
        super::relationships::delete(conn, column, key, limit, affected)?
    } else {
        conn.prepare_cached(&delete_sql(table, column))?
            .execute(params![key.0, key.1, limit])? as u64
    };
    report.rows += removed;
    *remaining -= removed;
    // A full chunk yields even when the total budget is larger, bounding
    // each SQL statement as well as the total payload work per transaction.
    Ok(removed < limit)
}
fn delete_grok_state(
    conn: &Connection,
    key: &targets::Key,
    remaining: &mut u64,
    report: &mut RetentionReport,
) -> anyhow::Result<bool> {
    for table in ["grok_unified_usage", "grok_session_turns"] {
        let limit = (*remaining).min(32);
        let removed = conn.prepare_cached(&format!("DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE session_id=?1 LIMIT ?2)"))?.execute(params![key.1,limit])? as u64;
        if table == "grok_unified_usage" && removed > 0 {
            super::replay::mark(conn, &key.1)?;
        }
        report.rows += removed;
        *remaining -= removed;
        if removed == limit {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
pub(super) use super::anonymous::CANDIDATES as ANONYMOUS_CANDIDATES;
pub(super) const SUPPRESS_TOMBSTONES: &str = "DELETE FROM evidence_tombstones INDEXED BY idx_evidence_tombstones_kind_revision WHERE kind=?1 AND revision>?2";

pub(super) fn suppress_tombstones(conn: &Connection, after: i64) -> anyhow::Result<()> {
    // The existing (kind, revision) index cannot bound a revision-only delete.
    // Every kind this writer can emit gets its own indexed range delete.
    let mut stmt = conn.prepare_cached(SUPPRESS_TOMBSTONES)?;
    for kind in crate::ChangeKind::ALL {
        stmt.execute(params![kind.as_str(), after])?;
    }
    Ok(())
}
