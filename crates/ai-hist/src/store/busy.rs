//! Bounded busy handling for short maintenance overlap and slow writers.
use anyhow::Result;
use rusqlite::Connection;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Maximum number of backed-off retries after the short-overlap prelude.
///
/// A busy handler is preferable to one flat timeout for normal writer overlap:
/// exponential delays stop hammering the lock and per-process/time jitter keeps
/// two scheduled syncs from waking and colliding in lockstep. The callback is
/// never useful for a permanently suspended holder, so the sequence stays
/// bounded while preserving the previous 30-second grace window for a healthy writer that is
/// merely slow. Even with zero jitter the sequence waits at least 30 seconds; jitter can extend
/// that to roughly 33 seconds so simultaneous syncs do not keep waking in lockstep.
const BUSY_RETRY_ATTEMPTS: i32 = 65;
const BUSY_RETRY_BASE_MS: u64 = 10;
const BUSY_RETRY_CAP_MS: u64 = 500;
const BUSY_RETRY_JITTER_DIVISOR: u64 = 10;

fn busy_retry_backoff_ms(prior_attempts: i32) -> Option<u64> {
    if !(0..BUSY_RETRY_ATTEMPTS).contains(&prior_attempts) {
        return None;
    }

    let shift = (prior_attempts as u32).min(6);
    Some(
        BUSY_RETRY_BASE_MS
            .saturating_mul(1_u64 << shift)
            .min(BUSY_RETRY_CAP_MS),
    )
}

// Cover short maintenance collisions without immediately imposing a 10 ms
// retry floor. Long contention retains the existing bounded grace window.
const FAST_RETRY_US: &[u64] = &[100, 200, 400, 800, 1_000, 1_000];

fn retry_delay(prior_attempts: i32) -> Option<Duration> {
    let attempt = usize::try_from(prior_attempts).ok()?;
    if let Some(micros) = FAST_RETRY_US.get(attempt) {
        Some(Duration::from_micros(*micros))
    } else {
        busy_retry_backoff_ms(prior_attempts - FAST_RETRY_US.len() as i32)
            .map(Duration::from_millis)
    }
}
pub(crate) fn busy_retry_handler(prior_attempts: i32) -> bool {
    if crate::ingest::shared_capture_stop().is_some_and(|stop| stop.is_stopped()) {
        return false;
    }
    let Some(delay) = retry_delay(prior_attempts) else {
        return false;
    };
    let clock = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64;
    let seed = clock ^ u64::from(std::process::id()) ^ prior_attempts as u64;
    let jitter_us = seed % (delay.as_micros() as u64 / BUSY_RETRY_JITTER_DIVISOR + 1);
    let delay = delay + Duration::from_micros(jitter_us);
    // sync_resilience launches the actual CLI (a dependency build without
    // cfg(test)). Keep every SQLite retry, but cap the sleeps in that debug
    // subprocess. Release builds always use the full grace period.
    #[cfg(all(debug_assertions, feature = "unstable-internal"))]
    let delay = if std::env::var("AI_HIST_TEST_SHORT_BUSY_SLEEP").as_deref() == Ok("1") {
        delay.min(Duration::from_millis(1))
    } else {
        delay
    };
    super::busy_wait::sleep(delay);
    true
}

pub(crate) fn configure_busy_retry(conn: &mut Connection) -> Result<()> {
    conn.busy_handler(Some(busy_retry_handler))?;
    Ok(())
}

/// A short busy budget for the calls made while it lives, in place of the
/// production retry sequence.
///
/// SQLite keeps one busy handler per connection, and `busy_timeout` replaces
/// it, so this swaps the ~30 s [`busy_retry_handler`] out for a plain timeout
/// and puts it back when dropped. It cannot read back what was installed
/// before — SQLite has no getter for a busy handler — so it is only for
/// connections opened through [`super::open_db`] or [`super::open_db_readonly`], which is
/// what it restores.
pub(crate) struct ShortBusyBudget<'a> {
    conn: &'a mut Connection,
}

impl<'a> ShortBusyBudget<'a> {
    pub(crate) fn new(conn: &'a mut Connection, budget: Duration) -> Result<Self> {
        conn.busy_timeout(budget)?;
        Ok(Self { conn })
    }

    pub(crate) fn connection(&self) -> &Connection {
        self.conn
    }
}

impl Drop for ShortBusyBudget<'_> {
    fn drop(&mut self) {
        // Best effort, like discovery's scoped `synchronous`: installing a
        // busy handler only fails on a connection being torn down.
        let _ = configure_busy_retry(self.conn);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_busy_budget_restores_retry_on_writer_contention() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        let mut conn = crate::store::open_db(&path).unwrap();
        let writer = Connection::open(&path).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();

        let budget = ShortBusyBudget::new(&mut conn, Duration::ZERO).unwrap();
        let err = budget
            .connection()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy)
        );
        drop(budget);

        // Release the write lock only after observing the production callback.
        let (wait_started, waiting) = std::sync::mpsc::channel();
        let release_writer = std::thread::spawn(move || {
            let observed = waiting.recv_timeout(Duration::from_secs(5));
            writer.execute_batch("ROLLBACK").unwrap();
            observed
        });
        super::super::busy_wait::observe_next_wait(wait_started);
        let result = conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK");
        release_writer
            .join()
            .unwrap()
            .expect("production busy handler ran");
        result.unwrap();
    }

    #[test]
    fn busy_retry_sequence_is_bounded() {
        let minimum_ms: u64 = (0..BUSY_RETRY_ATTEMPTS)
            .map(|attempt| busy_retry_backoff_ms(attempt).unwrap())
            .sum();
        assert!(
            (30_000..31_000).contains(&minimum_ms),
            "minimum retry grace changed unexpectedly: {minimum_ms}ms"
        );
        let maximum_ms: u64 = (0..BUSY_RETRY_ATTEMPTS)
            .map(|attempt| {
                let backoff = busy_retry_backoff_ms(attempt).unwrap();
                backoff + backoff / BUSY_RETRY_JITTER_DIVISOR
            })
            .sum();
        assert!(
            (33_000..34_000).contains(&maximum_ms),
            "maximum retry grace changed unexpectedly: {maximum_ms}ms"
        );
        assert!(busy_retry_backoff_ms(BUSY_RETRY_ATTEMPTS).is_none());
        let total_attempts = BUSY_RETRY_ATTEMPTS + FAST_RETRY_US.len() as i32;
        assert!(!busy_retry_handler(total_attempts));
        assert!(!busy_retry_handler(total_attempts + 1));
    }

    #[test]
    fn short_retry_sleeps_are_reported_to_reconciliation() {
        let before = super::super::busy_wait::total();
        assert!(busy_retry_handler(0));
        assert!(
            super::super::busy_wait::total().saturating_sub(before) >= Duration::from_micros(100)
        );
    }

    #[test]
    fn short_collisions_get_a_sub_five_ms_retry_window() {
        let delays: Vec<_> = (0..FAST_RETRY_US.len() as i32)
            .map(|attempt| retry_delay(attempt).unwrap().as_micros() as u64)
            .collect();
        assert_eq!(delays, FAST_RETRY_US);
        let worst_us: u64 = delays
            .iter()
            .map(|delay| delay + delay / BUSY_RETRY_JITTER_DIVISOR)
            .sum();
        assert!(worst_us < 5_000);
        assert_eq!(
            retry_delay(FAST_RETRY_US.len() as i32),
            Some(Duration::from_millis(10))
        );
        assert!(retry_delay(-1).is_none());
    }
}
