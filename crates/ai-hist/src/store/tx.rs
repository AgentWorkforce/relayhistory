//! Explicit SQLite transaction and savepoint helpers.
//!
//! Write paths must begin with `IMMEDIATE` so WAL lock contention waits in the
//! connection's busy handler instead of failing a deferred read-to-write
//! upgrade immediately with `SQLITE_BUSY_SNAPSHOT`. Read-only multi-statement
//! views use `DEFERRED` snapshots so hot reads never take write locks.

use anyhow::Result;
use rusqlite::{Connection, Transaction, TransactionBehavior};

/// Begin an `IMMEDIATE` write transaction on a shared `&Connection`.
pub(crate) fn immediate_transaction(conn: &Connection) -> rusqlite::Result<Transaction<'_>> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
}

/// Begin an `IMMEDIATE` write transaction only when `conn` is in autocommit.
///
/// Callers that may run standalone or inside a caller-managed transaction use
/// this to guarantee atomicity without attempting a nested `BEGIN`.
pub(crate) fn immediate_transaction_if_autocommit(
    conn: &Connection,
) -> rusqlite::Result<Option<Transaction<'_>>> {
    conn.is_autocommit()
        .then(|| immediate_transaction(conn))
        .transpose()
}

/// Begin a `DEFERRED` read-only snapshot on a shared `&Connection`.
///
/// Only use on read-only paths that execute zero writes.
pub(crate) fn read_snapshot(conn: &Connection) -> rusqlite::Result<Transaction<'_>> {
    Transaction::new_unchecked(conn, TransactionBehavior::Deferred)
}

/// Begin a `DEFERRED` read-only snapshot only when `conn` is in autocommit.
pub(crate) fn read_snapshot_if_autocommit(
    conn: &Connection,
) -> rusqlite::Result<Option<Transaction<'_>>> {
    conn.is_autocommit()
        .then(|| read_snapshot(conn))
        .transpose()
}

/// Run `f` atomically on a write path: opens an `IMMEDIATE` transaction when
/// `conn` is in autocommit (avoiding `DEFERRED` `SQLITE_BUSY_SNAPSHOT` on
/// read-then-write upgrades), or nests a named `SAVEPOINT` when the caller
/// already owns an open transaction.
pub(crate) fn with_write_savepoint<T>(
    conn: &Connection,
    name: &'static str,
    f: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    if conn.is_autocommit() {
        let tx = immediate_transaction(conn)?;
        let value = f(&tx)?;
        tx.commit()?;
        Ok(value)
    } else {
        with_savepoint(conn, name, f)
    }
}

/// Run `f` inside a named SQLite `SAVEPOINT` with RAII rollback on error or panic.
///
/// `name` must be a static ASCII identifier (letters, digits, underscore).
pub(crate) fn with_savepoint<T>(
    conn: &Connection,
    name: &'static str,
    f: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    debug_assert!(
        !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "savepoint name must be a simple SQL identifier: {name}"
    );
    struct Guard<'a> {
        conn: &'a Connection,
        name: &'static str,
        active: bool,
    }
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            if self.active {
                let _ = self.conn.execute_batch(&format!(
                    "ROLLBACK TO SAVEPOINT {0}; RELEASE SAVEPOINT {0};",
                    self.name
                ));
            }
        }
    }
    conn.execute_batch(&format!("SAVEPOINT {name};"))?;
    let mut guard = Guard {
        conn,
        name,
        active: true,
    };
    let value = f(conn)?;
    conn.execute_batch(&format!("RELEASE SAVEPOINT {name};"))?;
    guard.active = false;
    Ok(value)
}
