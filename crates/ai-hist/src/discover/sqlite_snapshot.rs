//! Shared SQLite schema inspection and generation-stable read-snapshot helpers
//! for SQLite-backed discovery providers (`opencode`, `devin`).

use super::*;

/// Holds a provider's pass lock and drops its retained read snapshot when the
/// pass ends so WAL-mode provider databases are never pinned open between passes.
pub(super) struct PassSnapshotGuard<'a, T> {
    _pass: MutexGuard<'a, ()>,
    live: &'a Mutex<Option<T>>,
}

impl<'a, T> PassSnapshotGuard<'a, T> {
    pub(super) fn acquire(pass: &'a Mutex<()>, live: &'a Mutex<Option<T>>) -> Self {
        let guard = pass.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *live.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        Self { _pass: guard, live }
    }
}

impl<T> Drop for PassSnapshotGuard<'_, T> {
    fn drop(&mut self) {
        *self
            .live
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

/// Open a read-only SQLite snapshot (`PRAGMA query_only = ON; BEGIN DEFERRED`)
/// whose filesystem generation is verified unchanged before and after opening.
pub(super) fn open_sqlite_snapshot<T>(
    scan: &ScanEnv<'_>,
    store: &Path,
    label: &str,
    mut build: impl FnMut(Connection, String) -> Result<T>,
) -> Result<T> {
    for _ in 0..3 {
        let generation_before = sqlite_store_generation(store)?;
        let conn = open_db_readonly(store)?;
        scan.note_open();
        conn.execute_batch("PRAGMA query_only = ON; BEGIN DEFERRED")?;
        let schema_version: i64 = conn.query_row("PRAGMA schema_version", [], |row| row.get(0))?;
        let store_identity = format!("{generation_before}:{schema_version}");
        let snapshot = build(conn, store_identity)?;
        let generation_after = sqlite_store_generation(store)?;
        if generation_before != generation_after {
            continue;
        }
        return Ok(snapshot);
    }
    anyhow::bail!(
        "{label} database {} was repeatedly replaced while discovery opened it",
        store.display()
    )
}

/// Whether `table` already has an index whose leading column is `column`.
/// SQLite's primary-key autoindexes are included by the pragma.
pub(crate) fn has_leading_index(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    Ok(conn
        .prepare(&format!(
            "SELECT 1 FROM pragma_index_list('{table}') indexes \
             JOIN pragma_index_info(indexes.name) columns \
             WHERE columns.seqno = 0 AND columns.name = ? LIMIT 1"
        ))?
        .query_row([column], |_| Ok(()))
        .optional()?
        .is_some())
}

/// Whether an existing provider index has exactly the ordered prefix needed
/// to apply a deterministic SQL LIMIT without sorting an unbounded tie group.
pub(super) fn has_ordered_index_prefix(
    conn: &Connection,
    table: &str,
    prefix: &[(&str, bool)],
) -> Result<bool> {
    let mut indexes = conn.prepare(&format!("SELECT name FROM pragma_index_list('{table}')"))?;
    let names = indexes
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for name in names {
        let mut columns = conn.prepare(
            "SELECT name, desc FROM pragma_index_xinfo(?) \
             WHERE key = 1 ORDER BY seqno",
        )?;
        let ordered = columns
            .query_map([name], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if ordered.len() >= prefix.len()
            && ordered
                .iter()
                .zip(prefix)
                .all(|((actual_name, actual_desc), (name, desc))| {
                    actual_name == name && actual_desc == desc
                })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Column names declared on `table`.
pub(crate) fn table_columns(conn: &Connection, table: &str) -> Result<BTreeSet<String>> {
    Ok(conn
        .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<String>>>()?)
}
