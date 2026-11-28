//! The sweep's lifecycle pass: slow facts from the stores a harness keeps
//! *beside* its transcripts.
//!
//! Codex, OpenCode, Cursor, Grok and the Claude desktop app record whether a
//! thread is archived, pinned, a child of another and so on in a database or
//! sidecar file that the transcript readers never open, and that moves
//! without the transcript moving. So, like Codex's thread names
//! ([`crate::ingest::codex_thread_names`]), these facts are applied in a pass of their
//! own, after the source's phase has created its catalog rows.
//!
//! Each reader is gated on a stamp of what it reads plus the number of rows
//! it could describe, kept in the sync state: an unmoved store with no new
//! session is not opened. A reader that fails is noted and skipped -- these
//! are facts about a session, never a reason to fail its sweep -- and its
//! stamp is left unrecorded so the next sweep tries again.
//!
//! Adapter-owned providers (`crate::providers`) already hold their session
//! row when they write the catalog, and set lifecycle there instead.

use crate::session_lifecycle::{set_session_lifecycle, SessionLifecycle};
use anyhow::Result;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

mod claude_desktop;
mod codex;
mod cursor;
mod grok;
mod opencode;
#[cfg(test)]
mod tests;

/// The sync-state key holding each source's last applied stamp.
const STATE_KEY: &str = "session_lifecycle_v1";

/// One session's facts, keyed by its catalog id.
type Facts = Vec<(String, SessionLifecycle)>;

/// Applies the lifecycle facts `source` keeps outside its transcripts, and
/// returns whether the sync state moved and wants checkpointing.
///
/// `full` is false for a path-scoped tick, which skips the readers that have
/// to walk a directory to know whether anything moved.
pub(super) fn apply_for_source(
    conn: &Connection,
    state: &mut Map<String, Value>,
    roots: &crate::ProviderRoots,
    source: &str,
    full: bool,
) -> bool {
    let outcome = match source {
        "codex" => apply(conn, state, source, || codex::plan(roots)),
        "opencode" => apply(conn, state, source, || opencode::plan(roots)),
        "cursor" => apply(conn, state, source, || cursor::plan(&roots.home)),
        "claude" if full => apply(conn, state, source, || claude_desktop::plan(&roots.home)),
        "grok" if full => apply(conn, state, source, || grok::plan(conn)),
        _ => Ok(None),
    };
    match outcome {
        Ok(Some(changed)) if changed > 0 => {
            sync_note!("  [{source}] lifecycle updated on {changed} sessions");
        }
        Ok(_) => {}
        Err(ref error) => sync_note!("  [{source}] lifecycle unavailable: {error:#}"),
    }
    matches!(outcome, Ok(Some(_)))
}

/// The files outside any transcript tree whose change means a lifecycle fact
/// may have: Codex's and Cursor's state databases with their WALs, and the
/// Claude desktop app's session files. OpenCode's stores and Grok's session
/// directories are already inputs of the sweep's fingerprint.
pub(super) fn store_paths(roots: &crate::ProviderRoots) -> Vec<PathBuf> {
    let with_wal = |db: PathBuf| {
        let mut wal = db.clone().into_os_string();
        wal.push("-wal");
        [db, PathBuf::from(wal)]
    };
    let mut paths = Vec::new();
    paths.extend(with_wal(codex::state_db(roots)));
    paths.extend(with_wal(
        crate::ingest::cursor_store::editor::state_db_path(&roots.home),
    ));
    paths.extend(claude_desktop::session_files(&roots.home));
    paths
}

/// What a reader will read, and how to read it.
struct Plan {
    /// Changes whenever the facts could have. `None` when there is no store.
    stamp: Option<String>,
    read: Box<dyn FnOnce() -> Result<Facts>>,
}

impl Plan {
    fn none() -> Self {
        Self {
            stamp: None,
            read: Box::new(|| Ok(Vec::new())),
        }
    }
}

/// `Some(sessions changed)` when the reader ran and its stamp was recorded;
/// `None` when there was no store or nothing moved.
fn apply(
    conn: &Connection,
    state: &mut Map<String, Value>,
    source: &str,
    plan: impl FnOnce() -> Result<Plan>,
) -> Result<Option<usize>> {
    let plan = plan()?;
    let Some(store_stamp) = plan.stamp else {
        return Ok(None);
    };
    let rows: i64 = conn
        .prepare_cached("SELECT COUNT(*) FROM sessions WHERE source = ?1")?
        .query_row([source], |row| row.get(0))?;
    let stamp = format!("{store_stamp}:{rows}");
    let applied = state
        .get(STATE_KEY)
        .and_then(|stamps| stamps.get(source))
        .and_then(Value::as_str);
    if applied == Some(stamp.as_str()) {
        return Ok(None);
    }
    let facts = (plan.read)()?;
    // One savepoint for the source: all of its facts land or none do, and
    // the writes are one commit rather than one per session.
    conn.execute_batch("SAVEPOINT session_lifecycle")?;
    let changed = match write_facts(conn, source, &facts) {
        Ok(changed) => changed,
        Err(error) => {
            conn.execute_batch("ROLLBACK TO session_lifecycle; RELEASE session_lifecycle")?;
            return Err(error);
        }
    };
    conn.execute_batch("RELEASE session_lifecycle")?;
    let stamps = state
        .entry(STATE_KEY)
        .or_insert_with(|| Value::Object(Map::new()));
    if let Some(stamps) = stamps.as_object_mut() {
        stamps.insert(source.to_string(), Value::String(stamp));
    }
    Ok(Some(changed))
}

fn write_facts(conn: &Connection, source: &str, facts: &Facts) -> Result<usize> {
    let mut changed = 0;
    for (session_id, facts) in facts {
        crate::ingest::check_capture_cancelled()?;
        if set_session_lifecycle(conn, source, session_id, facts)? {
            changed += 1;
        }
    }
    Ok(changed)
}

/// Length and mtime of each file that exists, in order: the stamp of a
/// SQLite store is this over the database and its WAL. `None` when the first
/// (the store itself) is missing.
fn files_stamp(paths: &[PathBuf]) -> Option<String> {
    let mut stamp = String::new();
    for (index, path) in paths.iter().enumerate() {
        let Ok(metadata) = std::fs::metadata(path) else {
            if index == 0 {
                return None;
            }
            continue;
        };
        let modified = metadata
            .modified()
            .ok()
            .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |since| since.as_nanos());
        stamp.push_str(&format!("{index}:{}:{modified};", metadata.len()));
    }
    Some(stamp)
}

/// A SQLite store's stamp: the database and its write-ahead log.
fn sqlite_stamp(db: &Path) -> Option<String> {
    let mut wal = db.as_os_str().to_os_string();
    wal.push("-wal");
    files_stamp(&[db.to_path_buf(), PathBuf::from(wal)])
}

/// Opens a harness's own database read-only. Never migrates it, changes its
/// journal mode or copies it.
fn open_read_only(db: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(std::time::Duration::from_secs(2))?;
    Ok(conn)
}

/// The columns `table` has; empty when the store has no such table.
fn table_columns(conn: &Connection, table: &str) -> Result<HashSet<String>> {
    let columns = conn
        .prepare("SELECT name FROM pragma_table_info(?1)")?
        .query_map([table], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(columns)
}

/// `column` when the table has it, else a typed-null placeholder, so one
/// row mapping serves every schema version.
fn column_or_null(columns: &HashSet<String>, column: &str) -> String {
    if columns.contains(column) {
        column.to_string()
    } else {
        "NULL".to_string()
    }
}

/// A 0/1 integer column as a known boolean; null stays unknown.
fn flag(value: Option<i64>) -> Option<bool> {
    value.map(|value| value != 0)
}
