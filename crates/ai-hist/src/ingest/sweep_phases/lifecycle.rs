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
//! Each reader is gated on a stamp of what it reads plus the catalog rows it
//! could describe, kept in the sync state: an unmoved store over the same
//! sessions is not opened. A reader that fails, or that could not read part
//! of its store, is noted and skipped -- these are facts about a session,
//! never a reason to fail its sweep. Its stamp is left unrecorded and the
//! sweep is told its coverage is incomplete, so the sweep's own fingerprint
//! is not sealed over the miss and the next one tries again.
//!
//! Adapter-owned providers (`crate::providers`) already hold their session
//! row when they write the catalog, and set lifecycle there instead.

use crate::change_feed::{catalog_writes_move_the_head, read_head};
use crate::session_lifecycle::{set_session_lifecycle, SessionLifecycle};
use anyhow::Result;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

pub(crate) mod claude_desktop;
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

/// What a reader got out of its store.
#[derive(Default)]
struct Reading {
    facts: Facts,
    /// Parts of the store that exist but could not be read. Their facts are
    /// missing from `facts`, not absent from the store.
    unread: usize,
}

impl From<Facts> for Reading {
    fn from(facts: Facts) -> Self {
        Self { facts, unread: 0 }
    }
}

/// What one source's lifecycle pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Pass {
    /// The sync state moved and wants checkpointing.
    pub(super) checkpoint: bool,
    /// Catalog rows changed.
    pub(super) changed: bool,
    /// A store that exists was not read, in whole or in part: the sweep has
    /// not seen everything its fingerprint counted.
    pub(super) unread: bool,
}

/// Applies the lifecycle facts `source` keeps outside its transcripts.
///
/// `full` is false for a path-scoped tick, which skips the readers that have
/// to walk a directory to know whether anything moved.
pub(super) fn apply_for_source(
    conn: &Connection,
    state: &mut Map<String, Value>,
    roots: &crate::ProviderRoots,
    source: &str,
    full: bool,
) -> Pass {
    let outcome = match source {
        "codex" => apply(conn, state, source, || codex::plan(roots)),
        "opencode" => apply(conn, state, source, || opencode::plan(roots)),
        "cursor" => apply(conn, state, source, || cursor::plan(&roots.home)),
        "claude" if full => apply(conn, state, source, || claude_desktop::plan(&roots.home)),
        "grok" if full => apply(conn, state, source, || grok::plan(conn)),
        _ => Ok(None),
    };
    match outcome {
        Ok(Some(applied)) => {
            if applied.changed > 0 {
                sync_note!(
                    "  [{source}] lifecycle updated on {} sessions",
                    applied.changed
                );
            }
            if applied.unread > 0 {
                sync_note!(
                    "  [{source}] lifecycle incomplete: {} unreadable; will retry",
                    applied.unread
                );
            }
            Pass {
                checkpoint: applied.unread == 0,
                changed: applied.changed > 0,
                unread: applied.unread > 0,
            }
        }
        Ok(None) => Pass {
            checkpoint: false,
            changed: false,
            unread: false,
        },
        Err(error) => {
            sync_note!("  [{source}] lifecycle unavailable: {error:#}");
            Pass {
                checkpoint: false,
                changed: false,
                unread: true,
            }
        }
    }
}

/// The files outside any transcript tree whose change means a lifecycle fact
/// may have: Codex's state database with its WAL, and the Claude desktop
/// app's session files. OpenCode's stores and Grok's session directories are
/// already inputs of the sweep's fingerprint, and the Cursor editor's
/// database is counted by [`store_stamps`] instead.
pub(super) fn store_paths(roots: &crate::ProviderRoots) -> Option<Vec<PathBuf>> {
    let db = codex::state_db(roots);
    let mut wal = db.clone().into_os_string();
    wal.push("-wal");
    let mut paths = vec![db, PathBuf::from(wal)];
    let (files, unread) = claude_desktop::session_files(&roots.home);
    paths.extend(files);
    (unread == 0).then_some(paths)
}

/// The stores whose place in the sweep's fingerprint is a stamp of the facts
/// in them rather than of the file: `(locator, stamp)`.
///
/// The Cursor editor rewrites `state.vscdb` for everything it remembers --
/// panel layout, recent files -- so the file's own stamp would move on every
/// sync of a machine with the editor open and the sweep would never be
/// skipped. Its archive flags are stamped instead, the way discovery stamps
/// each composer from its own rows.
pub(super) fn store_stamps(roots: &crate::ProviderRoots) -> Vec<(String, String)> {
    let db = crate::ingest::cursor_store::editor::state_db_path(&roots.home);
    cursor::facts_stamp(&db)
        .map(|stamp| (format!("lifecycle:{}", db.display()), stamp))
        .into_iter()
        .collect()
}

/// What a reader will read, and how to read it.
struct Plan {
    /// Changes whenever the facts could have. `None` when there is no store.
    stamp: Option<String>,
    read: Box<dyn FnOnce() -> Result<Reading>>,
}

impl Plan {
    fn none() -> Self {
        Self {
            stamp: None,
            read: Box::new(|| Ok(Reading::default())),
        }
    }
}

/// A reader that ran.
struct Applied {
    /// Sessions whose stored facts changed.
    changed: usize,
    /// Parts of the store left unread. The stamp is recorded only at zero.
    unread: usize,
}

enum StampFreshness {
    Stale,
    Current,
    Advance(crate::change_feed::Watermark),
}

/// An unchanged feed head proves that no session moved. If another source
/// advanced the clock, seek only the newer catalog rows and tombstones.
/// A replacement can reuse both the rowid and the old count.
fn still_current(
    conn: &Connection,
    source: &str,
    store: &str,
    applied: &str,
) -> Result<StampFreshness> {
    let head = read_head(conn)?;
    let Some(previous) = applied.strip_prefix(&format!("feed:{}:", head.epoch)) else {
        return Ok(StampFreshness::Stale);
    };
    let Some((revision, stamp)) = previous.split_once(':') else {
        return Ok(StampFreshness::Stale);
    };
    let Ok(revision) = revision.parse::<u64>() else {
        return Ok(StampFreshness::Stale);
    };
    if stamp != store || revision > head.revision || !catalog_writes_move_the_head(conn)? {
        return Ok(StampFreshness::Stale);
    }
    if revision == head.revision {
        return Ok(StampFreshness::Current);
    }
    let changed = conn
        .prepare_cached(
            "SELECT 1 FROM sessions INDEXED BY idx_sessions_revision
         WHERE revision>?1 AND source=?2
         UNION ALL SELECT 1 FROM evidence_tombstones INDEXED BY idx_evidence_tombstones_kind_revision
         WHERE kind='session' AND revision>?1 AND source=?2 LIMIT 1",
        )?
        .exists(rusqlite::params![revision, source])?;
    if changed {
        Ok(StampFreshness::Stale)
    } else {
        Ok(StampFreshness::Advance(head))
    }
}

fn record_stamp(
    state: &mut Map<String, Value>,
    source: &str,
    head: &crate::change_feed::Watermark,
    store_stamp: &str,
) {
    let stamps = state
        .entry(STATE_KEY)
        .or_insert_with(|| Value::Object(Map::new()));
    if let Some(stamps) = stamps.as_object_mut() {
        let stamp = format!("feed:{}:{}:{store_stamp}", head.epoch, head.revision);
        stamps.insert(source.to_string(), Value::String(stamp));
    }
}

/// `Some` when the reader ran or advanced its saved feed revision; `None` when
/// there was no store or the saved stamp already matches the feed head.
fn apply(
    conn: &Connection,
    state: &mut Map<String, Value>,
    source: &str,
    plan: impl FnOnce() -> Result<Plan>,
) -> Result<Option<Applied>> {
    let plan = plan()?;
    let Some(store_stamp) = plan.stamp else {
        return Ok(None);
    };
    let applied = state
        .get(STATE_KEY)
        .and_then(|stamps| stamps.get(source))
        .and_then(Value::as_str);
    if let Some(applied) = applied {
        match still_current(conn, source, &store_stamp, applied)? {
            StampFreshness::Current => return Ok(None),
            StampFreshness::Advance(head) => {
                record_stamp(state, source, &head, &store_stamp);
                return Ok(Some(Applied {
                    changed: 0,
                    unread: 0,
                }));
            }
            StampFreshness::Stale => {}
        }
    }
    let Reading { facts, unread } = (plan.read)()?;
    // One savepoint for the source: all of its facts land or none do, and
    // the writes are one commit rather than one per session.
    let (changed, head) = crate::store::with_savepoint(conn, "session_lifecycle", |conn| {
        let changed = write_facts(conn, source, &facts)?;
        // Capture our own revisions before releasing the savepoint. A
        // concurrent write after release must invalidate the next pass.
        Ok((changed, read_head(conn)?))
    })?;
    // What was read is kept either way; the stamp says "all of it was".
    if unread == 0 {
        record_stamp(state, source, &head, &store_stamp);
    }
    Ok(Some(Applied { changed, unread }))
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

/// A file's bytes: `Ok(None)` when it is not there, which is an answer, and
/// an error when it is there and cannot be read, which is not.
fn read_if_present(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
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
