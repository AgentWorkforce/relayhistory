//! Codex's thread table: `state_5.sqlite`, table `threads`.
//!
//! * `archived` (0/1) and `archived_at` (Unix seconds, null until archived).
//! * `is_pinned` (0/1), on builds that have the column.
//! * `source`: the string `vscode`/`cli`/... for a thread a person started,
//!   or JSON for a subagent; `$.subagent.thread_spawn.parent_thread_id` names
//!   the thread that spawned it. Other subagent kinds (`{"subagent":
//!   {"other": "guardian"}}`) name no parent.
//! * `reasoning_effort`, the thread's effort setting, verbatim.
//!
//! `attached_thread_parent_id` and `name` are left alone: nothing observed
//! says what the first links, and Codex writes `name` for its own generated
//! names as well as a person's rename.

use super::{column_or_null, flag, open_read_only, sqlite_stamp, table_columns, Facts, Plan};
use crate::session_lifecycle::{non_empty_id, SessionLifecycle};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::Value;

pub(super) fn state_db(roots: &crate::ProviderRoots) -> std::path::PathBuf {
    roots.codex_sqlite_root().join("state_5.sqlite")
}

pub(super) fn plan(roots: &crate::ProviderRoots) -> Result<Plan> {
    let db = state_db(roots);
    Ok(Plan {
        stamp: sqlite_stamp(&db),
        read: Box::new(move || Ok(read(&open_read_only(&db)?)?.into())),
    })
}

fn read(src: &Connection) -> Result<Facts> {
    let columns = table_columns(src, "threads")?;
    if !columns.contains("id") {
        return Ok(Vec::new());
    }
    let select = |column| column_or_null(&columns, column);
    let sql = format!(
        "SELECT id, {}, {}, {}, {}, {} FROM threads",
        select("archived"),
        select("archived_at"),
        select("is_pinned"),
        select("source"),
        select("reasoning_effort"),
    );
    let mut stmt = src.prepare(&sql)?;
    let rows = stmt.query_map([], |row| {
        let archived = flag(row.get(1)?);
        let facts = SessionLifecycle {
            archived,
            archived_at_ms: archived_at_ms(archived, row.get(2)?),
            pinned: flag(row.get(3)?),
            parent_session_id: spawning_thread(row.get::<_, Option<String>>(4)?.as_deref()),
            reasoning_effort: non_empty_id(row.get::<_, Option<String>>(5)?.as_deref()),
            ..Default::default()
        };
        Ok((row.get::<_, String>(0)?, facts))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// `archived_at` is Unix seconds, and only says anything while the thread is
/// archived.
fn archived_at_ms(archived: Option<bool>, archived_at: Option<i64>) -> Option<i64> {
    archived_at
        .filter(|at| *at > 0 && archived == Some(true))
        .map(|at| at.saturating_mul(1000))
}

/// The parent a subagent thread's `source` names, when it names one.
fn spawning_thread(source: Option<&str>) -> Option<String> {
    let source: Value = serde_json::from_str(source?).ok()?;
    non_empty_id(
        source
            .pointer("/subagent/thread_spawn/parent_thread_id")
            .and_then(Value::as_str),
    )
}
