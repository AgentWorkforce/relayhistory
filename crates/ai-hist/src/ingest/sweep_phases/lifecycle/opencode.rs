//! OpenCode's session tables, in every `opencode*.db` store.
//!
//! OpenCode 2 (`session_v2`):
//! * `time_archived` (Unix ms, null while not archived).
//! * `parent_id`: the session that spawned this child session.
//! * `fork_session_id`: the session this one was forked from.
//! * `share_url`: set while the session is published under a share link.
//!
//! OpenCode 1 (`session`) is read for `parent_id` only, the one of these its
//! table is known to carry; a session OpenCode 2 has copied into `session_v2`
//! is read from there.
//!
//! `time_compacting` and `time_suspended` are timestamps of a state the
//! session is in right now, not durable facts, and are not read.

use super::{column_or_null, open_read_only, sqlite_stamp, table_columns, Facts, Plan, Reading};
use crate::session_lifecycle::{non_empty_id, SessionLifecycle};
use anyhow::Result;
use rusqlite::Connection;
use std::collections::HashSet;
use std::path::PathBuf;

pub(super) fn plan(roots: &crate::ProviderRoots) -> Result<Plan> {
    let stores = crate::paths::opencode_db_files(&roots.opencode_db, roots.opencode_db_pinned);
    let stamps: Vec<String> = stores.iter().filter_map(|db| sqlite_stamp(db)).collect();
    if stamps.is_empty() {
        return Ok(Plan::none());
    }
    Ok(Plan {
        stamp: Some(stamps.join("|")),
        read: Box::new(move || Ok(read_stores(&stores))),
    })
}

/// The facts of every store, each session's from the first store that holds
/// it: the store its catalog row was indexed from
/// ([`crate::ingest::opencode_sweep::sync_opencode_dbs`]), so a copy of the
/// session in a later release channel's database says nothing about it.
///
/// A store that cannot be read is counted unread and the others are still
/// applied: one locked channel database does not hold back the rest. The
/// sessions it holds are not known, so a later store may describe one of
/// them until it reads again.
fn read_stores(stores: &[PathBuf]) -> Reading {
    let mut reading = Reading::default();
    let mut claimed: HashSet<String> = HashSet::new();
    for db in stores.iter().filter(|db| db.exists()) {
        let Ok(store) = read_store(db) else {
            reading.unread += 1;
            continue;
        };
        for (session_id, facts) in store {
            if claimed.insert(session_id.clone()) {
                reading.facts.push((session_id, facts));
            }
        }
    }
    reading
}

/// One store's sessions, each once. A session OpenCode 2 has copied into
/// `session_v2` is described by that row alone: the lifecycle write merges,
/// so applying its `session` row first would leave a parent OpenCode 2 no
/// longer records.
fn read_store(db: &std::path::Path) -> Result<Facts> {
    let src = open_read_only(db)?;
    let v2 = read_v2(&src)?;
    let in_v2: HashSet<&str> = v2
        .iter()
        .map(|(session_id, _)| session_id.as_str())
        .collect();
    let mut store = read_v1(&src)?;
    store.retain(|(session_id, _)| !in_v2.contains(session_id.as_str()));
    drop(in_v2);
    store.extend(v2);
    Ok(store)
}

/// Every session of the OpenCode 1 table, which is what makes this store
/// the one a session belongs to; its parent where the table has the column.
fn read_v1(src: &Connection) -> Result<Facts> {
    let columns = table_columns(src, "session")?;
    if !columns.contains("id") {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT id, {} FROM session WHERE id IS NOT NULL AND id <> ''",
        column_or_null(&columns, "parent_id"),
    );
    let mut stmt = src.prepare(&sql)?;
    let rows = stmt.query_map([], |row| {
        let facts = SessionLifecycle {
            parent_session_id: non_empty_id(row.get::<_, Option<String>>(1)?.as_deref()),
            ..Default::default()
        };
        Ok((row.get::<_, String>(0)?, facts))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn read_v2(src: &Connection) -> Result<Facts> {
    let columns = table_columns(src, "session_v2")?;
    if !columns.contains("id") {
        return Ok(Vec::new());
    }
    let select = |column| column_or_null(&columns, column);
    let sql = format!(
        "SELECT id, {}, {}, {}, {} FROM session_v2 WHERE id IS NOT NULL AND id <> ''",
        select("parent_id"),
        select("fork_session_id"),
        select("share_url"),
        select("time_archived"),
    );
    let has = |column: &str| columns.contains(column);
    let (knows_share, knows_archive) = (has("share_url"), has("time_archived"));
    let mut stmt = src.prepare(&sql)?;
    let rows = stmt.query_map([], |row| {
        let id = |index| -> rusqlite::Result<Option<String>> {
            Ok(non_empty_id(
                row.get::<_, Option<String>>(index)?.as_deref(),
            ))
        };
        let mut facts = SessionLifecycle {
            parent_session_id: id(1)?,
            forked_from_session_id: id(2)?,
            // Null is "not shared" only on a store that has the column.
            shared: knows_share.then_some(id(3)?.is_some()),
            ..Default::default()
        };
        if knows_archive {
            facts = facts.with_archived_at(row.get::<_, Option<i64>>(4)?.filter(|at| *at > 0));
        }
        Ok((row.get::<_, String>(0)?, facts))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
