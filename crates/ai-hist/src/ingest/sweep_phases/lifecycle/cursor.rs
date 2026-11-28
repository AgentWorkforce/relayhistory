//! The Cursor editor's composer index: `globalStorage/state.vscdb`, table
//! `composerHeaders`.
//!
//! * `isArchived` (0/1), keyed by `composerId` -- the id a composer's
//!   transcript and chat store are catalogued under.
//!
//! Older editors kept the index as JSON under an `ItemTable` key; that shape
//! is not read. `isSubagent` says a composer is one without naming its parent,
//! so it sets nothing here.

use super::{flag, open_read_only, sqlite_stamp, table_columns, Facts, Plan};
use crate::session_lifecycle::SessionLifecycle;
use anyhow::Result;
use rusqlite::Connection;
use std::path::Path;

pub(super) fn plan(home: &Path) -> Result<Plan> {
    let db = crate::ingest::cursor_store::editor::state_db_path(home);
    Ok(Plan {
        stamp: sqlite_stamp(&db),
        read: Box::new(move || read(&open_read_only(&db)?)),
    })
}

fn read(src: &Connection) -> Result<Facts> {
    let columns = table_columns(src, "composerHeaders")?;
    if !columns.contains("composerId") || !columns.contains("isArchived") {
        return Ok(Vec::new());
    }
    let mut stmt = src.prepare(
        "SELECT composerId, isArchived FROM composerHeaders \
         WHERE composerId IS NOT NULL AND composerId <> ''",
    )?;
    let rows = stmt.query_map([], |row| {
        let facts = SessionLifecycle {
            archived: flag(row.get(1)?),
            ..Default::default()
        };
        Ok((row.get::<_, String>(0)?, facts))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
