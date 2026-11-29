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
use sha2::{Digest, Sha256};
use std::path::Path;

pub(super) fn plan(home: &Path) -> Result<Plan> {
    let db = crate::ingest::cursor_store::editor::state_db_path(home);
    Ok(Plan {
        stamp: sqlite_stamp(&db),
        read: Box::new(move || Ok(read(&open_read_only(&db)?)?.into())),
    })
}

/// A stamp of the facts this reader would find in `db`, for the sweep's
/// fingerprint: it moves when a composer is archived, unarchived, added or
/// removed, and for nothing else the editor writes to the file. `None` when
/// there is no database.
///
/// A database that is there and cannot be read is stamped from the file
/// instead, so its next write is still a change.
pub(super) fn facts_stamp(db: &Path) -> Option<String> {
    let file_stamp = sqlite_stamp(db)?;
    let digest = || -> Result<String> {
        let mut digest = Sha256::new();
        for (composer_id, facts) in read(&open_read_only(db)?)? {
            digest.update(composer_id.as_bytes());
            digest.update(match facts.archived {
                Some(true) => [1, 0],
                Some(false) => [2, 0],
                None => [3, 0],
            });
        }
        Ok(format!("{:x}", digest.finalize()))
    };
    Some(digest().unwrap_or_else(|_| format!("unread:{file_stamp}")))
}

fn read(src: &Connection) -> Result<Facts> {
    let columns = table_columns(src, "composerHeaders")?;
    if !columns.contains("composerId") || !columns.contains("isArchived") {
        return Ok(Vec::new());
    }
    let mut stmt = src.prepare(
        "SELECT composerId, isArchived FROM composerHeaders \
         WHERE composerId IS NOT NULL AND composerId <> '' ORDER BY composerId",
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
