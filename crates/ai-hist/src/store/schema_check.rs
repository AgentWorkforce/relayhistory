//! Whether a database already has the schema [`super::init_db`] would apply.

use super::{
    EVIDENCE_LOCATION_TABLES, REQUIRED_HISTORY_COLUMNS, REQUIRED_HYDRATION_CHECKPOINT_COLUMNS,
    REQUIRED_HYDRATION_CURSOR_COLUMNS, REQUIRED_SCHEMA_MIGRATIONS, REQUIRED_SESSION_EVENT_COLUMNS,
    REQUIRED_SESSION_MARKER_COLUMNS, REQUIRED_SESSION_PRESENCE_COLUMNS,
    REQUIRED_SESSION_RELATIONSHIP_COLUMNS, REQUIRED_TABLES, REQUIRED_TRIGGERS,
};
use anyhow::Result;
use rusqlite::Connection;
use std::collections::{HashMap, HashSet};

/// Columns [`super::init_db`] adds to `sessions` after the original DDL. The shallow
/// session catalog (`ai-hist sessions list` / `discover`) reads every one of
/// them, so a read-only handle over a database that predates them would fail
/// with `no such column` instead of migrating.
pub(super) const REQUIRED_SESSIONS_COLUMNS: &[&str] = &[
    "first_prompt",
    "models_json",
    "originator",
    "agent_version",
    "repo_url",
    "initial_commit",
    "workspace_roots_json",
    "source_stamp",
    "discovery_state",
    // Canonical project identity (issue #175). Every catalog read selects
    // both, so a database that predates them must migrate before a read-only
    // handle can serve one.
    "project_key",
    "project_key_method",
    // The name the harness gave the session; every catalog read selects it.
    "title",
    // Provider-native kind, used when a delegated session has no observed parent.
    "session_kind",
    // The name other sessions address this one by (Claude's `agent-name`).
    "agent_name",
    // Durable lifecycle facts the harness keeps about the thread, as JSON.
    "lifecycle_json",
];

/// A single validation pass. Never carry this across opens, or from the
/// optimistic check into the check under the migration lock.
#[derive(Default)]
pub(crate) struct Schema {
    tables: HashSet<String>,
    indexes: HashSet<String>,
    triggers: HashMap<String, String>,
    views: HashMap<String, String>,
    migrations: HashSet<String>,
}

impl Schema {
    fn load(conn: &Connection) -> Result<Self> {
        let mut schema = Self::default();
        let mut stmt = conn.prepare(
            "SELECT type, name, CASE WHEN type IN ('view','trigger') THEN sql END FROM sqlite_master"
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            schema.insert(row)?;
        }
        if schema.tables.contains("schema_migrations") {
            schema.migrations = conn
                .prepare("SELECT name FROM schema_migrations WHERE name IS NOT NULL")?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
        }
        Ok(schema)
    }

    fn insert(&mut self, row: &rusqlite::Row<'_>) -> Result<()> {
        let name = row.get(1)?;
        match row.get_ref(0)?.as_str()? {
            "table" => {
                self.tables.insert(name);
            }
            "index" => {
                self.indexes.insert(name);
            }
            "trigger" => {
                self.triggers
                    .insert(name, row.get::<_, Option<String>>(2)?.unwrap_or_default());
            }
            "view" => {
                self.views
                    .insert(name, row.get::<_, Option<String>>(2)?.unwrap_or_default());
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn check(
        conn: &Connection,
        validate: impl FnOnce(&Self) -> Result<bool>,
    ) -> Result<bool> {
        let tx = super::read_snapshot_if_autocommit(conn)?;
        let result = validate(&Self::load(conn)?)?;
        if let Some(tx) = tx {
            tx.commit()?;
        }
        Ok(result)
    }

    pub(crate) fn has(&self, kind: &str, name: &str) -> bool {
        match kind {
            "table" => self.tables.contains(name),
            "index" => self.indexes.contains(name),
            "trigger" => self.triggers.contains_key(name),
            _ => false,
        }
    }

    pub(crate) fn migrated(&self, name: &str) -> bool {
        self.migrations.contains(name)
    }

    pub(crate) fn trigger_has(&self, name: &str, guard: &str) -> bool {
        self.triggers
            .get(name)
            .is_some_and(|sql| sql.contains(guard))
    }

    fn core_current(&self, conn: &Connection, indexes: &[&[&str]]) -> Result<bool> {
        Ok(
            REQUIRED_TABLES.iter().all(|name| self.tables.contains(*name))
            && REQUIRED_TRIGGERS.iter().all(|name| self.triggers.contains_key(*name))
            // The stored grouping key must match the current view exactly.
            && self.views.get("session_requests").map(String::as_str) == Some(crate::session_usage::SESSION_REQUESTS_VIEW_DDL)
            && REQUIRED_SCHEMA_MIGRATIONS.iter().all(|name| self.migrated(name))
            && indexes.iter().all(|group| group.iter().all(|name| self.indexes.contains(*name)))
            && required_columns_exist(conn)?
            && !super::retired_sources::retired_sources_present(conn, self)?,
        )
    }

    pub(super) fn writable_current(&self, conn: &Connection) -> Result<bool> {
        Ok(self.core_current(conn, &[super::REQUIRED_INDEXES])?
            && [
                "claude_pending_order",
                "claude_project_prompts",
                "claude_pending_flat_prompts",
                "store_settings",
                "retention_consumers",
                "retention_sweep",
                "retention_pending",
                "retention_changes",
            ]
            .iter()
            .all(|name| self.tables.contains(*name))
            && crate::retention::indexes_current(&self.indexes)
            && crate::observations::schema_current_in(conn, self)?
            && crate::change_feed::current_in(conn, self)?)
    }
}

pub(super) fn schema_has_required_indexes(conn: &Connection, indexes: &[&[&str]]) -> Result<bool> {
    Schema::check(conn, |schema| schema.core_current(conn, indexes))
}

// Local provenance is required only by writers. Older read-only stores
// can still serve the public projection without migrating.
pub(crate) fn has_project_origin(conn: &Connection) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM pragma_table_info('sessions') WHERE name='project_key_origin'",
        )?
        .exists([])?)
}

pub(super) fn ensure_session_columns(conn: &Connection) -> Result<()> {
    super::ensure_text_columns(conn, "sessions", REQUIRED_SESSIONS_COLUMNS)?;
    if !has_project_origin(conn)? {
        // The existing index gains the final tie-breaker of the catalog order.
        conn.execute_batch(
            "ALTER TABLE sessions ADD COLUMN project_key_origin TEXT;
                            DROP INDEX IF EXISTS idx_sessions_project_key;",
        )?;
        reconcile_legacy_remote_identities(conn)?;
    }
    Ok(())
}

// Reconcile stored remote keys with the catalog projection before direct
// indexed project filtering replaces the legacy compatibility scan.
fn reconcile_legacy_remote_identities(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT source, session_id, project_key, project_key_method, repo_url
         FROM sessions WHERE repo_url IS NOT NULL",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    let mut update = conn.prepare(
        "UPDATE sessions SET project_key = ?1, project_key_method = ?2, repo_url = ?3
         WHERE source = ?4 AND session_id = ?5",
    )?;
    for (source, session_id, key, method, url) in rows {
        let (next_key, next_method, next_url) = if let (Some("remote"), Some(stored_key)) =
            (method.as_deref(), key.as_deref())
        {
            let identity =
                crate::project_identity::CatalogIdentity::settled(&source, stored_key, Some(&url));
            (identity.key, method.clone(), identity.url)
        } else {
            let identity =
                crate::project_identity::CatalogIdentity::observe(&source, None, Some(&url));
            if identity.key.is_some() {
                (identity.key, identity.method, identity.url)
            } else {
                (key.clone(), method.clone(), identity.url)
            }
        };
        if next_key != key || next_method != method || next_url.as_deref() != Some(url.as_str()) {
            if next_key != key || next_method != method {
                conn.execute(
                    "UPDATE session_events SET project_key=?1, project_key_method=?2
                     WHERE source=?3 AND session_id=?4
                       AND (project_key IS NOT ?1 OR project_key_method IS NOT ?2)",
                    rusqlite::params![next_key, next_method, source, session_id],
                )?;
            }
            update.execute(rusqlite::params![
                next_key,
                next_method,
                next_url,
                source,
                session_id
            ])?;
        }
    }
    Ok(())
}

/// Usage reads require the event indexes too.
pub(crate) fn session_read_current(conn: &Connection) -> Result<bool> {
    schema_has_required_indexes(
        conn,
        &[
            super::REQUIRED_EVENT_READ_INDEXES,
            super::REQUIRED_EVIDENCE_READ_INDEXES,
            super::REQUIRED_RELATIONSHIP_READ_INDEXES,
        ],
    )
}

/// Whether the column set `columns_sql` reads contains every `needed` name.
fn has_columns<'a>(
    conn: &Connection,
    columns_sql: &str,
    mut needed: impl Iterator<Item = &'a str>,
) -> Result<bool> {
    let columns: HashSet<String> = conn
        .prepare(columns_sql)?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(needed.all(|name| columns.contains(name)))
}

/// Whether every table carries the columns the current schema adds to it.
fn required_columns_exist(conn: &Connection) -> Result<bool> {
    for (columns_sql, needed) in [
        (
            "SELECT name FROM pragma_table_info('history')",
            REQUIRED_HISTORY_COLUMNS,
        ),
        (
            "SELECT name FROM pragma_table_info('sessions')",
            REQUIRED_SESSIONS_COLUMNS,
        ),
        (
            "SELECT name FROM pragma_table_info('session_hydration_checkpoints')",
            REQUIRED_HYDRATION_CHECKPOINT_COLUMNS,
        ),
        (
            "SELECT name FROM pragma_table_info('session_presences')",
            REQUIRED_SESSION_PRESENCE_COLUMNS,
        ),
    ] {
        if !has_columns(conn, columns_sql, needed.iter().copied())? {
            return Ok(false);
        }
    }
    for (columns_sql, declared) in [
        (
            "SELECT name FROM pragma_table_info('session_hydration_checkpoints')",
            REQUIRED_HYDRATION_CURSOR_COLUMNS,
        ),
        (
            "SELECT name FROM pragma_table_info('session_markers')",
            REQUIRED_SESSION_MARKER_COLUMNS,
        ),
        (
            "SELECT name FROM pragma_table_info('session_events')",
            REQUIRED_SESSION_EVENT_COLUMNS,
        ),
    ] {
        if !has_columns(conn, columns_sql, declared.iter().map(|(name, _)| *name))? {
            return Ok(false);
        }
    }
    Ok(evidence_tables_have_location(conn)?
        && has_columns(
            conn,
            "SELECT name FROM pragma_table_info('session_relationships')",
            REQUIRED_SESSION_RELATIONSHIP_COLUMNS.iter().copied(),
        )?)
}

fn evidence_tables_have_location(conn: &Connection) -> Result<bool> {
    for table in EVIDENCE_LOCATION_TABLES {
        let has_location: bool = conn
            .prepare("SELECT 1 FROM pragma_table_info(?) WHERE name = 'location'")?
            .exists([table])?;
        if !has_location {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Initialize derived evidence and local maintenance schemas after core DDL.
pub(super) fn init_evidence_schemas(conn: &Connection) -> Result<()> {
    // Derived from `session_events`, so it must come after the DDL and the
    // column migrations above, and needs no backfill: the first query over an
    // upgraded database already sees every request its events describe.
    crate::session_usage::ensure_session_requests_view(conn)?;
    crate::observations::init_schema(conn)?;
    crate::retention::init_schema(conn)?;
    // After the observation schema: the stamping triggers draw on its clock.
    // The retired-source rows go last; see `delete_retired_source_rows`.
    crate::change_feed::init_schema(conn)?;
    crate::retention::init_indexes(conn)?;
    super::retired_sources::delete_retired_source_rows(conn)
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use std::cell::Cell;

    thread_local! {
        static COUNTS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    fn count(event: rusqlite::trace::TraceEvent<'_>) {
        let rusqlite::trace::TraceEvent::Stmt(_, sql) = event else {
            return;
        };
        let (objects, markers) = COUNTS.get();
        COUNTS.set((
            objects + usize::from(sql.contains("FROM sqlite_master")),
            markers + usize::from(sql.contains("FROM schema_migrations")),
        ));
    }

    #[test]
    fn validation_query_budget() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("history.db");
        let mut conn = sync_connection::open_uninitialized(&path)?;
        conn.trace_v2(
            rusqlite::trace::TraceEventCodes::SQLITE_TRACE_STMT,
            Some(count),
        )?;
        assert!(needs_migration(&conn)?);
        assert_eq!(COUNTS.take(), (1, 0));
        init_db(&conn)?;
        COUNTS.take();
        init_db(&conn)?;
        assert_eq!(COUNTS.take(), (1, 1));
        let mut reader = open_db_readonly(&path)?;
        reader.trace_v2(
            rusqlite::trace::TraceEventCodes::SQLITE_TRACE_STMT,
            Some(count),
        )?;
        assert!(session_read_current(&reader)?);
        assert_eq!(COUNTS.take(), (1, 1));

        let external = Connection::open(&path)?;
        external.execute_batch("DROP INDEX idx_session_relationships_child;")?;
        assert!(!session_read_current(&reader)?);
        assert_eq!(COUNTS.take(), (1, 1));
        init_db(&external)?;
        assert!(session_read_current(&reader)?);
        assert_eq!(COUNTS.take(), (1, 1));
        external.execute_batch(
            "DELETE FROM schema_migrations WHERE name='connector_observations_v1'",
        )?;
        assert!(needs_migration(&conn)?);
        assert_eq!(COUNTS.take(), (1, 1));
        init_db(&external)?;
        assert!(!needs_migration(&conn)?);
        assert_eq!(COUNTS.take(), (1, 1));
        Ok(())
    }
}
