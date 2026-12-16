//! Cache-only SQL listing and keyset pagination over the `sessions` catalog.

use anyhow::Result;
use rusqlite::Connection;
use serde::Serialize;

use crate::SessionScope;

use super::{row_to_session, ShallowSession, DEFAULT_CATALOG_LIMIT, SESSION_COLUMNS};

/// A precise continuation point in the catalog's total order.
///
/// The catalog is ordered `(last_activity_ms DESC, source ASC, session_id ASC)`.
/// Recency alone is not a key: a single discovery pass can stamp dozens of
/// sessions with the same mtime-derived millisecond, and a cursor that carries
/// only a timestamp silently drops every row tied with the page boundary. The
/// identity columns make the cursor total.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogCursor {
    /// Last activity of the final row on the previous page; `None` for a row
    /// whose recency is unknown (those sort last, after every dated row).
    pub last_activity_ms: Option<i64>,
    /// Source of the final row on the previous page.
    pub source: String,
    /// Session id of the final row on the previous page.
    pub session_id: String,
}

/// Options for the cache-only catalog listing.
#[derive(Debug, Clone, Default)]
pub struct CatalogListOptions {
    /// Which presences to include. Defaults to local for compatibility.
    pub scope: SessionScope,
    /// Restrict to these sources. Empty means every discoverable source.
    pub sources: Vec<String>,
    /// Row cap; defaults to [`DEFAULT_CATALOG_LIMIT`].
    pub limit: Option<i64>,
    /// Coarse cutoff: only sessions strictly older than this millisecond.
    /// Convenient for "show me anything before last Tuesday", but it cannot
    /// separate rows that share a millisecond — use [`CatalogListOptions::after`]
    /// to walk pages. Ignored when `after` is set.
    pub before_ms: Option<i64>,
    /// Precise continuation from the previous page's `next_cursor`.
    pub after: Option<CatalogCursor>,
    /// Restrict to one canonical project identity, as
    /// [`ShallowSession::project_key`] spells it (`host/owner/repo`, or the
    /// working directory for a checkout with no remote). Exact match, not a
    /// prefix: `github.com/org/repo` and `github.com/org/repo-fork` are
    /// different projects.
    pub project_key: Option<String>,
    /// Leave out delegated children: sessions another session delegated
    /// work to, which are part of that session rather than conversations of
    /// their own.
    pub exclude_delegated: bool,
}

/// One page of the catalog plus the cursor that continues it.
#[derive(Debug, Clone, Default)]
pub struct SessionCatalogPage {
    /// Scope applied to this cache-only page.
    pub scope: SessionScope,
    /// The rows, newest first.
    pub sessions: Vec<ShallowSession>,
    /// Pass as [`CatalogListOptions::after`] for the next page. `None` when
    /// this page did not fill its limit, i.e. the catalog is exhausted.
    pub next_cursor: Option<CatalogCursor>,
}

/// The catalog listing query and its bound arguments.
///
/// Built in one place so the query-plan test asserts the plan of the statement
/// that actually runs.
pub(super) fn catalog_list_query(
    options: &CatalogListOptions,
) -> (String, Vec<Box<dyn rusqlite::ToSql>>) {
    // Every filter below is appended as ` AND …`.
    let mut sql = format!("SELECT {SESSION_COLUMNS} FROM sessions WHERE 1 = 1");
    let mut args: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
    match options.scope {
        SessionScope::Local => sql.push_str(
            " AND (EXISTS (SELECT 1 FROM session_presences p WHERE p.source = sessions.source AND p.session_id = sessions.session_id AND p.location = 'local') \
               OR NOT EXISTS (SELECT 1 FROM session_presences p WHERE p.source = sessions.source AND p.session_id = sessions.session_id))",
        ),
        SessionScope::Remote => sql.push_str(
            " AND EXISTS (SELECT 1 FROM session_presences p WHERE p.source = sessions.source AND p.session_id = sessions.session_id AND p.location = 'remote')",
        ),
        SessionScope::All => {}
    }
    let multi_source_after = options.after.is_some()
        && options.sources.len() > 1
        && options.scope != SessionScope::Remote;
    if !options.sources.is_empty() && !multi_source_after {
        let placeholders = vec!["?"; options.sources.len()].join(", ");
        // For multi-provider remote continuations, keep the IN filter out of
        // index selection so SQLite drives from the shared recency index and
        // stops once the page fills instead of walking local-only rows of a
        // selected provider with no remote matches.
        let column = if options.after.is_some() && options.sources.len() > 1 {
            "+source"
        } else {
            "source"
        };
        sql.push_str(&format!(" AND {column} IN ({placeholders})"));
        for source in &options.sources {
            args.push(Box::new(source.clone()));
        }
    }
    if let Some(project_key) = options.project_key.as_ref() {
        sql.push_str(" AND project_key = ?");
        args.push(Box::new(project_key.clone()));
    }
    if options.exclude_delegated {
        sql.push_str(
            " AND COALESCE(sessions.session_kind <> 'subagent' OR sessions.source <> 'grok', 1)",
        );
        sql.push_str(&format!(
            " AND NOT {}",
            crate::relationships::delegated_child_sql("sessions.source", "sessions.session_id")
        ));
    }
    let limit = options.limit.unwrap_or(DEFAULT_CATALOG_LIMIT);
    if let Some(cursor) = &options.after {
        sql = if multi_source_after {
            catalog_after_multi_source(sql, &mut args, cursor, &options.sources, limit)
        } else {
            catalog_after(sql, &mut args, cursor, &options.sources)
        };
    } else if let Some(before_ms) = options.before_ms {
        sql.push_str(" AND last_activity_ms < ?");
        args.push(Box::new(before_ms));
    }
    sql.push_str(" ORDER BY last_activity_ms DESC, source ASC, session_id ASC LIMIT ?");
    args.push(Box::new(limit));
    (sql, args)
}

/// For multi-provider continuations, seek each selected source with its own
/// bounded `idx_sessions_source_recency` range so neither large equal-time tie
/// groups nor excluded providers' rows are scanned.
fn catalog_after_multi_source(
    sql: String,
    args: &mut Vec<Box<dyn rusqlite::ToSql>>,
    cursor: &CatalogCursor,
    sources: &[String],
    limit: i64,
) -> String {
    let mut unique: Vec<&str> = Vec::with_capacity(sources.len());
    for source in sources {
        if !unique.contains(&source.as_str()) {
            unique.push(source.as_str());
        }
    }
    let mut branches = Vec::new();
    for source in unique {
        append_source_after_branches(&mut branches, args, source, cursor, limit);
    }
    if branches.is_empty() {
        return format!("WITH eligible AS NOT MATERIALIZED ({sql}) SELECT * FROM eligible WHERE 0");
    }
    format!(
        "WITH eligible AS NOT MATERIALIZED ({sql}) SELECT * FROM ({})",
        branches.join(" UNION ALL ")
    )
}

fn append_source_after_branches(
    branches: &mut Vec<&'static str>,
    args: &mut Vec<Box<dyn rusqlite::ToSql>>,
    source: &str,
    cursor: &CatalogCursor,
    limit: i64,
) {
    let ord = source.cmp(cursor.source.as_str());
    if let Some(ms) = cursor.last_activity_ms {
        if ord == std::cmp::Ordering::Equal {
            branches.push("SELECT * FROM (SELECT * FROM eligible WHERE source = ? AND last_activity_ms = ? AND session_id > ? ORDER BY last_activity_ms DESC, session_id ASC LIMIT ?)");
            args.push(Box::new(source.to_owned()));
            args.push(Box::new(ms));
            args.push(Box::new(cursor.session_id.clone()));
            args.push(Box::new(limit));
        } else if ord == std::cmp::Ordering::Greater {
            branches.push("SELECT * FROM (SELECT * FROM eligible WHERE source = ? AND last_activity_ms = ? ORDER BY last_activity_ms DESC, session_id ASC LIMIT ?)");
            args.push(Box::new(source.to_owned()));
            args.push(Box::new(ms));
            args.push(Box::new(limit));
        }
        branches.push("SELECT * FROM (SELECT * FROM eligible WHERE source = ? AND last_activity_ms < ? ORDER BY last_activity_ms DESC, session_id ASC LIMIT ?)");
        args.push(Box::new(source.to_owned()));
        args.push(Box::new(ms));
        args.push(Box::new(limit));
        branches.push("SELECT * FROM (SELECT * FROM eligible WHERE source = ? AND last_activity_ms IS NULL ORDER BY session_id ASC LIMIT ?)");
        args.push(Box::new(source.to_owned()));
        args.push(Box::new(limit));
    } else if ord == std::cmp::Ordering::Equal {
        branches.push("SELECT * FROM (SELECT * FROM eligible WHERE source = ? AND last_activity_ms IS NULL AND session_id > ? ORDER BY session_id ASC LIMIT ?)");
        args.push(Box::new(source.to_owned()));
        args.push(Box::new(cursor.session_id.clone()));
        args.push(Box::new(limit));
    } else if ord == std::cmp::Ordering::Greater {
        branches.push("SELECT * FROM (SELECT * FROM eligible WHERE source = ? AND last_activity_ms IS NULL ORDER BY session_id ASC LIMIT ?)");
        args.push(Box::new(source.to_owned()));
        args.push(Box::new(limit));
    }
}

/// Disjoint ranges let SQLite seek by timestamp and then by the ascending
/// tie-breakers. A comparison alone excludes the NULL tail.
fn catalog_after(
    mut sql: String,
    args: &mut Vec<Box<dyn rusqlite::ToSql>>,
    cursor: &CatalogCursor,
    sources: &[String],
) -> String {
    if let Some(ms) = cursor.last_activity_ms {
        args.push(Box::new(ms));
    }
    // A source-leading index needs a scalar bound within a large tie.
    let tie = if sources == std::slice::from_ref(&cursor.source) {
        "session_id > ?"
    } else {
        args.push(Box::new(cursor.source.clone()));
        "(source, session_id) > (?, ?)"
    };
    args.push(Box::new(cursor.session_id.clone()));
    if let Some(ms) = cursor.last_activity_ms {
        args.push(Box::new(ms));
        format!(
            "WITH eligible AS NOT MATERIALIZED ({sql}) \
             SELECT * FROM eligible WHERE last_activity_ms = ? AND {tie} \
             UNION ALL SELECT * FROM eligible WHERE last_activity_ms < ? \
             UNION ALL SELECT * FROM eligible WHERE last_activity_ms IS NULL"
        )
    } else {
        sql.push_str(&format!(" AND last_activity_ms IS NULL AND {tie}"));
        sql
    }
}

/// List the session catalog straight out of the database.
///
/// Pure SQL over `sessions`: no filesystem access, no provider I/O, and no
/// scan of `history` / `session_events` / `tool_calls`.
///
/// Rows come back in the catalog's total order:
/// `(last_activity_ms DESC, source ASC, session_id ASC)`, with rows of unknown
/// recency last. Use [`list_session_catalog_page`] to paginate.
pub fn list_session_catalog(
    conn: &Connection,
    options: &CatalogListOptions,
) -> Result<Vec<ShallowSession>> {
    // Only pre-provenance archives may need a recorded URL to recover
    // the key before applying the limit. Current catalogs seek directly.
    let legacy = options.project_key.is_some() && !crate::store::has_project_origin(conn)?;
    let mut query;
    let options_for_sql = if legacy {
        query = options.clone();
        query.project_key = None;
        query.limit = Some(-1);
        &query
    } else {
        options
    };
    let (sql, args) = catalog_list_query(options_for_sql);
    let mut stmt = conn.prepare(&sql)?;
    let params = rusqlite::params_from_iter(args.iter().map(|arg| arg.as_ref()));
    let rows = stmt
        .query_map(params, row_to_session)?
        .filter(|row| {
            !legacy
                || row
                    .as_ref()
                    .map_or(true, |r| r.project_key == options.project_key)
        })
        .take(options.limit.unwrap_or(DEFAULT_CATALOG_LIMIT) as usize)
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// [`list_session_catalog`] plus the cursor that continues it.
///
/// The cursor is `None` once a page comes back short of its limit, so a
/// caller walks the catalog by following `next_cursor` until it is absent —
/// no duplicated and no skipped rows, even when a whole page shares one
/// millisecond.
pub fn list_session_catalog_page(
    conn: &Connection,
    options: &CatalogListOptions,
) -> Result<SessionCatalogPage> {
    let sessions = list_session_catalog(conn, options)?;
    let limit = options.limit.unwrap_or(DEFAULT_CATALOG_LIMIT);
    let next_cursor = (limit > 0 && sessions.len() as i64 >= limit)
        .then(|| sessions.last())
        .flatten()
        .map(|row| CatalogCursor {
            last_activity_ms: row.last_activity_ms,
            source: row.source.clone(),
            session_id: row.session_id.clone(),
        });
    Ok(SessionCatalogPage {
        scope: options.scope,
        sessions,
        next_cursor,
    })
}
