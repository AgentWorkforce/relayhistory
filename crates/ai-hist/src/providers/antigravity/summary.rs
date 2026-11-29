use super::*;
use rusqlite::OptionalExtension;
use std::collections::HashMap;

pub(super) fn scope_mentions(scope: &crate::path_scope::PathScope, brain_root: &Path) -> bool {
    roots::summary_db_paths(brain_root)
        .iter()
        .any(|path| scope.mentions(path))
}

/// Shallow candidate stamp version for Antigravity.
///
/// Bumped when Antigravity's shallow prompt/title extraction changes so cached
/// shallow rows for unchanged, untitled transcripts are re-read without
/// invalidating every other provider's shallow cache.
const SHALLOW_STAMP_VERSION: &str = "v5";

pub(super) fn stamp_with_title(base: String, title: Option<&str>) -> String {
    match title {
        Some(title) => format!(
            "{base}:{SHALLOW_STAMP_VERSION}:title:{:x}",
            Sha256::digest(title.as_bytes())
        ),
        None => format!("{base}:{SHALLOW_STAMP_VERSION}"),
    }
}

/// Apply current titles from `conversation_summaries.db` directly to
/// already-cataloged sessions under `brain_root`, without replaying
/// transcripts.
pub(super) fn reconcile_titles(
    conn: &Connection,
    brain_root: &Path,
    context: &AcquisitionContext<'_>,
) -> Result<usize> {
    let titles = read_titles_for_brain(brain_root, context);
    let mut updated = 0;
    for (native_id, title) in titles {
        crate::ingest::check_capture_cancelled()?;
        if native_id.is_empty()
            || Path::new(&native_id).components().count() != 1
            || matches!(native_id.as_str(), "." | "..")
        {
            continue;
        }
        let sid = roots::identity_for_native(context.roots, brain_root, &native_id)?;
        if !session_belongs_to_brain(conn, &sid, brain_root)? {
            continue;
        }
        if crate::ingest::set_session_title(conn, ID, &sid, Some(&title))? {
            updated += 1;
        }
    }
    Ok(updated)
}

fn session_belongs_to_brain(conn: &Connection, sid: &str, brain_root: &Path) -> Result<bool> {
    let raw_path: Option<String> = conn
        .query_row(
            "SELECT raw_path FROM sessions WHERE source = ?1 AND session_id = ?2",
            [ID, sid],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(raw_path) = raw_path else {
        return Ok(false);
    };
    Ok(roots::brain_root_of(Path::new(&raw_path))
        .is_some_and(|session_root| roots::same_brain_root(session_root, brain_root)))
}

pub(super) fn read_titles_for_brain(
    brain_root: &Path,
    context: &AcquisitionContext<'_>,
) -> HashMap<String, String> {
    let Some(db) = validated_summary_db(brain_root, context) else {
        return HashMap::new();
    };
    let loaded = crate::providers::sqlite_snapshot(context, &db, |conn| {
        if !has_summaries_table(conn)? {
            return Ok(HashMap::new());
        }
        let mut stmt = conn.prepare(
            "SELECT conversation_id, title FROM conversation_summaries WHERE title != ''",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut out = HashMap::new();
        for row in rows {
            let (id, raw) = row?;
            if let Some(title) = crate::ingest::titles::non_blank_title(Some(&raw)) {
                out.insert(id, title);
            }
        }
        Ok(out)
    });
    loaded.unwrap_or_default()
}

pub(super) fn read_title_for_transcript(
    path: &Path,
    context: &AcquisitionContext<'_>,
) -> (Option<String>, Option<PathBuf>) {
    let Ok((brain_root, native_id)) = roots::locate(context.roots, path) else {
        return (None, None);
    };
    let Some(db) = validated_summary_db(brain_root, context) else {
        return (None, None);
    };
    let loaded = crate::providers::sqlite_snapshot(context, &db, |conn| {
        if !has_summaries_table(conn)? {
            return Ok(None);
        }
        let raw: Option<String> = conn
            .query_row(
                "SELECT title FROM conversation_summaries WHERE conversation_id = ?1",
                [native_id.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        Ok(crate::ingest::titles::non_blank_title(raw.as_deref()))
    });
    match loaded {
        Ok(title) => (title, Some(db)),
        Err(_) => (None, None),
    }
}

pub(super) fn fingerprint_candidates(env: &DiscoveryEnv<'_>) -> Result<Vec<Candidate>> {
    let mut out = Vec::new();
    for brain_root in env.provider_roots.for_provider(ID) {
        let Some(db) = roots::summary_db_for_brain(brain_root) else {
            continue;
        };
        for suffix in ["", "-wal"] {
            let mut path = db.as_os_str().to_os_string();
            path.push(suffix);
            let path = PathBuf::from(path);
            let Ok((stamp, recency_hint_ms)) = crate::file_stamp_and_modified(&path) else {
                continue;
            };
            out.push(Candidate {
                source: ID,
                locator: path.to_string_lossy().into_owned(),
                session_id: None,
                recency_hint_ms,
                stamp,
            });
        }
    }
    Ok(out)
}

fn validated_summary_db(brain_root: &Path, context: &AcquisitionContext<'_>) -> Option<PathBuf> {
    let db = roots::summary_db_for_brain(brain_root)?;
    if !db.try_exists().ok()? {
        return None;
    }
    let parent = std::fs::canonicalize(db.parent()?).ok()?;
    for path in roots::summary_db_paths(brain_root) {
        if !path.try_exists().ok()? {
            continue;
        }
        let canonical = std::fs::canonicalize(&path).ok()?;
        if !canonical.starts_with(&parent) {
            return None;
        }
        context.validate(&path).ok()?;
    }
    Some(db)
}

fn has_summaries_table(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='conversation_summaries')",
        [],
        |row| row.get(0),
    )?)
}

/// Apply the lifecycle facts `conversation_summaries.db` holds to the
/// already-cataloged sessions under `brain_root`.
///
/// * `conversation_summaries.parent_conversation_id`: the conversation that
///   spawned this one; the empty string is "none".
/// * `conversations_fts.archived` (0/1): the archived flag as the app's own
///   search index carries it, one copy per indexed chunk. A conversation
///   whose chunks disagree, or that is not indexed, stays unknown.
///
/// `killed` and `status` describe a run in progress, not the thread, and are
/// not read.
///
/// Returns the sessions updated, or `None` when the store is there and could
/// not be read: its facts are unread, not absent, and the sweep must not
/// count the store as seen.
pub(super) fn reconcile_lifecycle(
    conn: &Connection,
    brain_root: &Path,
    context: &AcquisitionContext<'_>,
) -> Result<Option<usize>> {
    let Some(db) = validated_summary_db(brain_root, context) else {
        return Ok(Some(0));
    };
    let facts = match crate::providers::sqlite_snapshot(context, &db, read_lifecycle) {
        Ok(facts) => facts,
        Err(error) => {
            crate::ingest::check_capture_cancelled()?;
            eprintln!("Antigravity {} lifecycle: {error:#}", db.display());
            return Ok(None);
        }
    };
    let mut updated = 0;
    let catalog_id = |native: &str| roots::identity_for_native(context.roots, brain_root, native);
    for (native_id, mut facts) in facts {
        crate::ingest::check_capture_cancelled()?;
        if native_id.is_empty() || Path::new(&native_id).components().count() != 1 {
            continue;
        }
        let Ok(sid) = catalog_id(&native_id) else {
            continue;
        };
        // The parent is named by its native id; the catalog knows it by this.
        facts.parent_session_id = facts
            .parent_session_id
            .and_then(|parent| catalog_id(&parent).ok());
        if crate::session_lifecycle::set_session_lifecycle(conn, ID, &sid, &facts)? {
            updated += 1;
        }
    }
    Ok(Some(updated))
}

type LifecycleFacts = HashMap<String, crate::SessionLifecycle>;

fn read_lifecycle(conn: &Connection) -> Result<LifecycleFacts> {
    let mut out = LifecycleFacts::new();
    // A store without the column or the index fails to prepare: unknown.
    if let Ok(mut stmt) = conn.prepare(
        "SELECT conversation_id, parent_conversation_id FROM conversation_summaries \
         WHERE parent_conversation_id != ''",
    ) {
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get::<_, String>(1)?)))?;
        for row in rows {
            let (id, parent): (String, String) = row?;
            out.entry(id).or_default().parent_session_id = Some(parent);
        }
    }
    if let Ok(mut stmt) = conn.prepare(
        "SELECT conversation_id, MIN(archived), MAX(archived) FROM conversations_fts \
         GROUP BY conversation_id",
    ) {
        let rows = stmt.query_map([], |row| {
            let flags: (Option<i64>, Option<i64>) = (row.get(1)?, row.get(2)?);
            Ok((row.get::<_, String>(0)?, flags))
        })?;
        for (id, (low, high)) in rows.flatten() {
            if low == high {
                out.entry(id).or_default().archived = low.map(|flag| flag != 0);
            }
        }
    }
    Ok(out)
}
