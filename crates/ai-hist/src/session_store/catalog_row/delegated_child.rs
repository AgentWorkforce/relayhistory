//! A delegated child read as a catalog row: a subagent or child thread the
//! catalog keeps no row for, described from the evidence stored under it.

use crate::session_store::{CatalogSession, Error, Source};
use rusqlite::Connection;

/// `session_id` as a delegated child: its catalog-shaped description, read
/// from the evidence stored under it, or `None` unless some session
/// delegated to it and the store holds something under it.
///
/// Reached only when the catalog has no row for the id, so a catalogued
/// session's read never pays for it, and answered by one statement.
///
/// Every field is one the child's own rows recorded. The catalog's derived
/// excerpts (`first_prompt`, `last_assistant_text`) and source stamp have no
/// counterpart and stay empty; `locations` is empty because a child has no
/// presence apart from its parents; `raw_path` is the transcript the
/// delegation evidence names.
pub(super) fn delegated_child_session(
    conn: &Connection,
    source: Source,
    session_id: &str,
) -> Result<Option<CatalogSession>, Error> {
    let name = source.as_str();
    let row = conn
        .prepare_cached(DELEGATED_CHILD_SQL)
        .and_then(|mut statement| {
            rusqlite::OptionalExtension::optional(statement.query_row(
                rusqlite::params![
                    name,
                    session_id,
                    crate::relationships::RELATIONSHIP_DELEGATED
                ],
                |row| {
                    let session = CatalogSession::delegated(source, session_id, row)?;
                    Ok((session, row.get::<_, Option<String>>(7)?))
                },
            ))
        })
        .map_err(Error::sql)?;
    let Some((mut session, models)) = row else {
        return Ok(None);
    };
    if let Some(json) = models {
        session.models = serde_json::from_str::<Vec<String>>(&json)
            .map_err(|error| Error::Query(format!("delegated child models: {error}")))?;
    }
    Ok(Some(session))
}

/// [`delegated_child_session`]'s one statement, `?1`/`?2` the child and `?3`
/// the delegated kind. No row unless a delegation edge names the child and
/// one of the tables a child's evidence lands in holds a row under it; each
/// probe and field is a seek on an index leading with `(source, session)`.
///
/// The fields: the activity window; the first recorded working directory;
/// the last recorded branch and agent version; the project identity the first
/// keyed event resolved to, with its method; the models in order of first use
/// (`<synthetic>` is the placeholder Claude Code writes on its own notices,
/// not a model, and the catalog leaves it out the same way); and the
/// transcript a delegation edge names (ordered with `+` so the lookup stays
/// on the child index rather than walking the primary key or locator index).
const DELEGATED_CHILD_SQL: &str = "SELECT \
     (SELECT MIN(ts_ms) FROM session_events WHERE source = ?1 AND session_id = ?2), \
     (SELECT MAX(ts_ms) FROM session_events WHERE source = ?1 AND session_id = ?2), \
     (SELECT cwd FROM session_events WHERE source = ?1 AND session_id = ?2 \
        AND cwd IS NOT NULL AND cwd <> '' ORDER BY ts_ms, id LIMIT 1), \
     (SELECT git_branch FROM session_events WHERE source = ?1 AND session_id = ?2 \
        AND git_branch IS NOT NULL AND git_branch <> '' ORDER BY ts_ms DESC, id DESC LIMIT 1), \
     (SELECT agent_version FROM session_events WHERE source = ?1 AND session_id = ?2 \
        AND agent_version IS NOT NULL AND agent_version <> '' ORDER BY ts_ms DESC, id DESC LIMIT 1), \
     (SELECT project_key FROM session_events WHERE source = ?1 AND session_id = ?2 \
        AND project_key IS NOT NULL AND project_key <> '' ORDER BY ts_ms, id LIMIT 1), \
     (SELECT project_key_method FROM session_events WHERE source = ?1 AND session_id = ?2 \
        AND project_key IS NOT NULL AND project_key <> '' ORDER BY ts_ms, id LIMIT 1), \
     (SELECT json_group_array(model) FROM ( \
        SELECT model FROM ( \
          SELECT model, ts_ms, id, \
            ROW_NUMBER() OVER (PARTITION BY model ORDER BY ts_ms, id) AS nth \
          FROM session_events WHERE source = ?1 AND session_id = ?2 \
            AND model IS NOT NULL AND model <> '' AND lower(trim(model)) <> '<synthetic>' \
        ) WHERE nth = 1 ORDER BY ts_ms, id)), \
     (SELECT evidence_locator FROM session_relationships \
        WHERE source = ?1 AND child_session_id = ?2 AND relationship = ?3 \
          AND +evidence_locator IS NOT NULL AND +evidence_locator <> '' \
        ORDER BY +parent_session_id, +relationship_uid LIMIT 1) \
     WHERE EXISTS(SELECT 1 FROM session_relationships WHERE source = ?1 \
             AND child_session_id = ?2 AND relationship = ?3 \
             AND +parent_session_id <> +child_session_id) \
       AND (EXISTS(SELECT 1 FROM session_events WHERE source = ?1 AND session_id = ?2) \
         OR EXISTS(SELECT 1 FROM tool_calls WHERE source = ?1 AND session_id = ?2) \
         OR EXISTS(SELECT 1 FROM session_markers WHERE source = ?1 AND session_id = ?2) \
         OR EXISTS(SELECT 1 FROM file_edits WHERE source = ?1 AND session_id = ?2) \
         OR EXISTS(SELECT 1 FROM history WHERE source = ?1 AND session_id = ?2) \
         OR EXISTS(SELECT 1 FROM session_relationships \
                   WHERE source = ?1 AND parent_session_id = ?2))";
