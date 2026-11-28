//! Slow facts about a session: the durable lifecycle state its harness keeps
//! about the thread, apart from anything in the transcript.
//!
//! Every field is optional and `None` means *unknown* -- the harness's store
//! was not read, or does not record the fact -- never `false`. A reader that
//! found a store saying "not archived" writes `Some(false)`; one that found
//! nothing writes nothing, and what an earlier read learned stays.
//!
//! The facts live in `sessions.lifecycle_json` as one JSON object holding only
//! the known keys. A write is an RFC 7396 merge patch (`json_patch`), so each
//! reader contributes the keys it knows without disturbing the others.

use anyhow::Result;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

/// Durable lifecycle state of one session, as its harness records it.
///
/// `docs/session-catalog.md` lists, per source, where each field is read
/// from. A field no reader fills for a source stays `None` for it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(default)]
pub struct SessionLifecycle {
    /// The harness lists the session as archived.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
    /// When it was archived, in Unix milliseconds, where the harness says.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived_at_ms: Option<i64>,
    /// The person pinned the session in the harness.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    /// The harness hides the session from its own listings.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hidden: Option<bool>,
    /// The session that spawned this one as a subagent or child, in the
    /// catalog's `session_id` space for the same source.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// The session this one was forked from, in the catalog's `session_id`
    /// space for the same source.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forked_from_session_id: Option<String>,
    /// The harness has published the session under a share link.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shared: Option<bool>,
    /// The harness records the current title as set by the person rather
    /// than generated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub renamed: Option<bool>,
    /// How many times the harness says it compacted the session's context.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compaction_count: Option<u32>,
    /// The session-level reasoning effort the harness records, verbatim.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
}

impl SessionLifecycle {
    /// Whether no fact is known.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Decodes a `lifecycle_json` column. A missing or unreadable value is
    /// "nothing known", which is what an empty object says too.
    pub(crate) fn from_column(raw: Option<String>) -> Self {
        raw.and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default()
    }

    /// The merge patch for these facts, or `None` when there are none.
    ///
    /// A session known to be not archived carries `"archived_at_ms": null`,
    /// which a merge patch reads as "remove": the timestamp stored while it
    /// was archived goes with the flag. Unknown archive state names neither
    /// key, so it clears nothing.
    pub(crate) fn to_column(&self) -> Option<String> {
        if self.is_empty() {
            return None;
        }
        let mut patch = serde_json::to_value(self).ok()?;
        if self.archived == Some(false) && self.archived_at_ms.is_none() {
            patch
                .as_object_mut()?
                .insert("archived_at_ms".into(), serde_json::Value::Null);
        }
        serde_json::to_string(&patch).ok()
    }

    /// `archived` with its timestamp, from a store whose "archived at" column
    /// is null for a session that is not archived.
    pub(crate) fn with_archived_at(mut self, archived_at_ms: Option<i64>) -> Self {
        self.archived = Some(archived_at_ms.is_some());
        self.archived_at_ms = archived_at_ms;
        self
    }
}

/// A native id as a lifecycle reference: `None` for the empty string some
/// stores use for "no parent".
pub(crate) fn non_empty_id(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// Merges `facts` into a catalog row's lifecycle, returning whether the row
/// changed.
///
/// Only the keys `facts` knows are written, so a reader never clears what
/// another one learned. A row whose stored facts already say the same is not
/// rewritten, and so not restamped for the change feed. A session with no
/// catalog row is left without one: lifecycle describes a row, it does not
/// create it.
pub(crate) fn set_session_lifecycle(
    conn: &Connection,
    source: &str,
    session_id: &str,
    facts: &SessionLifecycle,
) -> Result<bool> {
    let Some(patch) = facts.to_column() else {
        return Ok(false);
    };
    let changed = conn
        .prepare_cached(&format!(
            "UPDATE sessions SET lifecycle_json = json_patch({STORED}, ?1) \
             WHERE source = ?2 AND session_id = ?3 \
               AND json_patch({STORED}, ?1) IS NOT lifecycle_json"
        ))?
        .execute(params![patch, source, session_id])?;
    Ok(changed > 0)
}

/// The stored facts as a patch target: an unreadable value is replaced
/// rather than allowed to fail every later write.
const STORED: &str = "CASE WHEN json_valid(lifecycle_json) THEN lifecycle_json ELSE '{}' END";

/// The value the shallow catalog upsert inserts for a new row, given the
/// placeholder its patch is bound to: the patch applied to nothing, so a
/// "remove" it carries is not stored as a null member.
pub(crate) fn insert_sql(patch: &str) -> String {
    format!("json_patch('{{}}', {patch})")
}

/// The `ON CONFLICT` assignment the shallow catalog upsert uses, given the
/// placeholder its patch is bound to: incoming facts are merged over the
/// stored ones, and a row that brings none leaves them alone.
///
/// It merges the bound patch rather than `excluded.lifecycle_json`, which is
/// [`insert_sql`]'s result and has already dropped the removals.
pub(crate) fn upsert_merge_sql(patch: &str) -> String {
    format!(
        "lifecycle_json = CASE \
         WHEN {patch} IS NULL THEN sessions.lifecycle_json \
         ELSE json_patch(CASE WHEN json_valid(sessions.lifecycle_json) \
             THEN sessions.lifecycle_json ELSE '{{}}' END, {patch}) END"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        crate::store::init_db(&conn).unwrap();
        conn.execute(
            "INSERT INTO sessions (session_id, source) VALUES ('s1', 'codex')",
            [],
        )
        .unwrap();
        conn
    }

    fn stored(conn: &Connection) -> SessionLifecycle {
        SessionLifecycle::from_column(
            conn.query_row(
                "SELECT lifecycle_json FROM sessions WHERE session_id = 's1'",
                [],
                |row| row.get(0),
            )
            .unwrap(),
        )
    }

    #[test]
    fn unknown_is_absent_and_false_is_kept() {
        let facts = SessionLifecycle {
            archived: Some(false),
            ..Default::default()
        };
        assert_eq!(
            facts.to_column().as_deref(),
            Some(r#"{"archived":false,"archived_at_ms":null}"#)
        );
        // Unknown archive state names neither key.
        let pinned = SessionLifecycle {
            pinned: Some(true),
            ..Default::default()
        };
        assert_eq!(pinned.to_column().as_deref(), Some(r#"{"pinned":true}"#));
        assert_eq!(SessionLifecycle::default().to_column(), None);
        assert!(SessionLifecycle::from_column(None).is_empty());
        assert!(SessionLifecycle::from_column(Some("not json".into())).is_empty());
        // A key this build does not know is ignored, not an error.
        let newer = SessionLifecycle::from_column(Some(r#"{"pinned":true,"later":1}"#.into()));
        assert_eq!(newer.pinned, Some(true));
    }

    #[test]
    fn a_write_merges_and_an_unchanged_write_does_not_touch_the_row() {
        let conn = store();
        let archived = SessionLifecycle::default().with_archived_at(Some(1_700_000_000_000));
        assert!(set_session_lifecycle(&conn, "codex", "s1", &archived).unwrap());
        assert!(!set_session_lifecycle(&conn, "codex", "s1", &archived).unwrap());
        let effort = SessionLifecycle {
            reasoning_effort: Some("high".into()),
            ..Default::default()
        };
        assert!(set_session_lifecycle(&conn, "codex", "s1", &effort).unwrap());
        let merged = stored(&conn);
        assert_eq!(merged.archived, Some(true));
        assert_eq!(merged.archived_at_ms, Some(1_700_000_000_000));
        assert_eq!(merged.reasoning_effort.as_deref(), Some("high"));
        // Nothing known writes nothing, and never clears.
        assert!(
            !set_session_lifecycle(&conn, "codex", "s1", &SessionLifecycle::default()).unwrap()
        );
        assert_eq!(stored(&conn), merged);
        // Unarchiving is a fact too.
        let unarchived = SessionLifecycle {
            archived: Some(false),
            ..Default::default()
        };
        assert!(set_session_lifecycle(&conn, "codex", "s1", &unarchived).unwrap());
        assert_eq!(stored(&conn).archived, Some(false));
        // ...and takes the time it was archived with it, leaving the rest.
        assert_eq!(stored(&conn).archived_at_ms, None);
        assert_eq!(stored(&conn).reasoning_effort.as_deref(), Some("high"));
        let raw: String = conn
            .query_row("SELECT lifecycle_json FROM sessions", [], |row| row.get(0))
            .unwrap();
        assert!(!raw.contains("archived_at_ms"), "{raw}");
        assert!(!set_session_lifecycle(&conn, "codex", "s1", &unarchived).unwrap());
    }

    #[test]
    fn a_session_without_a_row_gets_none_and_bad_stored_json_is_replaced() {
        let conn = store();
        let pinned = SessionLifecycle {
            pinned: Some(true),
            ..Default::default()
        };
        assert!(!set_session_lifecycle(&conn, "codex", "missing", &pinned).unwrap());
        conn.execute("UPDATE sessions SET lifecycle_json = 'oops'", [])
            .unwrap();
        assert!(set_session_lifecycle(&conn, "codex", "s1", &pinned).unwrap());
        assert_eq!(stored(&conn), pinned);
        assert_eq!(non_empty_id(Some("  ")), None);
        assert_eq!(non_empty_id(Some(" p1 ")).as_deref(), Some("p1"));
    }
}
