//! Fence progress against writes to any session named by a transcript.

use super::*;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Identities {
    primary: String,
    pub(super) observed: Vec<String>,
}

impl Identities {
    pub(super) fn read(fold: &ClaudeMetaFold, meta: &ClaudeSessionMeta) -> Self {
        Self {
            primary: meta.session_id.clone(),
            observed: fold.continuity.in_log_session_ids.clone(),
        }
    }

    pub(super) fn changed(&self, conn: &Connection, revision: i64) -> Result<bool> {
        for session in &self.observed {
            if session_changed(conn, session, revision)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn conflicts(&self, conn: &Connection, accept_local: bool) -> Result<bool> {
        for session in &self.observed {
            if has_events(conn, session, accept_local)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

pub(super) fn has_events(conn: &Connection, session: &str, accept_local: bool) -> Result<bool> {
    Ok(cached_query_row(
        conn,
        "SELECT EXISTS(SELECT 1 FROM session_events
         WHERE source='claude' AND session_id=?1 AND (NOT ?2 OR location!='local'))",
        params![session, accept_local],
        |row| row.get(0),
    )?)
}

// A different Claude writer can run after sync yielded. A replaced or removed
// canonical row invalidates any cursor that previously vouched for that row.
fn session_changed(conn: &Connection, session: &str, revision: i64) -> Result<bool> {
    Ok(cached_query_row(
        conn,
        "SELECT EXISTS(SELECT 1 FROM session_events
                       WHERE source='claude' AND session_id=?1 AND revision>?2)
             OR EXISTS(SELECT 1 FROM evidence_tombstones
                       WHERE kind IN ('session','session_event','session_marker','tool_call','file_edit')
                         AND source='claude' AND session_id=?1 AND revision>?2)",
        params![session, revision],
        |row| row.get(0),
    )?)
}
