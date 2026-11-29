//! Single authoritative owner for persisted `discovery_state` transitions
//! across `sessions`, `session_presences`, and `session_observations`.
//!
//! Functional core:
//! - [`PersistedDiscoveryState`] and [`AccessState`] replace stringly-typed
//!   comparisons with total enums.
//! - [`merge_sticky`], [`transition_observation`], [`project_presence`], and
//!   [`project_catalog`] define the complete finite transition/projection tables
//!   used by both production code and exhaustive invariant proofs.
//!
//! Imperative shell:
//! - Every SQL mutation to `discovery_state` goes through this module's helpers
//!   or SQL expressions, ensuring all three projections stay consistent and
//!   `observation_versions` advances whenever an observation changes.

use crate::{observations, SessionLocation};
use anyhow::Result;
use rusqlite::{params, Connection};

/// Persisted discovery state stored on `sessions`, `session_presences`, and
/// `session_observations`.
///
/// Legacy `NULL` values on `sessions.discovery_state` mean [`Self::Full`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PersistedDiscoveryState {
    Shallow,
    Full,
}

impl PersistedDiscoveryState {
    #[cfg(any(test, feature = "unstable-internal"))]
    pub const ALL: [Self; 2] = [Self::Shallow, Self::Full];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Shallow => "shallow",
            Self::Full => "full",
        }
    }

    pub fn parse_strict(value: &str) -> Option<Self> {
        match value {
            "shallow" => Some(Self::Shallow),
            "full" => Some(Self::Full),
            _ => None,
        }
    }

    /// Interpret a nullable `sessions.discovery_state` column (`NULL` means `full`).
    #[cfg(any(test, feature = "unstable-internal"))]
    pub fn from_catalog_column(value: Option<&str>) -> Self {
        match value {
            Some("shallow") => Self::Shallow,
            Some("full") | None => Self::Full,
            Some(_) => Self::Shallow,
        }
    }
}

/// Persisted observation access state stored on `session_observations.access_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AccessState {
    Available,
    Unavailable,
    Withdrawn,
}

impl AccessState {
    #[cfg(any(test, feature = "unstable-internal"))]
    pub const ALL: [Self; 3] = [Self::Available, Self::Unavailable, Self::Withdrawn];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Unavailable => "unavailable",
            Self::Withdrawn => "withdrawn",
        }
    }

    pub fn parse_strict(value: &str) -> Option<Self> {
        match value {
            "available" => Some(Self::Available),
            "unavailable" => Some(Self::Unavailable),
            "withdrawn" => Some(Self::Withdrawn),
            _ => None,
        }
    }
}

/// Actions that transition an observation's persisted discovery state.
#[cfg(any(test, feature = "unstable-internal"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DiscoveryAction {
    /// Normal discovery/ingest upsert: `Full` is sticky over `Shallow`.
    Upsert(PersistedDiscoveryState),
    /// Explicit hydration promotion.
    PromoteFull,
    /// Explicit forget or relocation invalidation demotion.
    DemoteShallow,
}

#[cfg(any(test, feature = "unstable-internal"))]
impl DiscoveryAction {
    pub const ALL: [Self; 4] = [
        Self::Upsert(PersistedDiscoveryState::Shallow),
        Self::Upsert(PersistedDiscoveryState::Full),
        Self::PromoteFull,
        Self::DemoteShallow,
    ];
}

/// Join-semilattice merge: `Full` absorbs `Shallow`.
#[cfg(any(test, feature = "unstable-internal"))]
pub const fn merge_sticky(
    current: PersistedDiscoveryState,
    incoming: PersistedDiscoveryState,
) -> PersistedDiscoveryState {
    match (current, incoming) {
        (PersistedDiscoveryState::Full, _) | (_, PersistedDiscoveryState::Full) => {
            PersistedDiscoveryState::Full
        }
        (PersistedDiscoveryState::Shallow, PersistedDiscoveryState::Shallow) => {
            PersistedDiscoveryState::Shallow
        }
    }
}

/// Pure total transition function for one observation row.
#[cfg(any(test, feature = "unstable-internal"))]
pub const fn transition_observation(
    current: PersistedDiscoveryState,
    action: DiscoveryAction,
) -> PersistedDiscoveryState {
    match action {
        DiscoveryAction::Upsert(incoming) => merge_sticky(current, incoming),
        DiscoveryAction::PromoteFull => PersistedDiscoveryState::Full,
        DiscoveryAction::DemoteShallow => PersistedDiscoveryState::Shallow,
    }
}

/// Pure projection of `session_presences.discovery_state` from its observations
/// and prior sticky presence state.
#[cfg(any(test, feature = "unstable-internal"))]
pub const fn project_presence(
    any_full_observation: bool,
    existing_presence_full: bool,
    preferred_observation: PersistedDiscoveryState,
) -> PersistedDiscoveryState {
    if any_full_observation || existing_presence_full {
        PersistedDiscoveryState::Full
    } else {
        preferred_observation
    }
}

/// Pure projection of `sessions.discovery_state` from surviving evidence,
/// remote presences/observations, and local presences/observations.
pub const fn project_catalog(
    has_surviving_events: bool,
    has_remote_full_presence: bool,
    has_remote_full_observation: bool,
    has_local_full_presence: bool,
    has_local_full_observation: bool,
) -> PersistedDiscoveryState {
    if has_surviving_events
        || has_remote_full_presence
        || has_remote_full_observation
        || has_local_full_presence
        || has_local_full_observation
    {
        PersistedDiscoveryState::Full
    } else {
        PersistedDiscoveryState::Shallow
    }
}

/// SQL expression for sticky `sessions.discovery_state` merge on shallow upsert.
pub const CATALOG_SHALLOW_UPSERT_ASSIGN: &str = "discovery_state = CASE \
    WHEN sessions.discovery_state IS NULL OR sessions.discovery_state = 'full' \
    THEN 'full' ELSE 'shallow' END";

/// SQL expression for sticky `session_presences.discovery_state` merge on upsert.
pub const PRESENCE_UPSERT_ASSIGN: &str = "discovery_state = CASE \
    WHEN session_presences.discovery_state = 'full' THEN 'full' \
    ELSE COALESCE(excluded.discovery_state, session_presences.discovery_state) END";

/// SQL expression for sticky `session_observations.discovery_state` merge on upsert.
pub const OBSERVATION_UPSERT_ASSIGN: &str = "discovery_state=CASE \
    WHEN session_observations.discovery_state='full' THEN 'full' \
    ELSE excluded.discovery_state END";

/// SQL expression for full-ingest `sessions.discovery_state` promotion.
pub const CATALOG_FULL_UPSERT_ASSIGN: &str = "discovery_state = 'full'";

/// SQL expression for sticky merge of two catalog rows during session-id migration.
/// Treats legacy `NULL` on either row as `'full'`, matching `PersistedDiscoveryState`.
pub const MIGRATE_CATALOG_MERGE_ASSIGN: &str = "discovery_state = CASE \
    WHEN COALESCE(discovery_state, 'full') = 'full' \
      OR (SELECT COALESCE(discovery_state, 'full') FROM sessions WHERE source=?1 AND session_id=?2) = 'full' \
    THEN 'full' ELSE discovery_state END";

/// SQL expression computing `session_presences.discovery_state` in
/// [`refresh_presence_projection`].
const OBSERVATION_PRESENCE_PROJECTION_EXPR: &str = "CASE \
    WHEN EXISTS(SELECT 1 FROM session_observations o WHERE o.source=?1 AND o.session_id=?2 AND o.location=?3 AND o.discovery_state='full') \
      OR EXISTS(SELECT 1 FROM session_presences p WHERE p.source=?1 AND p.session_id=?2 AND p.location=?3 AND p.discovery_state='full') \
    THEN 'full' ELSE discovery_state END";

/// Refresh the projected `session_presences` row for `(source, session_id, location)`
/// from its `session_observations`, preserving sticky `'full'` discovery state.
pub fn refresh_presence_projection(
    conn: &Connection,
    source: &str,
    session_id: &str,
    location: SessionLocation,
) -> Result<()> {
    let projection = OBSERVATION_PRESENCE_PROJECTION_EXPR;
    conn.execute(
        &format!(
            "INSERT INTO session_presences(source,session_id,location,raw_locator,source_stamp,discovery_state) \
             SELECT source,session_id,location,raw_locator,source_stamp,{projection} \
             FROM session_observations WHERE source=?1 AND session_id=?2 AND location=?3 \
             ORDER BY connector_id='legacy-unknown',access_state!='available',connector_id,connector_instance LIMIT 1 \
             ON CONFLICT(source,session_id,location) DO UPDATE SET \
             raw_locator=excluded.raw_locator,source_stamp=excluded.source_stamp,discovery_state=excluded.discovery_state"
        ),
        params![source, session_id, location.as_str()],
    )?;
    Ok(())
}

/// Promote a session and its local presence to `full` after local hydration,
/// recording the stamp and parser version on `sessions`.
pub(crate) fn promote_local_hydrated(
    conn: &Connection,
    source: &str,
    session_id: &str,
    source_stamp: Option<&str>,
    parser_version: i64,
) -> Result<()> {
    conn.prepare_cached(
        "UPDATE sessions SET discovery_state = 'full', source_stamp = ?, parser_version = ? \
         WHERE source = ? AND session_id = ?",
    )?
    .execute(params![source_stamp, parser_version, source, session_id])?;
    conn.prepare_cached(
        "UPDATE session_presences SET discovery_state = 'full' \
         WHERE source = ? AND session_id = ? AND location = 'local'",
    )?
    .execute(params![source, session_id])?;
    Ok(())
}

/// Promote a session and its remote presence to `full` after remote hydration,
/// recording the remote presence stamp.
#[cfg(test)]
pub(crate) fn promote_remote_hydrated(
    conn: &Connection,
    source: &str,
    session_id: &str,
    source_stamp: &str,
) -> Result<()> {
    conn.prepare_cached(
        "UPDATE sessions SET discovery_state = 'full' WHERE source = ? AND session_id = ?",
    )?
    .execute(params![source, session_id])?;
    conn.prepare_cached(
        "UPDATE session_presences SET discovery_state = 'full', source_stamp = ? \
         WHERE source = ? AND session_id = ? AND location = 'remote'",
    )?
    .execute(params![source_stamp, source, session_id])?;
    Ok(())
}

/// Promote a session's catalog row and local presence to `full` without
/// altering any third-party/plugin `session_observations` rows.
pub fn promote_local_session(
    conn: &Connection,
    source: &str,
    session_id: &str,
) -> Result<()> {
    conn.prepare_cached(
        "UPDATE sessions SET discovery_state = 'full' \
         WHERE source = ?1 AND session_id = ?2 AND discovery_state IS NOT 'full'",
    )?
    .execute(params![source, session_id])?;
    conn.prepare_cached(
        "UPDATE session_presences SET discovery_state = 'full' \
         WHERE source = ?1 AND session_id = ?2 AND location = 'local' AND discovery_state IS NOT 'full'",
    )?
    .execute(params![source, session_id])?;
    Ok(())
}

/// Demote a session across `sessions`, `session_presences`, and
/// `session_observations` to `shallow` (used by `forget_evidence`).
/// Returns total rows modified across all three tables.
pub fn demote_session_to_shallow(
    conn: &Connection,
    source: &str,
    session_id: &str,
) -> Result<u64> {
    let mut changed = conn
        .prepare_cached(
            "UPDATE sessions SET discovery_state = 'shallow' \
             WHERE source = ? AND session_id = ? AND discovery_state IS NOT 'shallow'",
        )?
        .execute(params![source, session_id])? as u64;
    changed += conn
        .prepare_cached(
            "UPDATE session_presences SET discovery_state = 'shallow' \
             WHERE source = ? AND session_id = ? AND discovery_state IS NOT 'shallow'",
        )?
        .execute(params![source, session_id])? as u64;
    changed += conn
        .prepare_cached(
            "UPDATE session_observations SET discovery_state = 'shallow', updated_ms = ? \
             WHERE source = ? AND session_id = ? AND discovery_state = 'full'",
        )?
        .execute(params![crate::now_ms(), source, session_id])? as u64;
    Ok(changed)
}

/// Demote local presence and local observations whose `raw_locator` no longer
/// matches `current_locator`, bump `observation_versions` for every demoted
/// observation, and recompute `sessions.discovery_state` preserving any full
/// remote view. Returns `true` if a local presence was demoted.
pub fn demote_relocated_local(
    conn: &Connection,
    source: &str,
    session_id: &str,
    current_locator: &str,
) -> Result<bool> {
    let moved = conn.execute(
        "UPDATE session_presences SET discovery_state = 'shallow' \
         WHERE source = ?1 AND session_id = ?2 AND location = 'local' \
           AND discovery_state = 'full' AND raw_locator IS NOT NULL AND raw_locator <> ?3",
        params![source, session_id, current_locator],
    )?;
    if moved == 0 {
        return Ok(false);
    }
    let demoted = observation_keys_matching(
        conn,
        source,
        session_id,
        "SELECT location, connector_id, connector_instance FROM session_observations \
         WHERE source = ?1 AND session_id = ?2 AND location = 'local' \
           AND discovery_state = 'full' AND raw_locator IS NOT ?3",
        params![source, session_id, current_locator],
    )?;
    if !demoted.is_empty() {
        conn.execute(
            "UPDATE session_observations SET discovery_state = 'shallow', updated_ms = ?4 \
             WHERE source = ?1 AND session_id = ?2 AND location = 'local' \
               AND discovery_state = 'full' AND raw_locator IS NOT ?3",
            params![source, session_id, current_locator, crate::now_ms()],
        )?;
        for key in demoted {
            observations::bump_revision(conn, &key)?;
        }
    }
    recompute_catalog_from_surviving(conn, source, session_id, false, true)?;
    Ok(true)
}

/// Recompute `sessions.discovery_state` from surviving remote (and optionally
/// canonical event or local observation) state after local retirement or
/// relocation.
pub fn recompute_catalog_from_surviving(
    conn: &Connection,
    source: &str,
    session_id: &str,
    include_events: bool,
    check_local: bool,
) -> Result<()> {
    let has_events = if include_events {
        conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM session_events WHERE source = ?1 AND session_id = ?2)",
        )?
        .query_row(params![source, session_id], |row| row.get::<_, bool>(0))?
    } else {
        false
    };
    let has_remote_presence: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM session_presences \
             WHERE source = ?1 AND session_id = ?2 AND location = 'remote' AND discovery_state = 'full')",
        )?
        .query_row(params![source, session_id], |row| row.get(0))?;
    let has_remote_observation: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM session_observations \
             WHERE source = ?1 AND session_id = ?2 AND location = 'remote' AND discovery_state = 'full')",
        )?
        .query_row(params![source, session_id], |row| row.get(0))?;
    let (has_local_presence, has_local_observation) = if check_local {
        (
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM session_presences \
                 WHERE source = ?1 AND session_id = ?2 AND location = 'local' AND discovery_state = 'full')",
            )?
            .query_row(params![source, session_id], |row| row.get(0))?,
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM session_observations \
                 WHERE source = ?1 AND session_id = ?2 AND location = 'local' AND discovery_state = 'full')",
            )?
            .query_row(params![source, session_id], |row| row.get(0))?,
        )
    } else {
        (false, false)
    };
    let state = project_catalog(
        has_events,
        has_remote_presence,
        has_remote_observation,
        has_local_presence,
        has_local_observation,
    );
    conn.prepare_cached(
        "UPDATE sessions SET discovery_state = ?3 \
         WHERE source = ?1 AND session_id = ?2 AND discovery_state IS NOT ?3",
    )?
    .execute(params![source, session_id, state.as_str()])?;
    Ok(())
}

fn observation_keys_matching<P: rusqlite::Params>(
    conn: &Connection,
    source: &str,
    session_id: &str,
    sql: &str,
    params_in: P,
) -> Result<Vec<observations::ObservationKey>> {
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt
        .query_map(params_in, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut keys = Vec::with_capacity(rows.len());
    for (loc, connector_id, connector_instance) in rows {
        let location = if loc == "remote" {
            SessionLocation::Remote
        } else {
            SessionLocation::Local
        };
        keys.push(observations::ObservationKey {
            source: source.to_string(),
            session_id: session_id.to_string(),
            location,
            connector_id,
            connector_instance,
        });
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observations::{self, ObservationKey, SessionObservation};
    use crate::store::open_db;
    use crate::{SessionStore, StoreOptions};

    #[test]
    fn demote_relocated_local_bumps_observation_versions_and_preserves_remote() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_db(&dir.path().join("relocate.db")).unwrap();
        conn.execute(
            "INSERT INTO sessions(source, session_id, discovery_state) VALUES('junie', 's1', 'full')",
            [],
        )
        .unwrap();
        let local_key = ObservationKey {
            source: "junie".into(),
            session_id: "s1".into(),
            location: SessionLocation::Local,
            connector_id: "junie".into(),
            connector_instance: "default".into(),
        };
        let remote_key = ObservationKey {
            source: "junie".into(),
            session_id: "s1".into(),
            location: SessionLocation::Remote,
            connector_id: "remote-sync".into(),
            connector_instance: "acct".into(),
        };
        observations::upsert(
            &conn,
            &SessionObservation {
                key: local_key.clone(),
                raw_locator: Some("/old/path.jsonl".into()),
                source_stamp: Some("stamp-1".into()),
                discovery_state: "full".into(),
                access_state: "available".into(),
                updated_ms: 100,
                first_prompt: None,
                last_assistant_text: None,
            },
        )
        .unwrap();
        let local_rev_before = observations::revision(&conn, &local_key).unwrap();
        assert!(demote_relocated_local(&conn, "junie", "s1", "/new/path.jsonl").unwrap());
        let local_rev_after = observations::revision(&conn, &local_key).unwrap();
        assert_ne!(
            local_rev_before, local_rev_after,
            "demoting a relocated local observation must advance observation_versions"
        );
        let state: String = conn
            .query_row(
                "SELECT discovery_state FROM sessions WHERE source='junie' AND session_id='s1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(state, "shallow");

        // Now attach a full remote observation and verify another local relocation keeps sessions='full'.
        observations::upsert(
            &conn,
            &SessionObservation {
                key: local_key.clone(),
                raw_locator: Some("/new/path.jsonl".into()),
                source_stamp: Some("stamp-2".into()),
                discovery_state: "full".into(),
                access_state: "available".into(),
                updated_ms: 200,
                first_prompt: None,
                last_assistant_text: None,
            },
        )
        .unwrap();
        observations::upsert(
            &conn,
            &SessionObservation {
                key: remote_key,
                raw_locator: Some("remote://s1".into()),
                source_stamp: Some("remote-1".into()),
                discovery_state: "full".into(),
                access_state: "available".into(),
                updated_ms: 200,
                first_prompt: None,
                last_assistant_text: None,
            },
        )
        .unwrap();
        promote_local_session(&conn, "junie", "s1").unwrap();
        assert!(demote_relocated_local(&conn, "junie", "s1", "/third/path.jsonl").unwrap());
        let state_with_remote: String = conn
            .query_row(
                "SELECT discovery_state FROM sessions WHERE source='junie' AND session_id='s1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(state_with_remote, "full");
    }

    #[test]
    fn set_access_is_atomic_and_rejects_invalid_state() {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_db(&dir.path().join("access.db")).unwrap();
        conn.execute(
            "INSERT INTO sessions(source, session_id, discovery_state) VALUES('claude', 's1', 'shallow')",
            [],
        )
        .unwrap();
        let key = ObservationKey {
            source: "claude".into(),
            session_id: "s1".into(),
            location: SessionLocation::Remote,
            connector_id: "remote".into(),
            connector_instance: "inst".into(),
        };
        observations::upsert(
            &conn,
            &SessionObservation {
                key: key.clone(),
                raw_locator: Some("loc-1".into()),
                source_stamp: Some("stamp-1".into()),
                discovery_state: "full".into(),
                access_state: "available".into(),
                updated_ms: 10,
                first_prompt: Some("hello".into()),
                last_assistant_text: Some("world".into()),
            },
        )
        .unwrap();
        assert!(observations::set_access(&conn, &key, "bogus").is_err());
        let rev_before = observations::revision(&conn, &key).unwrap();
        // No-op write to same access state does not bump revision.
        observations::set_access(&conn, &key, "available").unwrap();
        assert_eq!(observations::revision(&conn, &key).unwrap(), rev_before);
        // Transition to withdrawn bumps revision and preserves locator/stamp/previews.
        observations::set_access(&conn, &key, "withdrawn").unwrap();
        assert_ne!(observations::revision(&conn, &key).unwrap(), rev_before);
        let obs = observations::get(&conn, &key).unwrap().unwrap();
        assert_eq!(obs.access_state, "withdrawn");
        assert_eq!(obs.raw_locator.as_deref(), Some("loc-1"));
        assert_eq!(obs.source_stamp.as_deref(), Some("stamp-1"));
        assert_eq!(obs.first_prompt.as_deref(), Some("hello"));
        assert_eq!(obs.last_assistant_text.as_deref(), Some("world"));
    }

    #[test]
    fn registered_agent_names_are_removed_when_session_is_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("agent-names.db");
        let store = SessionStore::open(StoreOptions::default().db_path(&db_path)).unwrap();
        let conn = open_db(&db_path).unwrap();
        conn.execute(
            "INSERT INTO sessions(source, session_id, discovery_state) VALUES('codex', 's-del', 'full')",
            [],
        )
        .unwrap();
        assert!(store
            .set_registered_agent_name(crate::Source::Codex, "s-del", Some("worker-a"))
            .unwrap());
        let count_before: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM registered_agent_names WHERE source='codex' AND session_id='s-del'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count_before, 1);
        conn.execute(
            "DELETE FROM sessions WHERE source='codex' AND session_id='s-del'",
            [],
        )
        .unwrap();
        let count_after: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM registered_agent_names WHERE source='codex' AND session_id='s-del'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count_after, 0);
    }

    #[test]
    fn pure_transition_and_projection_tables_satisfy_semilattice_invariants() {
        for s in PersistedDiscoveryState::ALL {
            assert_eq!(PersistedDiscoveryState::parse_strict(s.as_str()), Some(s));
            assert_eq!(
                PersistedDiscoveryState::from_catalog_column(Some(s.as_str())),
                s
            );
            assert_eq!(merge_sticky(s, s), s);
            for t in PersistedDiscoveryState::ALL {
                assert_eq!(merge_sticky(s, t), merge_sticky(t, s));
            }
            for action in DiscoveryAction::ALL {
                let next = transition_observation(s, action);
                match action {
                    DiscoveryAction::Upsert(inc) => assert_eq!(next, merge_sticky(s, inc)),
                    DiscoveryAction::PromoteFull => assert_eq!(next, PersistedDiscoveryState::Full),
                    DiscoveryAction::DemoteShallow => {
                        assert_eq!(next, PersistedDiscoveryState::Shallow)
                    }
                }
            }
        }
        assert_eq!(
            PersistedDiscoveryState::from_catalog_column(None),
            PersistedDiscoveryState::Full
        );
        for a in AccessState::ALL {
            assert_eq!(AccessState::parse_strict(a.as_str()), Some(a));
        }
        for any_obs in [false, true] {
            for existing in [false, true] {
                for pref in PersistedDiscoveryState::ALL {
                    let projected = project_presence(any_obs, existing, pref);
                    if any_obs || existing || pref == PersistedDiscoveryState::Full {
                        assert_eq!(projected, PersistedDiscoveryState::Full);
                    } else {
                        assert_eq!(projected, PersistedDiscoveryState::Shallow);
                    }
                }
            }
        }
    }
}
