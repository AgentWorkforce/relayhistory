//! Lossless in-place migration from pre-v5 `root:<sha256>:<native>` Antigravity
//! session IDs to native conversation IDs.
//!
//! Moving rows in place (rather than deleting and re-reading) preserves:
//! - retained full messages/markers when only a truncated compact transcript
//!   remains on disk,
//! - `discovery_state = 'full'` during shallow discovery passes,
//! - user metadata (`session_tags`, `session_commit_links`,
//!   `registered_agent_names`), and
//! - delegated subagent relationships, including edges whose sidecar is
//!   temporarily unreadable.
//!
//! Updating `session_id` on fed tables fires the change-feed update triggers,
//! emitting tombstones for `legacy_sid` and fresh revisions for `sid`.
use super::*;

pub(super) fn migrate_legacy_root_session(
    conn: &Connection,
    legacy_sid: &str,
    sid: &str,
) -> Result<()> {
    if legacy_sid == sid {
        return Ok(());
    }
    let legacy_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE source=?1 AND session_id=?2)",
        [ID, legacy_sid],
        |r| r.get(0),
    )?;
    if !legacy_exists {
        migrate_relationships(conn, legacy_sid, sid)?;
        return Ok(());
    }
    let sid_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE source=?1 AND session_id=?2)",
        [ID, sid],
        |r| r.get(0),
    )?;
    let has_remote = has_remote_backing(conn, legacy_sid)?;
    if !sid_exists && !has_remote {
        migrate_pure_local_session(conn, legacy_sid, sid)
    } else {
        migrate_shared_or_existing_session(conn, legacy_sid, sid, sid_exists, has_remote)
    }
}

fn has_remote_backing(conn: &Connection, sid: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_observations WHERE source=?1 AND session_id=?2 AND location='remote') \
         OR EXISTS(SELECT 1 FROM session_presences WHERE source=?1 AND session_id=?2 AND location='remote') \
         OR EXISTS(SELECT 1 FROM session_events WHERE source=?1 AND session_id=?2 AND location IN ('remote','both')) \
         OR EXISTS(SELECT 1 FROM session_markers WHERE source=?1 AND session_id=?2 AND location IN ('remote','both')) \
         OR EXISTS(SELECT 1 FROM tool_calls WHERE source=?1 AND session_id=?2 AND location IN ('remote','both')) \
         OR EXISTS(SELECT 1 FROM file_edits WHERE source=?1 AND session_id=?2 AND location IN ('remote','both'))",
        [ID, sid],
        |r| r.get(0),
    )?)
}

fn migrate_pure_local_session(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    // Updating `sessions.session_id` avoids firing `AFTER DELETE ON sessions`
    // triggers while letting the change-feed update trigger tombstone the old
    // identity and stamp the native one.
    conn.execute(
        "UPDATE sessions SET session_id=?3 WHERE source=?1 AND session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    migrate_local_evidence(conn, legacy_sid, sid)?;
    migrate_history(conn, legacy_sid, sid)?;
    migrate_local_observations_and_state(conn, legacy_sid, sid)?;
    migrate_user_metadata(conn, legacy_sid, sid, false)?;
    migrate_relationships(conn, legacy_sid, sid)?;
    Ok(())
}

fn migrate_shared_or_existing_session(
    conn: &Connection,
    legacy_sid: &str,
    sid: &str,
    sid_exists: bool,
    has_remote: bool,
) -> Result<()> {
    if !sid_exists {
        copy_catalog_row(conn, legacy_sid, sid)?;
    } else {
        merge_catalog_metadata(conn, legacy_sid, sid)?;
    }
    migrate_local_evidence(conn, legacy_sid, sid)?;
    if has_remote {
        copy_dual_location_evidence(conn, legacy_sid, sid)?;
    } else {
        migrate_history(conn, legacy_sid, sid)?;
    }
    migrate_user_metadata(conn, legacy_sid, sid, has_remote)?;
    migrate_relationships(conn, legacy_sid, sid)?;
    crate::providers::file_history::retire_local_session(conn, ID, legacy_sid)?;
    Ok(())
}

fn copy_catalog_row(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO sessions \
         (session_id, source, cwd, git_branch, first_activity_ms, last_activity_ms, \
          last_assistant_text, raw_path, parser_version, first_prompt, models_json, \
          originator, agent_version, repo_url, initial_commit, workspace_roots_json, \
          source_stamp, discovery_state, project_key, project_key_method, title, \
          session_kind, agent_name) \
         SELECT ?3, source, cwd, git_branch, first_activity_ms, last_activity_ms, \
                last_assistant_text, raw_path, parser_version, first_prompt, models_json, \
                originator, agent_version, repo_url, initial_commit, workspace_roots_json, \
                source_stamp, discovery_state, project_key, project_key_method, title, \
                session_kind, agent_name \
         FROM sessions WHERE source=?1 AND session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    Ok(())
}

fn merge_catalog_metadata(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    conn.execute(
        "UPDATE sessions SET \
         first_prompt = COALESCE(first_prompt, (SELECT first_prompt FROM sessions WHERE source=?1 AND session_id=?2)), \
         last_assistant_text = COALESCE(last_assistant_text, (SELECT last_assistant_text FROM sessions WHERE source=?1 AND session_id=?2)), \
         title = COALESCE(title, (SELECT title FROM sessions WHERE source=?1 AND session_id=?2)), \
         agent_name = COALESCE(agent_name, (SELECT agent_name FROM sessions WHERE source=?1 AND session_id=?2)), \
         discovery_state = CASE WHEN discovery_state='full' \
             OR (SELECT discovery_state FROM sessions WHERE source=?1 AND session_id=?2)='full' \
             THEN 'full' ELSE discovery_state END \
         WHERE source=?1 AND session_id=?3",
        [ID, legacy_sid, sid],
    )?;
    Ok(())
}

fn migrate_local_evidence(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    for (table, key) in [
        ("session_events", "event_uid"),
        ("session_markers", "marker_uid"),
        ("tool_calls", "tool_use_id"),
        ("file_edits", "tool_use_id"),
    ] {
        conn.execute(
            &format!(
                "UPDATE {table} SET session_id=?3 \
                 WHERE source=?1 AND session_id=?2 AND location='local' \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM {table} dst \
                     WHERE dst.source=?1 AND dst.session_id=?3 AND dst.{key}={table}.{key} \
                   )"
            ),
            [ID, legacy_sid, sid],
        )?;
    }
    Ok(())
}

fn copy_dual_location_evidence(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO session_events \
         (source, session_id, project, project_key, project_key_method, cwd, git_branch, \
          message_id, parent_id, ts_ms, role, kind, text, model, token_json, provider, \
          event_uid, tool_use_id, payload_bytes, payload_truncated, payload_hash, \
          call_index, event_index, result_status, event_source, error_signal, \
          subagent_session_id, agent_id, request_id, provider_message_id, stop_reason, \
          agent_version, is_sidechain, is_meta, turn_id, request_span, raw_facts_version, \
          raw_kind, control_kind, record_token_json, origin_kind, location) \
         SELECT source, ?3, project, project_key, project_key_method, cwd, git_branch, \
                message_id, parent_id, ts_ms, role, kind, text, model, token_json, provider, \
                event_uid, tool_use_id, payload_bytes, payload_truncated, payload_hash, \
                call_index, event_index, result_status, event_source, error_signal, \
                subagent_session_id, agent_id, request_id, provider_message_id, stop_reason, \
                agent_version, is_sidechain, is_meta, turn_id, request_span, raw_facts_version, \
                raw_kind, control_kind, record_token_json, origin_kind, 'local' \
         FROM session_events WHERE source=?1 AND session_id=?2 AND location='both'",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO session_markers \
         (source, session_id, marker_uid, ts_ms, message_id, parent_id, turn_id, kind, \
          subkind, text, payload_json, location) \
         SELECT source, ?3, marker_uid, ts_ms, message_id, parent_id, turn_id, kind, \
                subkind, text, payload_json, 'local' \
         FROM session_markers WHERE source=?1 AND session_id=?2 AND location='both'",
        [ID, legacy_sid, sid],
    )?;
    Ok(())
}

fn migrate_history(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    conn.execute(
        "UPDATE history SET session_id=?3 \
         WHERE source=?1 AND session_id=?2 \
           AND (event_uid IS NULL OR NOT EXISTS ( \
             SELECT 1 FROM history h2 \
             WHERE h2.source=?1 AND h2.session_id=?3 AND h2.event_uid=history.event_uid \
           ))",
        [ID, legacy_sid, sid],
    )?;
    Ok(())
}

fn migrate_local_observations_and_state(
    conn: &Connection,
    legacy_sid: &str,
    sid: &str,
) -> Result<()> {
    for table in ["session_presences", "session_hydration_checkpoints"] {
        conn.execute(
            &format!(
                "DELETE FROM {table} WHERE source=?1 AND session_id=?2 AND location='local' \
                 AND EXISTS (SELECT 1 FROM {table} dst WHERE dst.source=?1 AND dst.session_id=?3 AND dst.location='local')"
            ),
            [ID, legacy_sid, sid],
        )?;
        conn.execute(
            &format!(
                "UPDATE {table} SET session_id=?3 WHERE source=?1 AND session_id=?2 AND location='local'"
            ),
            [ID, legacy_sid, sid],
        )?;
    }
    for table in [
        "session_observations",
        "observation_versions",
        "observation_hydration_checkpoints",
    ] {
        conn.execute(
            &format!(
                "DELETE FROM {table} WHERE source=?1 AND session_id=?2 AND location='local' \
                 AND EXISTS (SELECT 1 FROM {table} dst \
                   WHERE dst.source=?1 AND dst.session_id=?3 AND dst.location='local' \
                     AND dst.connector_id={table}.connector_id \
                     AND dst.connector_instance={table}.connector_instance)"
            ),
            [ID, legacy_sid, sid],
        )?;
        conn.execute(
            &format!(
                "UPDATE {table} SET session_id=?3 WHERE source=?1 AND session_id=?2 AND location='local'"
            ),
            [ID, legacy_sid, sid],
        )?;
    }
    conn.execute(
        "DELETE FROM observation_evidence WHERE source=?1 AND session_id=?2 AND location='local' \
         AND EXISTS (SELECT 1 FROM observation_evidence dst \
           WHERE dst.source=?1 AND dst.session_id=?3 AND dst.location='local' \
             AND dst.connector_id=observation_evidence.connector_id \
             AND dst.connector_instance=observation_evidence.connector_instance \
             AND dst.evidence_uid=observation_evidence.evidence_uid)",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE observation_evidence SET session_id=?3 WHERE source=?1 AND session_id=?2 AND location='local'",
        [ID, legacy_sid, sid],
    )?;
    migrate_auxiliary_tables(conn, legacy_sid, sid)
}

fn migrate_auxiliary_tables(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    for table in ["local_retirement_support", "canonical_evidence_protection"] {
        conn.execute(
            &format!(
                "DELETE FROM {table} WHERE source=?1 AND session_id=?2 \
                 AND EXISTS (SELECT 1 FROM {table} dst \
                   WHERE dst.source=?1 AND dst.session_id=?3 AND dst.record_identity={table}.record_identity)"
            ),
            [ID, legacy_sid, sid],
        )?;
        conn.execute(
            &format!("UPDATE {table} SET session_id=?3 WHERE source=?1 AND session_id=?2"),
            [ID, legacy_sid, sid],
        )?;
    }
    conn.execute(
        "DELETE FROM session_identity_correlations WHERE source=?1 AND local_session_id=?2 \
         AND EXISTS (SELECT 1 FROM session_identity_correlations dst \
           WHERE dst.source=?1 AND dst.local_session_id=?3 \
             AND dst.relationship=session_identity_correlations.relationship)",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_identity_correlations SET local_session_id=?3 WHERE source=?1 AND local_session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_continuity_evidence SET session_id=?3 WHERE source=?1 AND session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_continuity_evidence SET origin_session_id=?3 WHERE source=?1 AND origin_session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    if table_exists(conn, "retention_pending")? {
        conn.execute(
            "DELETE FROM retention_pending WHERE source=?1 AND session_id=?2 \
             AND EXISTS (SELECT 1 FROM retention_pending dst WHERE dst.source=?1 AND dst.session_id=?3)",
            [ID, legacy_sid, sid],
        )?;
        conn.execute(
            "UPDATE retention_pending SET session_id=?3 WHERE source=?1 AND session_id=?2",
            [ID, legacy_sid, sid],
        )?;
    }
    Ok(())
}

fn migrate_user_metadata(
    conn: &Connection,
    legacy_sid: &str,
    sid: &str,
    keep_legacy: bool,
) -> Result<()> {
    if keep_legacy {
        conn.execute(
            "INSERT OR IGNORE INTO session_tags (source, session_id, tag_id, created_ms) \
             SELECT source, ?3, tag_id, created_ms FROM session_tags \
             WHERE source=?1 AND session_id=?2",
            [ID, legacy_sid, sid],
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO session_commit_links \
             (source, session_id, repo, branch, commit_sha, note_ref, match_method, \
              confidence, files_json, numstat_json, evidence_json, created_at_ms) \
             SELECT source, ?3, repo, branch, commit_sha, note_ref, match_method, \
                    confidence, files_json, numstat_json, evidence_json, created_at_ms \
             FROM session_commit_links WHERE source=?1 AND session_id=?2",
            [ID, legacy_sid, sid],
        )?;
        if table_exists(conn, "registered_agent_names")? {
            conn.execute(
                "INSERT OR IGNORE INTO registered_agent_names (source, session_id, name) \
                 SELECT source, ?3, name FROM registered_agent_names \
                 WHERE source=?1 AND session_id=?2",
                [ID, legacy_sid, sid],
            )?;
        }
        return Ok(());
    }
    conn.execute(
        "DELETE FROM session_tags WHERE source=?1 AND session_id=?2 \
         AND EXISTS (SELECT 1 FROM session_tags dst \
           WHERE dst.source=?1 AND dst.session_id=?3 AND dst.tag_id=session_tags.tag_id)",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_tags SET session_id=?3 WHERE source=?1 AND session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "DELETE FROM session_commit_links WHERE source=?1 AND session_id=?2 \
         AND EXISTS (SELECT 1 FROM session_commit_links dst \
           WHERE dst.source=?1 AND dst.session_id=?3 \
             AND dst.commit_sha=session_commit_links.commit_sha \
             AND dst.match_method=session_commit_links.match_method)",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_commit_links SET session_id=?3 WHERE source=?1 AND session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    if table_exists(conn, "registered_agent_names")? {
        conn.execute(
            "DELETE FROM registered_agent_names WHERE source=?1 AND session_id=?2 \
             AND EXISTS (SELECT 1 FROM registered_agent_names dst WHERE dst.source=?1 AND dst.session_id=?3)",
            [ID, legacy_sid, sid],
        )?;
        conn.execute(
            "UPDATE registered_agent_names SET session_id=?3 WHERE source=?1 AND session_id=?2",
            [ID, legacy_sid, sid],
        )?;
    }
    Ok(())
}

fn migrate_relationships(conn: &Connection, legacy_sid: &str, sid: &str) -> Result<()> {
    let any_edge: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_relationships WHERE source=?1 AND parent_session_id=?2) \
         OR EXISTS(SELECT 1 FROM session_relationships WHERE source=?1 AND child_session_id=?2) \
         OR EXISTS(SELECT 1 FROM session_relationships WHERE source=?1 AND origin_session_id=?2)",
        [ID, legacy_sid],
        |r| r.get(0),
    )?;
    if !any_edge {
        return Ok(());
    }
    conn.execute(
        "DELETE FROM session_relationships WHERE source=?1 AND parent_session_id=?2 \
         AND EXISTS (SELECT 1 FROM session_relationships dst \
           WHERE dst.source=?1 AND dst.parent_session_id=?3 \
             AND dst.relationship_uid=session_relationships.relationship_uid)",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_relationships SET parent_session_id=?3 \
         WHERE source=?1 AND parent_session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "DELETE FROM session_relationships WHERE source=?1 AND child_session_id=?2 \
         AND EXISTS (SELECT 1 FROM session_relationships dst \
           WHERE dst.source=?1 AND dst.parent_session_id=session_relationships.parent_session_id \
             AND dst.relationship_uid=CASE \
               WHEN session_relationships.relationship_uid='child:'||?2 THEN 'child:'||?3 \
               ELSE session_relationships.relationship_uid END \
             AND dst.rowid<>session_relationships.rowid)",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_relationships \
         SET child_session_id=?3, \
             relationship_uid=CASE WHEN relationship_uid='child:'||?2 THEN 'child:'||?3 ELSE relationship_uid END \
         WHERE source=?1 AND child_session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "UPDATE session_relationships SET origin_session_id=?3 \
         WHERE source=?1 AND origin_session_id=?2",
        [ID, legacy_sid, sid],
    )?;
    conn.execute(
        "DELETE FROM session_relationships WHERE source=?1 AND parent_session_id=?2 AND child_session_id=?2",
        [ID, sid],
    )?;
    Ok(())
}

fn table_exists(conn: &Connection, table: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?)
}
