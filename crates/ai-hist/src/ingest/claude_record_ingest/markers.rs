//! Marker, synthetic notice, system subagent notification, and slash-command triad helpers for Claude records.

use super::*;

pub(super) fn ingest_synthetic_notice(
    conn: &Connection,
    session_id: &str,
    message_uuid: &str,
    parent_id: Option<&str>,
    ts_ms: Option<i64>,
    obj: &Map<String, Value>,
    message: Option<&Map<String, Value>>,
) -> Result<()> {
    heal_claude_record_rows(
        conn,
        session_id,
        message_uuid,
        HealedRows::ExceptNoticeMarker,
    )?;
    let text = message
        .and_then(|m| m.get("content"))
        .map(claude_user_text)
        .filter(|text| !text.is_empty());
    let payload = marker_payload(vec![
        ("error", marker_string(obj.get("error"))),
        (
            "is_api_error_message",
            obj.get("isApiErrorMessage")
                .and_then(Value::as_bool)
                .map(Value::from)
                .unwrap_or(Value::Null),
        ),
    ]);
    let marker_uid = format!("{message_uuid}:marker");
    insert_session_marker(
        conn,
        "claude",
        session_id,
        &NewSessionMarker {
            marker_uid: &marker_uid,
            ts_ms,
            message_id: Some(message_uuid),
            parent_id,
            turn_id: None,
            kind: "local_notice",
            subkind: Some("synthetic"),
            text: text.as_deref(),
            payload_json: payload.as_deref(),
        },
    )?;
    Ok(())
}

pub(super) fn insert_record_level_marker(
    conn: &Connection,
    session_id: &str,
    message_uuid: &str,
    parent_id: Option<&str>,
    ts_ms: Option<i64>,
    obj: &Map<String, Value>,
    last_cache_read: Option<i64>,
) -> Result<usize> {
    let Some(draft) = claude_marker_for_record(obj, last_cache_read) else {
        return Ok(0);
    };
    let marker_uid = format!("{message_uuid}:marker");
    insert_session_marker(
        conn,
        "claude",
        session_id,
        &NewSessionMarker {
            marker_uid: &marker_uid,
            ts_ms,
            message_id: Some(message_uuid),
            parent_id: draft.parent_id.as_deref().or(parent_id),
            turn_id: draft.turn_id.as_deref(),
            kind: draft.kind,
            subkind: draft.subkind.as_deref(),
            text: None,
            payload_json: draft.payload_json.as_deref(),
        },
    )?;
    Ok(1)
}

pub(super) fn ingest_system_record(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    obj: &Map<String, Value>,
    indexer: &mut ToolResultIndexer,
) -> Result<()> {
    let Some(tool_facts) = tool_result_facts::claude_subagent_notification_facts(obj) else {
        return Ok(());
    };
    let tool_use_id = tool_facts.tool_use_id.clone().unwrap_or_default();
    let (call_index, event_index) = indexer.next(&tool_use_id);
    let tool_facts = tool_facts.with_ordering(call_index, event_index);
    let notification_text = obj
        .get("content")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty());
    insert_session_event(
        conn,
        &EventRow {
            source: "claude",
            session_id: meta.session_id,
            project: meta.project,
            cwd: meta.cwd,
            git_branch: meta.git_branch,
            message_id: meta.message_uuid,
            parent_id: meta.parent_id,
            ts_ms: meta.ts_ms,
            role: "tool_result",
            kind: "tool_result",
            text: notification_text,
            provider: None,
            stop_reason: None,
            identity: meta.identity,
            event_uid: &format!("{}:subagent_notification", meta.message_uuid),
            tool_result_facts: Some(&tool_facts),
            raw_facts: meta.raw_facts,
            raw_kind: Some("system_subagent_notification"),
            ..EventRow::default()
        },
    )?;
    Ok(())
}

pub(super) fn observe_slash_command_triad(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    obj: &Map<String, Value>,
    record_control: Option<control::ControlKind>,
    first_text_event_uid: Option<&str>,
    raw_user_text: Option<&str>,
    triads: &mut control::SlashCommandTriads,
) -> Result<()> {
    let (Some(kind), Some(event_uid)) = (record_control, first_text_event_uid) else {
        return Ok(());
    };
    if !matches!(
        kind,
        control::ControlKind::SlashCommandCaveat
            | control::ControlKind::SlashCommandInvocation
            | control::ControlKind::SlashCommandOutput
    ) {
        return Ok(());
    }
    let row = control::ControlRow {
        session_id: meta.session_id,
        uuid: meta.message_uuid,
        parent_uuid: meta.parent_id,
        event_uid,
        ts_ms: meta.ts_ms,
        kind,
        text: raw_user_text.unwrap_or(""),
        origin_kind: control::origin_kind(obj),
        command_mode: control::command_mode(obj),
        attachment_type: control::attachment_type(obj),
    };
    if let Some(marker) = triads.observe(&row) {
        let payload_json = marker_payload(marker.payload);
        insert_session_marker(
            conn,
            "claude",
            meta.session_id,
            &NewSessionMarker {
                marker_uid: &marker.marker_uid,
                ts_ms: (marker.ts_ms != 0).then_some(marker.ts_ms),
                message_id: Some(&marker.message_id),
                parent_id: marker.parent_id.as_deref(),
                turn_id: None,
                kind: control::SLASH_COMMAND_MARKER_KIND,
                subkind: None,
                text: None,
                payload_json: payload_json.as_deref(),
            },
        )?;
    }
    Ok(())
}
