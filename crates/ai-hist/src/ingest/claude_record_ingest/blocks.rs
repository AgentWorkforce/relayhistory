//! Content-block ingestion helpers for a Claude transcript record.

use super::*;

pub(super) struct ClaudeContentInput<'a> {
    pub(super) meta: &'a ClaudeRecordMeta<'a>,
    pub(super) obj: &'a Map<String, Value>,
    pub(super) content: &'a Value,
    pub(super) message_role: &'a str,
    pub(super) user_record: bool,
    pub(super) record_control: Option<control::ControlKind>,
    pub(super) stands_alone: bool,
}

pub(super) fn ingest_content(
    conn: &Connection,
    input: &ClaudeContentInput<'_>,
    indexer: &mut ToolResultIndexer,
    record_rows: &mut usize,
) -> Result<Option<String>> {
    let meta = input.meta;
    let text_rows = ClaudeTextRows {
        session_id: meta.session_id,
        project: meta.project,
        cwd: meta.cwd,
        git_branch: meta.git_branch,
        message_uuid: meta.message_uuid,
        parent_id: meta.parent_id,
        ts_ms: meta.ts_ms,
        role: if input.message_role == "assistant" {
            "assistant"
        } else {
            "user"
        },
        model: meta.model,
        token_json: meta.token_json,
        identity: meta.identity,
        raw_facts: meta.raw_facts,
        control: input.record_control,
        split_reminders: input.user_record && input.record_control.is_none(),
    };
    let mut first_text_event_uid: Option<String> = None;
    if let Some(s) = input.content.as_str() {
        text_rows.insert(
            conn,
            s,
            &format!("{}:0", meta.message_uuid),
            record_rows,
            &mut first_text_event_uid,
        )?;
    }
    let record_tool_use_result = single_tool_result_attachment(input.obj, input.content);
    for (block_index, block) in input.content.as_array().into_iter().flatten().enumerate() {
        let block_type = block.get("type").and_then(Value::as_str).unwrap_or("");
        let event_uid = format!("{}:{block_index}", meta.message_uuid);
        insert_block_markers(conn, meta, block_type, block, &event_uid, record_rows)?;
        match block_type {
            "text" => {
                if let Some(text) = block.get("text").and_then(Value::as_str) {
                    text_rows.insert(
                        conn,
                        text,
                        &event_uid,
                        record_rows,
                        &mut first_text_event_uid,
                    )?;
                }
            }
            "thinking" => {
                ingest_thinking_block(
                    conn,
                    meta,
                    block,
                    input.stands_alone,
                    &event_uid,
                    record_rows,
                )?;
            }
            "tool_use" => {
                ingest_tool_use_block(conn, meta, block, &event_uid, record_rows)?;
            }
            "tool_result" => {
                ingest_tool_result_block(
                    conn,
                    meta,
                    block,
                    record_tool_use_result,
                    &event_uid,
                    indexer,
                    record_rows,
                )?;
            }
            _ => {}
        }
    }
    Ok(first_text_event_uid)
}

fn single_tool_result_attachment<'a>(
    obj: &'a Map<String, Value>,
    content: &Value,
) -> Option<&'a Value> {
    obj.get("toolUseResult").filter(|_| {
        content
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block.get("type").and_then(Value::as_str) == Some("tool_result"))
            .count()
            == 1
    })
}

fn insert_block_markers(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    block_type: &str,
    block: &Value,
    event_uid: &str,
    record_rows: &mut usize,
) -> Result<()> {
    let request_id = meta.identity.request_id.or(meta.raw_facts.request_id);
    for (suffix, draft) in claude_markers_for_block(
        block_type,
        block,
        request_id,
        meta.identity.provider_message_id,
    ) {
        let marker_uid = format!("{event_uid}:{suffix}");
        insert_session_marker(
            conn,
            "claude",
            meta.session_id,
            &NewSessionMarker {
                marker_uid: &marker_uid,
                ts_ms: (meta.ts_ms != 0).then_some(meta.ts_ms),
                message_id: Some(meta.message_uuid),
                parent_id: draft.parent_id.as_deref().or(meta.parent_id),
                turn_id: draft.turn_id.as_deref(),
                kind: draft.kind,
                subkind: draft.subkind.as_deref(),
                text: None,
                payload_json: draft.payload_json.as_deref(),
            },
        )?;
        *record_rows += 1;
    }
    Ok(())
}

fn ingest_thinking_block(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    block: &Value,
    stands_alone: bool,
    event_uid: &str,
    record_rows: &mut usize,
) -> Result<()> {
    let Some(text) = claude_thinking_event_text(block, stands_alone) else {
        return Ok(());
    };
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
            role: "assistant",
            kind: "thinking",
            text: Some(text),
            model: meta.model,
            token_json: meta.token_json,
            identity: meta.identity,
            event_uid,
            raw_facts: meta.raw_facts,
            ..EventRow::default()
        },
    )?;
    *record_rows += 1;
    Ok(())
}

fn ingest_tool_use_block(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    block: &Value,
    event_uid: &str,
    record_rows: &mut usize,
) -> Result<()> {
    let tool_use_id = block.get("id").and_then(Value::as_str).unwrap_or("");
    let name = block.get("name").and_then(Value::as_str).unwrap_or("");
    let args = block.get("input").unwrap_or(&Value::Null);
    let target = pick_tool_target(name, args);
    let event_text = format_tool_event_text(name, target.as_deref(), args);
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
            role: "assistant",
            kind: "tool_use",
            text: Some(&event_text),
            model: meta.model,
            token_json: meta.token_json,
            identity: meta.identity,
            event_uid,
            raw_facts: meta.raw_facts,
            ..EventRow::default()
        },
    )?;
    *record_rows += 1;
    if !tool_use_id.is_empty() && !name.is_empty() {
        let args_json = serde_json::to_string(args).unwrap_or_else(|_| "null".to_string());
        let call = ToolCallRef {
            source: "claude",
            session_id: meta.session_id,
            message_id: meta.message_uuid,
            tool_use_id,
            ts_ms: meta.ts_ms,
            git_branch: meta.git_branch,
            cwd: meta.cwd,
        };
        insert_tool_call(conn, &call, name, target.as_deref(), &args_json, None)?;
        if is_file_edit_tool(name) {
            if let Some(file_path) = target.as_deref() {
                upsert_file_edit_from_call(conn, &call, file_path, name)?;
            }
        }
    }
    Ok(())
}

fn ingest_tool_result_block(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    block: &Value,
    record_tool_use_result: Option<&Value>,
    event_uid: &str,
    indexer: &mut ToolResultIndexer,
    record_rows: &mut usize,
) -> Result<()> {
    let tool_use_id = block
        .get("tool_use_id")
        .or_else(|| block.get("toolUseId"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let content = block.get("content").unwrap_or(&Value::Null);
    let (call_index, event_index) = indexer.next(tool_use_id);
    let mut facts =
        tool_result_facts::claude_tool_result_facts(block).with_ordering(call_index, event_index);
    facts.agent_id = find_tool_use_result(block)
        .or(record_tool_use_result)
        .and_then(|result| result.get("agentId"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string);
    let text = materialize_tool_result_text(content);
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
            text: text.as_deref(),
            model: meta.model,
            token_json: meta.token_json,
            identity: meta.identity,
            event_uid,
            tool_result_facts: Some(&facts),
            raw_facts: meta.raw_facts,
            raw_kind: Some("tool_result_block"),
            ..EventRow::default()
        },
    )?;
    *record_rows += 1;
    let is_error = block.get("is_error").and_then(Value::as_bool);
    if !tool_use_id.is_empty() {
        if let Some(err) = is_error {
            set_tool_call_error(conn, "claude", meta.session_id, tool_use_id, err)?;
        }
        if let Some(result) = find_tool_use_result(block) {
            update_file_edit_from_tool_result(
                conn,
                &ToolCallRef {
                    source: "claude",
                    session_id: meta.session_id,
                    message_id: meta.message_uuid,
                    tool_use_id,
                    ts_ms: meta.ts_ms,
                    git_branch: meta.git_branch,
                    cwd: meta.cwd,
                },
                result,
            )?;
        }
    }
    Ok(())
}
