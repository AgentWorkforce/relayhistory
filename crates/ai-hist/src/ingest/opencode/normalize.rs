//! Normalization of a loaded OpenCode session into ledger rows.

use super::*;

struct MessageEnvelope<'a> {
    message: &'a OpencodeMessage,
    project: Option<String>,
    model: Option<String>,
    token_json: Option<String>,
    stop_reason: Option<String>,
}

struct NormalizeCtx<'a> {
    conn: &'a Connection,
    session_id: &'a str,
    counts: OpencodeIngestCounts,
    keys: OpencodeSnapshotKeys,
    last_assistant_text: Option<String>,
    tool_results: super::super::tool_result_facts::ToolResultIndexer,
}

pub(super) fn normalize_session(
    conn: &Connection,
    loaded: &OpencodeSession,
    raw_path: &str,
) -> Result<OpencodeIngestCounts> {
    super::super::check_capture_cancelled()?;
    let session_id = loaded.session.id.as_str();
    let project = loaded
        .messages
        .iter()
        .find_map(|message| message.path_cwd.clone())
        .or_else(|| loaded.session.directory.clone());
    let (first_ts, last_ts) = session_time_bounds(loaded);

    let mut ctx = NormalizeCtx {
        conn,
        session_id,
        counts: OpencodeIngestCounts::default(),
        keys: OpencodeSnapshotKeys::default(),
        last_assistant_text: None,
        // A session is always normalized whole, in the provider's message order,
        // so the tool-result indexes are the same on every pass.
        tool_results: super::super::tool_result_facts::ToolResultIndexer::default(),
    };

    for message in &loaded.messages {
        super::super::check_capture_cancelled()?;
        let parts = loaded.parts(&message.id);
        let message_project = message.path_cwd.clone().or_else(|| project.clone());
        if message.role == "user" {
            ctx.normalize_user_message(message, parts, message_project.as_deref())?;
            continue;
        }
        if message.role != "assistant" {
            continue;
        }
        let env = MessageEnvelope {
            message,
            project: message_project,
            model: build_model(message.provider_id.as_deref(), message.model_id.as_deref()),
            token_json: message
                .tokens
                .as_ref()
                .and_then(|tokens| serde_json::to_string(tokens).ok()),
            stop_reason: last_step_finish_reason(parts)
                .or_else(|| message.finish.clone().filter(|finish| !finish.is_empty())),
        };
        ctx.normalize_assistant_message(&env, parts)?;
    }

    titles::upsert_titled(
        conn,
        &SessionCatalogRow {
            session_id,
            source: "opencode",
            cwd: project.as_deref(),
            git_branch: None,
            first_ts,
            last_ts,
            last_assistant_text: ctx.last_assistant_text.as_deref(),
            raw_path: Some(raw_path),
        },
        ActivityWindow::Expand,
        loaded.session.title.as_deref(),
    )?;

    record_parent_relationship(conn, loaded, raw_path, first_ts, ctx.counts.events > 0)?;
    retire_absent_rows(
        conn,
        session_id,
        &ctx.keys,
        loaded.session.parent_id.as_deref(),
    )?;
    Ok(ctx.counts)
}

fn session_time_bounds(loaded: &OpencodeSession) -> (i64, i64) {
    let first_ts = [
        loaded.session.created_ms,
        loaded.messages.first().map(|message| message.time_created),
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or(0);
    // The later of the two, which is what discovery's shallow read already
    // computes for the same session. Taking the newest message whenever one
    // exists is right for the usual case -- OpenCode appends a turn without
    // rewriting the session JSON, so `updated` lags it -- but it is not
    // symmetric: a session whose JSON is *ahead* of its messages then has its
    // catalog recency moved backwards by a successful hydration, because
    // hydration writes through here and nothing else. Two paths deciding the
    // same field differently is the drift; neither value supersedes the
    // other, so the later one stands and either alone stands when the other
    // is absent.
    let last_ts = match (
        loaded.messages.last().map(|message| message.time_created),
        loaded.session.updated_ms,
    ) {
        (Some(newest), Some(updated)) => newest.max(updated),
        (Some(newest), None) => newest,
        (None, Some(updated)) => updated,
        (None, None) => first_ts,
    };
    (first_ts, last_ts)
}

fn record_parent_relationship(
    conn: &Connection,
    loaded: &OpencodeSession,
    raw_path: &str,
    first_ts: i64,
    child_has_events: bool,
) -> Result<()> {
    // `session.parentID` names the parent outright, so the child identity is
    // observed rather than inferred — the one provider where that is true.
    let Some(parent) = loaded.session.parent_id.as_deref() else {
        return Ok(());
    };
    let session_id = loaded.session.id.as_str();
    let child_model = loaded
        .messages
        .iter()
        .find(|message| message.role == "assistant")
        .and_then(|message| {
            build_model(message.provider_id.as_deref(), message.model_id.as_deref())
        });
    record_relationship_replacing_child_model(
        conn,
        &ObservedRelationship {
            source: "opencode",
            parent_session_id: parent,
            child_session_id: Some(session_id),
            relationship: "delegated",
            child_agent_type: None,
            child_agent_name: None,
            child_model: child_model.as_deref(),
            spawn_depth: None,
            evidence_kind: "opencode_parent_id",
            evidence_locator: Some(raw_path),
            evidence_ref: Some(session_id),
            child_has_events,
            spawned_at_ms: loaded.session.created_ms.or(Some(first_ts)),
            ..ObservedRelationship::default()
        },
    )?;
    Ok(())
}

impl NormalizeCtx<'_> {
    fn normalize_user_message(
        &mut self,
        message: &OpencodeMessage,
        parts: &[OpencodePart],
        message_project: Option<&str>,
    ) -> Result<()> {
        for part in parts {
            super::super::check_capture_cancelled()?;
            self.normalize_user_part(message, part, message_project)?;
        }
        Ok(())
    }

    fn normalize_user_part(
        &mut self,
        message: &OpencodeMessage,
        part: &OpencodePart,
        message_project: Option<&str>,
    ) -> Result<()> {
        if part.kind == "compaction" {
            // A compaction part sits on the user message OpenCode inserts at
            // the boundary; the marker is the boundary itself, not a turn.
            let marker_uid = format!("part:{}", part.id);
            self.counts.markers += insert_session_marker(
                self.conn,
                self.session_id,
                OPENCODE_MARKER_COMPACTION_BOUNDARY,
                Some(&message.id),
                message.time_created,
                part.raw.get("auto").and_then(Value::as_bool),
                &marker_uid,
            )?;
            self.keys.markers.insert(marker_uid);
            return Ok(());
        }
        if let Some(text) = synthetic_text(part) {
            // Context the harness added to the turn, which the model read: an
            // event, so the user message carries it, and a control row, like
            // every other harness-written user row, so it is never a prompt, a
            // `history` entry or a block of a human user turn.
            let event_uid = format!("text:{}", part.id);
            insert_session_event(
                self.conn,
                &EventRow {
                    source: "opencode",
                    session_id: self.session_id,
                    project: message_project,
                    cwd: message_project,
                    message_id: &message.id,
                    parent_id: message.parent_id.as_deref(),
                    ts_ms: message.time_created,
                    role: "user",
                    kind: "text",
                    text: Some(text),
                    event_uid: &event_uid,
                    raw_facts: RawMessageFacts {
                        control_kind: Some(ControlKind::Synthetic.as_str()),
                        ..RawMessageFacts::default()
                    },
                    ..EventRow::default()
                },
            )?;
            self.keys.events.insert(event_uid);
            self.counts.events += 1;
            return Ok(());
        }
        let Some(text) = part_text(part) else {
            return Ok(());
        };
        self.record_user_text_part(message, part, message_project, text)
    }

    fn record_user_text_part(
        &mut self,
        message: &OpencodeMessage,
        part: &OpencodePart,
        message_project: Option<&str>,
        text: &str,
    ) -> Result<()> {
        let event_uid = format!("text:{}", part.id);
        insert_session_event(
            self.conn,
            &EventRow {
                source: "opencode",
                session_id: self.session_id,
                project: message_project,
                cwd: message_project,
                message_id: &message.id,
                parent_id: message.parent_id.as_deref(),
                ts_ms: message.time_created,
                role: "user",
                kind: "text",
                text: Some(text),
                event_uid: &event_uid,
                ..EventRow::default()
            },
        )?;
        self.keys.events.insert(event_uid);
        self.counts.events += 1;
        // The prompt ledger predates session events and other tools read it;
        // keep writing it from the same parse.
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            let hash = prompt_hash(trimmed);
            self.keys
                .prompts
                .insert(format!("{}:{hash}", message.time_created));
            self.counts.prompts += insert_history(
                self.conn,
                &HistoryEntry {
                    event_uid: None,
                    id: 0,
                    source: "opencode".into(),
                    session_id: Some(self.session_id.to_string()),
                    project: message_project.map(str::to_string),
                    prompt: trimmed.to_string(),
                    prompt_hash: Some(hash),
                    timestamp_ms: message.time_created,
                },
            )?;
        }
        Ok(())
    }

    fn normalize_assistant_message(
        &mut self,
        env: &MessageEnvelope<'_>,
        parts: &[OpencodePart],
    ) -> Result<()> {
        // OpenCode persists a tool call several times as it progresses, once
        // per state, each as its own part sharing the `callID`. Only the last
        // of them is the finished call: it carries the output, the final
        // arguments and the failure status. Taking the first would store a
        // call that looks successful and has no result. `finish` has already
        // ordered the parts, so "last" here is the provider's own order.
        let final_part_for_call = last_part_index_per_call(parts);
        let events_before_message = self.counts.events;
        for (index, part) in parts.iter().enumerate() {
            super::super::check_capture_cancelled()?;
            self.normalize_assistant_part(env, index, part, &final_part_for_call)?;
        }
        // An assistant message is a model request whatever its parts are. One
        // made only of `step-start` / `step-finish` parts, or of reasoning the
        // provider returned encrypted, has no block to carry its envelope, so
        // it gets one: a text block with no text, holding the message's
        // tokens, model, provider and stop reason as every other block does.
        // Without it the request — and what it billed — is not in the store.
        if self.counts.events == events_before_message {
            self.record_empty_assistant_envelope(env)?;
        }
        Ok(())
    }

    fn normalize_assistant_part(
        &mut self,
        env: &MessageEnvelope<'_>,
        index: usize,
        part: &OpencodePart,
        final_part_for_call: &BTreeMap<&str, usize>,
    ) -> Result<()> {
        if is_encrypted_reasoning(part) {
            // The trace exists but is opaque: record that the model reasoned
            // here, as the other providers' encrypted traces are, rather than
            // inventing thinking text for it.
            let marker_uid = format!("part:{}", part.id);
            self.counts.markers += crate::insert_session_marker(
                self.conn,
                "opencode",
                self.session_id,
                &crate::NewSessionMarker {
                    marker_uid: &marker_uid,
                    ts_ms: Some(env.message.time_created),
                    message_id: Some(&env.message.id),
                    kind: "encrypted_reasoning",
                    subkind: Some("reasoning"),
                    ..Default::default()
                },
            )?;
            self.keys.markers.insert(marker_uid);
            return Ok(());
        }
        if let Some(text) = reasoning_text(part) {
            let event_uid = format!("reasoning:{}", part.id);
            self.insert_assistant_event(env, "assistant", "thinking", Some(text), &event_uid)?;
            return Ok(());
        }
        if let Some(text) = part_text(part) {
            let event_uid = format!("text:{}", part.id);
            self.insert_assistant_event(env, "assistant", "text", Some(text), &event_uid)?;
            // `sessions.last_assistant_text` is a catalog *excerpt*, not the
            // turn: it is read to show a session in a list, and every other
            // full-ingest parser caps it here. The event above keeps the whole
            // text, which is where a reader that wants the turn goes.
            self.last_assistant_text = Some(
                text.chars()
                    .take(crate::discover::EXCERPT_MAX_CHARS)
                    .collect(),
            );
            return Ok(());
        }
        let Some(tool) = as_tool_part(part) else {
            return Ok(());
        };
        if final_part_for_call.get(tool.call_id) != Some(&index) {
            return Ok(());
        }
        self.normalize_tool_part(env, tool)
    }

    fn normalize_tool_part(&mut self, env: &MessageEnvelope<'_>, tool: ToolPart<'_>) -> Result<()> {
        let input = tool
            .state
            .and_then(|state| state.get("input"))
            .cloned()
            .filter(|value| value.is_object())
            .unwrap_or_else(|| Value::Object(Map::new()));
        let target = pick_target(tool.tool, &input);
        let event_text = super::super::format_tool_event_text(tool.tool, target.as_deref(), &input);
        let args_json = serde_json::to_string(&input).unwrap_or_else(|_| "{}".into());
        let is_error = is_failed_tool(tool.state);

        let use_uid = format!("tool_use:{}", tool.call_id);
        self.insert_assistant_event(env, "assistant", "tool_use", Some(&event_text), &use_uid)?;
        self.keys.tool_calls.insert(tool.call_id.to_string());

        let call = ToolCallRef {
            source: "opencode",
            session_id: self.session_id,
            message_id: &env.message.id,
            tool_use_id: tool.call_id,
            ts_ms: env.message.time_created,
            git_branch: None,
            cwd: env.project.as_deref(),
        };
        insert_tool_call(
            self.conn,
            &call,
            tool.tool,
            target.as_deref(),
            &args_json,
            Some(is_error),
        )?;
        self.counts.tool_calls += 1;

        if is_file_edit_tool(tool.tool) {
            if let Some(file_path) = target.as_deref() {
                upsert_file_edit_from_call(self.conn, &call, file_path, tool.tool)?;
                self.keys.file_edits.insert(tool.call_id.to_string());
                self.counts.file_edits += 1;
            }
        }
        self.record_tool_output(env, tool)
    }

    fn record_tool_output(&mut self, env: &MessageEnvelope<'_>, tool: ToolPart<'_>) -> Result<()> {
        // A tool part with an `output` key is terminal: the call finished
        // and its result is what the model saw next.
        let Some(output) = tool.state.and_then(|state| state.get("output")) else {
            return Ok(());
        };
        let Some(text) = tool_output_text(output) else {
            return Ok(());
        };
        // Measured over the raw `output`, not the reshaped text.
        let (call_index, event_index) = self.tool_results.next(tool.call_id);
        let facts = super::super::tool_result_facts::opencode_tool_result_facts(
            output,
            tool.call_id,
            tool.state,
        )
        .with_ordering(call_index, event_index);
        let result_uid = format!("tool_result:{}", tool.call_id);
        insert_session_event(
            self.conn,
            &EventRow {
                source: "opencode",
                session_id: self.session_id,
                project: env.project.as_deref(),
                cwd: env.project.as_deref(),
                message_id: &env.message.id,
                parent_id: env.message.parent_id.as_deref(),
                ts_ms: env.message.time_created,
                role: "tool_result",
                kind: "tool_result",
                text: Some(&text),
                model: env.model.as_deref(),
                token_json: env.token_json.as_deref(),
                provider: env.message.provider_id.as_deref(),
                stop_reason: env.stop_reason.as_deref(),
                event_uid: &result_uid,
                tool_result_facts: Some(&facts),
                ..EventRow::default()
            },
        )?;
        self.keys.events.insert(result_uid);
        self.counts.events += 1;
        Ok(())
    }

    fn record_empty_assistant_envelope(&mut self, env: &MessageEnvelope<'_>) -> Result<()> {
        let event_uid = format!("message:{}", env.message.id);
        self.insert_assistant_event(env, "assistant", "text", None, &event_uid)
    }

    fn insert_assistant_event(
        &mut self,
        env: &MessageEnvelope<'_>,
        role: &str,
        kind: &str,
        text: Option<&str>,
        event_uid: &str,
    ) -> Result<()> {
        insert_session_event(
            self.conn,
            &EventRow {
                source: "opencode",
                session_id: self.session_id,
                project: env.project.as_deref(),
                cwd: env.project.as_deref(),
                message_id: &env.message.id,
                parent_id: env.message.parent_id.as_deref(),
                ts_ms: env.message.time_created,
                role,
                kind,
                text,
                model: env.model.as_deref(),
                token_json: env.token_json.as_deref(),
                provider: env.message.provider_id.as_deref(),
                stop_reason: env.stop_reason.as_deref(),
                event_uid,
                ..EventRow::default()
            },
        )?;
        self.keys.events.insert(event_uid.to_string());
        self.counts.events += 1;
        Ok(())
    }
}
