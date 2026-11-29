//! Grok tool-call, tool-result, turn-token, and catalog persistence helpers.

use super::*;

impl GrokIngestCtx<'_> {
    pub(super) fn ingest_assistant_tool_call(
        &mut self,
        idx: usize,
        nth: usize,
        line_ts: Option<i64>,
        model: Option<&str>,
        call: &grok::GrokToolCall,
    ) -> Result<()> {
        let tool_use_id = call.id.clone().unwrap_or_else(|| format!("r{idx}:t{nth}"));
        let timing = self.session.updates.tools.get(&tool_use_id);
        // A tool call joins by id, so its turn is known exactly. The
        // transcript-side cursor is only the fallback, and it must not displace
        // a matched call's own turn.
        let call_turn = timing.and_then(|timing| timing.turn).or(self.turn);
        let ts = self.resolve_ts(
            line_ts,
            timing.and_then(|timing| timing.started_ms),
            call_turn,
        );
        let target = grok::pick_tool_target(&call.name, &call.arguments);
        let uid = format!("tool:{tool_use_id}");
        insert_session_event(
            self.conn,
            &EventRow {
                source: GROK_SOURCE,
                session_id: self.sid,
                project: self.project,
                cwd: self.project,
                git_branch: self.branch,
                message_id: &uid,
                ts_ms: ts,
                role: "assistant",
                kind: "tool_use",
                text: Some(&format_tool_event_text(
                    &call.name,
                    target.as_deref(),
                    &call.arguments,
                )),
                model,
                event_uid: &uid,
                raw_facts: RawMessageFacts {
                    request_span: grok_unified::grok_turn_span(call_turn).as_deref(),
                    ..RawMessageFacts::default()
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        if let Some(call_turn) = call_turn {
            self.turn_tool_tail.insert(call_turn, uid.clone());
        }
        let call_ref = ToolCallRef {
            source: GROK_SOURCE,
            session_id: self.sid,
            message_id: &uid,
            tool_use_id: &tool_use_id,
            ts_ms: ts,
            git_branch: self.branch,
            cwd: self.project,
        };
        insert_tool_call(
            self.conn,
            &call_ref,
            &call.name,
            target.as_deref(),
            &serde_json::to_string(&call.arguments).unwrap_or_default(),
            None,
        )?;
        self.outcome.tool_calls += 1;
        if grok::is_subagent_tool(&call.name) {
            self.outcome.subagent_calls += 1;
        }
        if grok::is_file_edit_tool(&call.name) {
            if let Some(path) = target.as_deref() {
                upsert_file_edit_from_call(self.conn, &call_ref, path, &call.name)?;
                self.outcome.file_edits += 1;
            }
        }
        Ok(())
    }

    pub(super) fn ingest_tool_result(
        &mut self,
        idx: usize,
        line_ts: Option<i64>,
        call_id: Option<&str>,
        text: Option<&str>,
        is_error: Option<bool>,
        content: &Value,
    ) -> Result<()> {
        let tool_use_id = call_id
            .map(str::to_string)
            .unwrap_or_else(|| format!("r{idx}:result"));
        let timing = self.session.updates.tools.get(&tool_use_id);
        // Paired by id with its call, so the result belongs to the call's turn
        // whatever the transcript cursor says.
        let result_turn = timing.and_then(|timing| timing.turn).or(self.turn);
        let ts = self.resolve_ts(
            line_ts,
            timing.and_then(|timing| timing.finished_ms),
            result_turn,
        );
        let failed = is_error.unwrap_or(false)
            || timing
                .and_then(|timing| timing.status.as_deref())
                .is_some_and(|status| {
                    ["failed", "error", "cancelled", "canceled"]
                        .iter()
                        .any(|terminal| status.eq_ignore_ascii_case(terminal))
                });
        let uid = format!("result:{tool_use_id}");
        let (call_index, event_index) = self.tool_results.next(call_id.unwrap_or_default());
        let facts = tool_result_facts::grok_tool_result_facts(
            content,
            call_id,
            is_error,
            timing.and_then(|timing| timing.status.as_deref()),
        )
        .with_ordering(call_index, event_index);
        insert_session_event(
            self.conn,
            &EventRow {
                source: GROK_SOURCE,
                session_id: self.sid,
                project: self.project,
                cwd: self.project,
                git_branch: self.branch,
                message_id: &uid,
                ts_ms: ts,
                role: "tool_result",
                kind: "tool_result",
                text,
                event_uid: &uid,
                tool_result_facts: Some(&facts),
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        if failed || is_error.is_some() {
            set_tool_call_error(self.conn, GROK_SOURCE, self.sid, &tool_use_id, failed)?;
        }
        Ok(())
    }

    pub(super) fn assign_turn_tokens(&mut self) -> Result<Vec<String>> {
        // The turn's token facts, on its final assistant message.
        let mut grok_turn_tokens = Vec::new();
        for (turn, timing) in self.session.updates.turns.iter().enumerate() {
            check_capture_cancelled()?;
            let tail = self
                .turn_tail
                .get(&turn)
                .or_else(|| self.turn_tool_tail.get(&turn))
                .or_else(|| self.turn_thinking_tail.get(&turn));
            let Some(uid) = tail else {
                // A breakdown with no assistant row to carry it is not stored,
                // so it must not count toward the coverage the caller reports.
                if timing.usage.is_some() {
                    self.outcome.usage_turns = self.outcome.usage_turns.saturating_sub(1);
                }
                continue;
            };
            let Some(token_json) = build_grok_turn_token_json(timing) else {
                continue;
            };
            grok_turn_tokens.push(uid.clone());
            self.conn.execute(
                grok_unified::GROK_TURN_TOKEN_ASSIGN,
                params![token_json, self.sid, uid],
            )?;
        }
        Ok(grok_turn_tokens)
    }

    pub(super) fn upsert_catalog(&self, raw_path: &str) -> Result<()> {
        titles::upsert_titled(
            self.conn,
            &SessionCatalogRow {
                session_id: self.sid,
                source: GROK_SOURCE,
                cwd: self.project,
                git_branch: self.branch,
                first_ts: self.session.first_ts,
                last_ts: self.session.last_ts,
                last_assistant_text: self.session.last_assistant_text.as_deref(),
                raw_path: Some(raw_path),
            },
            ActivityWindow::Expand,
            self.session.title.as_deref(),
        )?;
        // Snapshot ownership: assign owned fields directly, empty values
        // included.
        self.conn.execute(
            "UPDATE sessions SET first_activity_ms = ?, last_activity_ms = ?, \
             last_assistant_text = ?, models_json = ?, first_prompt = ?, session_kind = ? \
             WHERE source = 'grok' AND session_id = ?",
            params![
                (self.session.first_ts > 0).then_some(self.session.first_ts),
                (self.session.last_ts > 0).then_some(self.session.last_ts),
                self.session.last_assistant_text.as_deref(),
                (!self.session.models.is_empty())
                    .then(|| serde_json::to_string(&self.session.models).unwrap_or_default()),
                self.first_prompt.as_deref(),
                self.session.session_kind.as_deref(),
                self.sid,
            ],
        )?;
        Ok(())
    }
}

fn build_grok_turn_token_json(timing: &grok::TurnTiming) -> Option<String> {
    let mut token_json = serde_json::Map::new();
    if let Some(total) = timing.total_tokens {
        token_json.insert("context_total_tokens".into(), json!(total));
    }
    token_json.insert("source".into(), json!("updates.jsonl"));
    if let Some(usage) = &timing.usage {
        token_json.insert("usage".into(), usage.clone());
    }
    if let Some(start) = timing.start_ms {
        token_json.insert("turn_start_ms".into(), json!(start));
    }
    if let Some(end) = timing.end_ms {
        token_json.insert("turn_end_ms".into(), json!(end));
    }
    if let Some(model) = &timing.model {
        token_json.insert("model".into(), json!(model));
    }
    if token_json.len() == 1 && timing.start_ms.is_none() && timing.end_ms.is_none() {
        // `source` alone: the turn named no time and no token fact. The
        // census still counts it; an empty object would not.
        return None;
    }
    Some(Value::Object(token_json).to_string())
}
