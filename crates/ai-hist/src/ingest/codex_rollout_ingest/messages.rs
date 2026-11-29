//! Fork replay, human/assistant message, turn context, and reasoning ingestion for Codex rollouts.

use super::*;

impl CodexRolloutCtx<'_> {
    /// Returns `true` when the line was absorbed as part of a fork replay and
    /// should not be processed further.
    pub(super) fn step_fork_replay(
        &mut self,
        index: usize,
        line_ts: Option<i64>,
        value: &Value,
        payload: &Map<String, Value>,
    ) -> Result<bool> {
        match self.replay_gate.step(index == 0, value) {
            codex::ReplayStep::Outside => Ok(false),
            codex::ReplayStep::Replay => {
                self.fork_replay
                    .get_or_insert_with(|| {
                        ForkReplaySpan::new(index, line_ts, self.replay_gate.opening())
                    })
                    .absorb(index, value, payload);
                Ok(true)
            }
            codex::ReplayStep::Closed { turn_id, basis } => {
                if let Some(span) = self.fork_replay.take() {
                    self.outcome.saw_fork_replay = true;
                    self.replay_markers.push(span.marker_uid());
                    let seeded = self.prev_totals.is_none() && span.inherited.is_some();
                    record_codex_fork_replay(
                        self.conn,
                        self.meta,
                        &span,
                        Some((turn_id.as_deref(), basis)),
                        seeded.then_some("pending"),
                    )?;
                    self.human_messages = codex::HumanMessageDeduper::default();
                    if let (true, Some(inherited)) = (seeded, span.inherited) {
                        self.prev_totals = Some(inherited);
                        self.baseline_generation += 1;
                        self.span_run_start = self.request_span;
                        self.inherited_baseline_marker = Some(span.marker_uid());
                    }
                    // The marker and retirements above are the span's, not this
                    // line's: measure this line from here.
                    self.changes_before_line = self.conn.total_changes();
                }
                Ok(false)
            }
        }
    }

    /// Returns `true` when a human message was stored (consuming this line).
    pub(super) fn try_ingest_human_message(&mut self, line: &CodexLineCtx<'_>) -> Result<bool> {
        let human_outcome = self.human_messages.observe(line.value);
        if human_outcome == codex::HumanMessageOutcome::Suppressed {
            self.unwritten_line = None;
            return Ok(false);
        }
        let codex::HumanMessageOutcome::Stored(message) = human_outcome else {
            return Ok(false);
        };
        let suffix = codex::human_message_suffix(message.format);
        let uid = format!("{}:{suffix}", line.index);
        let message_id = message.message_id.as_deref().unwrap_or(uid.as_str());
        insert_session_event(
            self.conn,
            &EventRow {
                source: "codex",
                session_id: self.session_id,
                project: self.cwd,
                cwd: self.cwd,
                git_branch: self.branch,
                message_id,
                ts_ms: line.ts_ms,
                role: "user",
                kind: "text",
                text: Some(&message.text),
                event_uid: &uid,
                raw_facts: RawMessageFacts {
                    turn_id: self.turn_id.as_deref(),
                    request_span: None,
                    control_kind: message.control.map(control::ControlKind::as_str),
                    ..RawMessageFacts::default()
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        if message.control.is_some() {
            crate::store::retire_evidence_share(
                self.conn,
                "session_markers",
                "source = 'codex' AND session_id = ? AND marker_uid = ? \
                   AND kind = 'unknown'",
                params![self.session_id, format!("{}:marker", line.index)],
                SessionLocation::Local,
            )?;
        }
        if !self.meta.is_subagent && message.control.is_none() {
            self.outcome
                .first_prompt
                .get_or_insert_with(|| message.text.chars().take(4096).collect());
            codex_untimed::retire_history_at_zero(
                self.conn,
                self.session_id,
                line.own_ts,
                &message.text,
            )?;
            self.outcome.prompts += insert_history(
                self.conn,
                &HistoryEntry {
                    event_uid: None,
                    id: 0,
                    source: "codex".into(),
                    session_id: Some(self.meta.session_id.clone()),
                    project: Some(self.meta.cwd.clone()),
                    prompt_hash: Some(prompt_hash(&message.text)),
                    prompt: message.text,
                    timestamp_ms: line.ts_ms,
                },
            )?;
        }
        Ok(true)
    }

    /// Returns `true` when the line was an assistant prose message (stored or
    /// deduplicated mirror).
    pub(super) fn try_ingest_assistant_message(&mut self, line: &CodexLineCtx<'_>) -> Result<bool> {
        let Some(message) = codex::assistant_message(line.value) else {
            return Ok(false);
        };
        let mirrored =
            self.previous_assistant
                .as_ref()
                .is_some_and(|(previous_index, format, text)| {
                    *previous_index + 1 == line.index
                        && *format != message.format
                        && *text == message.text
                });
        if mirrored {
            self.previous_assistant = None;
            self.unwritten_line = None;
            return Ok(true);
        }
        let existing_mirror = message.format == codex::HumanMessageFormat::ResponseItem
            && self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_events WHERE source='codex' AND session_id=?1 AND event_uid=?2 AND role='assistant' AND kind='text' AND text=?3)",
                params![self.session_id, format!("{}:agent_message", line.index + 1), message.text],
                |row| row.get::<_, bool>(0),
            )?;
        if existing_mirror {
            self.previous_assistant = None;
            self.unwritten_line = None;
            return Ok(true);
        }
        let suffix = match message.format {
            codex::HumanMessageFormat::EventMessage => "agent_message",
            codex::HumanMessageFormat::ResponseItem => "response_item_assistant_message",
        };
        let uid = format!("{}:{suffix}", line.index);
        let token_json = self
            .pending_usage
            .take()
            .map(PendingCodexUsage::into_token_json);
        let span = self.request_span.to_string();
        insert_session_event(
            self.conn,
            &EventRow {
                source: "codex",
                session_id: self.session_id,
                project: self.cwd,
                cwd: self.cwd,
                git_branch: self.branch,
                message_id: &uid,
                ts_ms: line.ts_ms,
                role: "assistant",
                kind: "text",
                text: Some(&message.text),
                model: self.model.as_deref(),
                token_json: token_json.as_deref(),
                identity: RequestIdentity {
                    provider_message_id: message.message_id.as_deref(),
                    ..RequestIdentity::default()
                },
                event_uid: &uid,
                raw_facts: RawMessageFacts {
                    turn_id: self.turn_id.as_deref(),
                    request_span: Some(span.as_str()),
                    ..RawMessageFacts::default()
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        self.untokened_assistant_uid = self.usage_pass.wrote(token_json.is_some(), &uid);
        self.outcome.last_assistant_text = Some(message.text.chars().take(4096).collect());
        self.saw_model_output = true;
        self.previous_assistant = Some((line.index, message.format, message.text));
        Ok(true)
    }

    pub(super) fn ingest_turn_context(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let context = CodexTurnContext::read(&line.value["payload"], self.started_turn.as_ref())?;
        if self.turn_context_digest.as_deref() == Some(context.digest.as_str()) {
            self.unwritten_line = None;
        } else {
            insert_session_marker(
                self.conn,
                "codex",
                self.session_id,
                &NewSessionMarker {
                    marker_uid: &format!("{}:marker", line.index),
                    ts_ms: (line.ts_ms != 0).then_some(line.ts_ms),
                    message_id: None,
                    parent_id: None,
                    turn_id: line.payload_str("turn_id"),
                    kind: "turn_context",
                    subkind: Some("turn_context"),
                    text: None,
                    payload_json: Some(&serde_json::to_string(context.payload.as_ref())?),
                },
            )?;
            self.turn_context_digest = Some(context.digest);
        }
        if let Some(m) = line.payload_str("model") {
            self.model = Some(m.to_string());
        }
        self.turn_id = line.payload_str("turn_id").map(str::to_string);
        Ok(())
    }

    pub(super) fn ingest_agent_reasoning(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let Some(reasoning) = line.payload_str("text").filter(|t| !t.trim().is_empty()) else {
            return Ok(());
        };
        let uid = format!("{}:agent_reasoning", line.index);
        let span = self.request_span.to_string();
        insert_session_event(
            self.conn,
            &EventRow {
                source: "codex",
                session_id: self.session_id,
                project: self.cwd,
                cwd: self.cwd,
                git_branch: self.branch,
                message_id: &uid,
                ts_ms: line.ts_ms,
                role: "assistant",
                kind: "thinking",
                text: Some(reasoning.trim()),
                model: self.model.as_deref(),
                event_uid: &uid,
                raw_facts: RawMessageFacts {
                    turn_id: self.turn_id.as_deref(),
                    request_span: Some(span.as_str()),
                    ..RawMessageFacts::default()
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        self.untokened_assistant_uid = self.usage_pass.wrote(false, &uid);
        self.saw_model_output = true;
        Ok(())
    }
}
