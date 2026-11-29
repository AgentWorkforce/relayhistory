//! Incremental ingestion of a Codex rollout JSONL file.

use super::*;

mod messages;
mod tools;
mod usage;

pub(super) struct CodexLineCtx<'a> {
    pub(super) index: usize,
    pub(super) own_ts: Option<i64>,
    pub(super) ts_ms: i64,
    pub(super) value: &'a Value,
    pub(super) payload: &'a Map<String, Value>,
    pub(super) line_type: &'a str,
    pub(super) payload_type: &'a str,
    pub(super) reader_position: u64,
}

impl<'a> CodexLineCtx<'a> {
    pub(super) fn payload_str(&self, key: &str) -> Option<&'a str> {
        self.payload.get(key).and_then(Value::as_str)
    }
}

pub(super) struct CodexRolloutCtx<'a> {
    pub(super) conn: &'a Connection,
    pub(super) meta: &'a CodexSessionMeta,
    pub(super) session_id: &'a str,
    pub(super) cwd: Option<&'a str>,
    pub(super) branch: Option<&'a str>,
    pub(super) outcome: CodexIngestOutcome,
    pub(super) replay_gate: codex::ForkReplayGate,
    pub(super) clock: codex_untimed::LineClock,
    pub(super) model: Option<String>,
    pub(super) prev_totals: Option<CodexTokenTotals>,
    pub(super) pending_usage: Option<PendingCodexUsage>,
    pub(super) usage_pass: codex_usage::Pass,
    pub(super) unreadable_snapshots: Vec<UnreadableSnapshot>,
    pub(super) measured_generations: HashSet<u64>,
    pub(super) baseline_generation: u64,
    pub(super) request_span: u64,
    pub(super) span_run_start: u64,
    pub(super) span_merges: Vec<(u64, u64)>,
    pub(super) baseline_unknown: bool,
    pub(super) untokened_assistant_uid: Option<String>,
    pub(super) turn_id: Option<String>,
    pub(super) turn_context_digest: Option<String>,
    pub(super) started_turn: Option<(String, String)>,
    pub(super) saw_model_output: bool,
    pub(super) previous_assistant: Option<(usize, codex::HumanMessageFormat, String)>,
    pub(super) human_messages: codex::HumanMessageDeduper,
    pub(super) indexer: ToolResultIndexer,
    pub(super) turn_error_signals: HashMap<String, &'static str>,
    pub(super) pending_results: Vec<(String, String)>,
    pub(super) line_index: usize,
    pub(super) committed: (u64, transcript_cursor::CodexCursorState),
    pub(super) unwritten_line: Option<UnwrittenCodexLine>,
    pub(super) changes_before_line: u64,
    pub(super) fork_replay: Option<ForkReplaySpan>,
    pub(super) replay_markers: Vec<String>,
    pub(super) inherited_baseline_marker: Option<String>,
}

/// Index a Codex rollout from its cursor.
///
/// The committed position advances **only at a `task_complete` record**, which
/// is where burn's `CommittedSnapshot` advances too. A Codex turn's token
/// accounting is not final until the turn is: `token_count` carries cumulative
/// totals, and the delta an assistant event is charged is measured against the
/// baseline the previous snapshot left. Committing inside an open turn would
/// freeze a baseline mid-turn and the next pass would attribute the turn's
/// remaining spend against the wrong one.
///
/// Records of the open turn are still indexed as they are read — this is an
/// evidence store, and a live session's events should be visible before its
/// turn ends — but they are re-derived on the next pass from the last
/// committed boundary, so the pass that sees the turn close is the one whose
/// token attribution stands. Every insert on the path is an idempotent upsert
/// keyed by provider-native identity, so re-reading that span rewrites the
/// same rows.
pub(super) fn ingest_codex_rollout_incremental(
    conn: &Connection,
    path: &Path,
    meta: &CodexSessionMeta,
    cursor: &mut transcript_cursor::TranscriptCursorState,
) -> Result<(CodexIngestOutcome, transcript_cursor::IncrementalPass)> {
    cursor.restart_unresumable_codex(meta.fork_parent_id.is_some());
    let native_order::CodexRead {
        mut reader,
        gate: replay_gate,
        probe_bytes,
        order: native_order,
    } = native_order::codex_read(conn, path, cursor, meta)?;
    let mut pass = transcript_cursor::IncrementalPass {
        rotated: reader.rotated,
        ..Default::default()
    };
    let start_offset = reader.start_offset();
    let (resume, clock, prefix_bytes) =
        codex_untimed::LineClock::resume(&mut reader, cursor.codex.as_ref())?;
    let resume_line_index = resume.next_line_index;
    let mut ctx = CodexRolloutCtx::new(
        conn,
        meta,
        start_offset == 0,
        replay_gate,
        clock,
        reader.position(),
        resume,
    );

    let mut line = String::new();
    loop {
        check_capture_cancelled()?;
        match reader.next_line(&mut line)? {
            Some(transcript_cursor::ReadRecord::Terminated) => {}
            Some(transcript_cursor::ReadRecord::Oversized { terminated: true }) => {
                pass.oversized_records += 1;
                ctx.line_index += 1;
                continue;
            }
            Some(transcript_cursor::ReadRecord::Oversized { terminated: false }) => {
                pass.oversized_records += 1;
                break;
            }
            _ => break,
        }
        let index = ctx.line_index;
        ctx.line_index += 1;
        ctx.process_raw_line(index, line.as_str(), reader.position())?;
    }

    let final_line_index = ctx.line_index;
    let (outcome, offset, state) = ctx.finish()?;
    pass.records = final_line_index.saturating_sub(resume_line_index) as i64;
    match reader.commit(offset)? {
        transcript_cursor::CommitOutcome::Published(file) => {
            cursor.file = Some(file);
            cursor.codex = Some(state);
        }
        transcript_cursor::CommitOutcome::Superseded => pass.superseded = true,
    }
    pass.validation_bytes = reader.validation_bytes();
    pass.bytes_read = reader
        .position()
        .saturating_sub(start_offset)
        .saturating_add(reader.tail_bytes())
        .saturating_add(pass.validation_bytes)
        .saturating_add(probe_bytes)
        .saturating_add(prefix_bytes);
    native_order::finish_codex(
        native_order,
        &pass,
        offset,
        reader.position(),
        reader.tail_bytes(),
    )
    .map(|()| (outcome, pass))
}

impl<'a> CodexRolloutCtx<'a> {
    fn new(
        conn: &'a Connection,
        meta: &'a CodexSessionMeta,
        from_start: bool,
        replay_gate: codex::ForkReplayGate,
        clock: codex_untimed::LineClock,
        initial_position: u64,
        resume: transcript_cursor::CodexCursorState,
    ) -> Self {
        let outcome = CodexIngestOutcome {
            from_start,
            ..Default::default()
        };
        let model = resume.model.clone();
        let prev_totals = resume.prev_totals;
        let baseline_generation = resume.baseline_generation;
        let request_span = resume.request_span;
        let untokened_assistant_uid = resume.untokened_assistant_uid.clone();
        let turn_id = resume.turn_id.clone();
        let turn_context_digest = resume.turn_context_digest.clone();
        let saw_model_output = resume.saw_model_output;
        let human_messages =
            codex::HumanMessageDeduper::restore(resume.previous_human_message.clone());
        let indexer = resume.tool_results.clone();
        let line_index = resume.next_line_index;
        let inherited_baseline_marker = resume.inherited_baseline_marker.clone();
        Self {
            conn,
            meta,
            session_id: meta.session_id.as_str(),
            cwd: Some(meta.cwd.as_str()),
            branch: meta.git_branch.as_deref(),
            outcome,
            replay_gate,
            clock,
            model,
            prev_totals,
            pending_usage: None,
            usage_pass: codex_usage::Pass::default(),
            unreadable_snapshots: Vec::new(),
            measured_generations: HashSet::new(),
            baseline_generation,
            request_span,
            span_run_start: request_span,
            span_merges: Vec::new(),
            baseline_unknown: false,
            untokened_assistant_uid,
            turn_id,
            turn_context_digest,
            started_turn: None,
            saw_model_output,
            previous_assistant: None,
            human_messages,
            indexer,
            turn_error_signals: HashMap::new(),
            pending_results: Vec::new(),
            line_index,
            committed: (initial_position, resume),
            unwritten_line: None,
            changes_before_line: conn.total_changes(),
            fork_replay: None,
            replay_markers: Vec::new(),
            inherited_baseline_marker,
        }
    }

    fn process_raw_line(&mut self, index: usize, text: &str, reader_position: u64) -> Result<()> {
        let Ok(value) = serde_json::from_str::<Value>(text.trim()) else {
            return Ok(());
        };
        let Some(payload) = value.get("payload").and_then(Value::as_object) else {
            return Ok(());
        };
        let line_type = value.get("type").and_then(Value::as_str).unwrap_or("");
        let (own_ts, line_ts) = self.clock.observe(&value, &mut self.outcome);
        let payload_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
        flush_unwritten_codex_line(
            self.conn,
            self.session_id,
            &mut self.unwritten_line,
            self.conn.total_changes() == self.changes_before_line,
        )?;
        self.changes_before_line = self.conn.total_changes();
        if self.step_fork_replay(index, line_ts, &value, payload)? {
            return Ok(());
        }
        let Some(ts_ms) = codex_untimed::resolve_line_ts(
            self.conn,
            self.session_id,
            (index, &value, line_ts),
            &mut self.unwritten_line,
        )?
        else {
            self.changes_before_line = self.conn.total_changes();
            return Ok(());
        };
        self.unwritten_line = UnwrittenCodexLine::unless_state_only(index, Some(ts_ms), &value);
        let line = CodexLineCtx {
            index,
            own_ts,
            ts_ms,
            value: &value,
            payload,
            line_type,
            payload_type,
            reader_position,
        };
        self.dispatch_line(&line)
    }

    fn dispatch_line(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        if line.line_type == "event_msg" && line.payload_type == "task_started" {
            self.started_turn = line
                .payload_str("turn_id")
                .zip(line.payload_str("root_turn_id"))
                .map(|(turn, root)| (turn.to_string(), root.to_string()));
        }
        self.maybe_insert_line_marker(line)?;
        self.outcome.events += codex_capture::capture_rollout(
            self.conn,
            self.meta,
            line.value,
            (
                line.index,
                line.ts_ms,
                self.turn_id.as_deref(),
                self.request_span,
            ),
            &mut self.indexer,
        )?;
        if self.try_ingest_human_message(line)? {
            return Ok(());
        }
        if self.try_ingest_assistant_message(line)? {
            return Ok(());
        }
        self.previous_assistant = None;
        match line.line_type {
            "turn_context" => self.ingest_turn_context(line),
            "event_msg" => self.dispatch_event_msg(line),
            "response_item" => self.dispatch_response_item(line),
            _ => Ok(()),
        }
    }

    fn maybe_insert_line_marker(&self, line: &CodexLineCtx<'_>) -> Result<()> {
        let Some(draft) = codex_marker_for_event(line.line_type, line.payload_type, line.payload)
        else {
            return Ok(());
        };
        let marker_uid = format!("{}:marker", line.index);
        insert_session_marker(
            self.conn,
            "codex",
            self.session_id,
            &NewSessionMarker {
                marker_uid: &marker_uid,
                ts_ms: (line.ts_ms != 0).then_some(line.ts_ms),
                message_id: line.payload_str("id"),
                parent_id: draft.parent_id.as_deref(),
                turn_id: draft.turn_id.as_deref(),
                kind: draft.kind,
                subkind: draft.subkind.as_deref(),
                text: None,
                payload_json: draft.payload_json.as_deref(),
            },
        )?;
        Ok(())
    }

    fn dispatch_event_msg(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        match line.payload_type {
            "user_message" | "agent_message" => Ok(()),
            "agent_reasoning" => self.ingest_agent_reasoning(line),
            "token_count" => self.ingest_token_count(line),
            "task_complete" => self.ingest_task_complete(line),
            "thread_settings_applied" => {
                if let Some(m) = line
                    .payload
                    .get("thread_settings")
                    .and_then(|s| s.get("model"))
                    .and_then(Value::as_str)
                {
                    self.model = Some(m.to_string());
                }
                Ok(())
            }
            "mcp_tool_call_end" => self.ingest_mcp_tool_call_end(line),
            "web_search_end" => self.ingest_web_search_end(line),
            "patch_apply_end" => self.ingest_patch_apply_end(line),
            "exec_command_end" => self.ingest_exec_command_end(line),
            _ => Ok(()),
        }
    }

    fn finish(mut self) -> Result<(CodexIngestOutcome, u64, transcript_cursor::CodexCursorState)> {
        flush_unwritten_codex_line(
            self.conn,
            self.session_id,
            &mut self.unwritten_line,
            self.conn.total_changes() == self.changes_before_line,
        )?;
        fork_replay::finish_codex_replay(
            self.conn,
            self.meta,
            self.fork_replay.take(),
            std::mem::take(&mut self.replay_markers),
            &mut self.outcome,
        )?;
        self.merge_request_spans()?;
        codex_usage::finish(
            self.conn,
            self.session_id,
            &self.usage_pass,
            &self.unreadable_snapshots,
            &self.measured_generations,
        )?;
        resolve_codex_tool_results(
            self.conn,
            self.session_id,
            &mut self.pending_results,
            &mut self.turn_error_signals,
            Settle::EndOfFile,
        )?;
        let (offset, state) = self.committed;
        Ok((self.outcome, offset, state))
    }
}
