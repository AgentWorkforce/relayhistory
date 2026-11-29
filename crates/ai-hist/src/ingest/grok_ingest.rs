//! Grok session directory ingestion.

use super::*;

mod finalize;

const GROK_SOURCE: &str = "grok";

struct GrokIngestCtx<'a> {
    conn: &'a Connection,
    session: &'a GrokSession,
    sid: &'a str,
    project: Option<&'a str>,
    branch: Option<&'a str>,
    outcome: GrokIngestOutcome,
    user_ordinal: usize,
    message_ordinal: usize,
    thought_ordinal: usize,
    first_prompt: Option<String>,
    // Chat-side turn index: `None` until the first typed prompt, because the
    // system preamble belongs to no turn.
    turn: Option<usize>,
    inherited: Option<i64>,
    // Where each turn's context-token snapshot is recorded: the turn's last
    // assistant prose event, or — for a turn whose whole answer was tool calls
    // and no prose, which is an ordinary Grok turn — its last tool-use event.
    // Keeping the two separate means a tool call after a message does not
    // displace the message, and a turn with no message still has a tail.
    turn_tail: HashMap<usize, String>,
    turn_tool_tail: HashMap<usize, String>,
    // The last resort: a turn whose only readable output was its thinking
    // still shares one request span, and its usage belongs on that row.
    turn_thinking_tail: HashMap<usize, String>,
    // The whole session is re-read on every pass, and a row keeps the index
    // it had when the line did not move.
    tool_results: tool_result_facts::ToolResultIndexer,
}

/// Index one Grok session directory: prompts, events, tools, edits, markers
/// and subagent delegations.
pub(super) fn ingest_grok_session(
    conn: &Connection,
    session: &GrokSession,
    raw_path: &str,
) -> Result<GrokIngestOutcome> {
    let sid = session.session_id.as_str();
    let (order, mut reconcile) = session_order_scope::grok(conn, sid, raw_path)?;
    let mut ctx = GrokIngestCtx::new(conn, session);

    for (idx, line) in session.lines.iter().enumerate() {
        check_capture_cancelled()?;
        ctx.ingest_line(idx, line)?;
    }
    let grok_turn_tokens = ctx.assign_turn_tokens()?;
    ingest_grok_session_extras(conn, session, &mut ctx.outcome)?;
    ctx.upsert_catalog(raw_path)?;
    // After the catalog row exists: the rows attach to a session, not to a
    // directory, and a row that arrived before the session was indexed has
    // been waiting for exactly this. The census lands first so this
    // materialization, and a later one that only reads the log, can see turns
    // that left no token row.
    store_grok_turn_census(conn, sid, ctx.outcome.turns)?;
    let coverage = finish_grok_session(
        conn,
        &mut reconcile,
        sid,
        &grok_turn_tokens,
        Some(session.created_ms),
    )?;
    ctx.outcome.unified_usage_rows = coverage.rows;
    ctx.outcome.unified_coverage = coverage;
    session_order_scope::finish(order, ctx.outcome)
}

impl<'a> GrokIngestCtx<'a> {
    fn new(conn: &'a Connection, session: &'a GrokSession) -> Self {
        let outcome = GrokIngestOutcome {
            missing_updates: !session.updates_present,
            updates_yielded_no_timing: session.updates_present && session.updates.is_empty(),
            unread_update_rows: session.updates.unread_rows,
            context_total_tokens: session
                .updates
                .turns
                .iter()
                .rev()
                .find_map(|turn| turn.total_tokens),
            usage_turns: session
                .updates
                .turns
                .iter()
                .filter(|turn| turn.usage.is_some())
                .count(),
            turns: session.updates.turns.len(),
            ..Default::default()
        };
        Self {
            conn,
            session,
            sid: session.session_id.as_str(),
            project: session.cwd.as_deref(),
            branch: session.git_branch.as_deref(),
            outcome,
            user_ordinal: 0,
            message_ordinal: 0,
            thought_ordinal: 0,
            first_prompt: None,
            turn: None,
            inherited: None,
            turn_tail: HashMap::new(),
            turn_tool_tail: HashMap::new(),
            turn_thinking_tail: HashMap::new(),
            tool_results: tool_result_facts::ToolResultIndexer::default(),
        }
    }

    fn turn_start(&self, turn: Option<usize>) -> Option<i64> {
        turn.and_then(|turn| self.session.updates.turns.get(turn))
            .and_then(|timing| timing.start_ms)
    }

    fn resolve_ts(
        &mut self,
        line_ts_ms: Option<i64>,
        update_ts_ms: Option<i64>,
        turn: Option<usize>,
    ) -> i64 {
        let ts = resolve_grok_ts(
            line_ts_ms,
            update_ts_ms,
            self.turn_start(turn),
            self.inherited,
            self.session.created_ms,
            &mut self.outcome,
        );
        self.inherited = Some(ts);
        ts
    }

    fn ingest_line(&mut self, idx: usize, line: &grok::GrokChatLine) -> Result<()> {
        match &line.record {
            grok::GrokRecord::System { text } => {
                self.ingest_system(idx, line.ts_ms, text.as_deref())
            }
            grok::GrokRecord::User { text, synthetic } => {
                let Some(text) = text else {
                    return Ok(());
                };
                if *synthetic {
                    self.ingest_synthetic_user(idx, line.ts_ms, text)
                } else {
                    self.ingest_human_user(idx, line.ts_ms, text)
                }
            }
            grok::GrokRecord::Reasoning { summary, encrypted } => {
                self.ingest_reasoning(idx, line.ts_ms, summary.as_deref(), *encrypted)
            }
            grok::GrokRecord::Assistant { text, model, calls } => {
                self.ingest_assistant(idx, line.ts_ms, text.as_deref(), model.as_deref(), calls)
            }
            grok::GrokRecord::ToolResult {
                call_id,
                text,
                is_error,
                content,
            } => self.ingest_tool_result(
                idx,
                line.ts_ms,
                call_id.as_deref(),
                text.as_deref(),
                *is_error,
                content,
            ),
            grok::GrokRecord::Other => Ok(()),
        }
    }

    fn ingest_system(
        &mut self,
        idx: usize,
        line_ts: Option<i64>,
        text: Option<&str>,
    ) -> Result<()> {
        let ts = self.resolve_ts(line_ts, None, self.turn);
        let marker_uid = format!("r{idx}");
        let marker_text = text.map(truncate_marker_text);
        self.outcome.markers += insert_session_marker(
            self.conn,
            GROK_SOURCE,
            self.sid,
            &NewSessionMarker {
                marker_uid: &marker_uid,
                kind: "system",
                ts_ms: Some(ts),
                text: marker_text.as_deref(),
                ..Default::default()
            },
        )?;
        Ok(())
    }

    fn ingest_synthetic_user(
        &mut self,
        idx: usize,
        line_ts: Option<i64>,
        text: &str,
    ) -> Result<()> {
        // Grok injected this turn; nobody typed it. Recording it as a user
        // message would put words in a person's mouth, so it is kept as a
        // marker carrying the reason Grok gave.
        let ts = self.resolve_ts(line_ts, None, self.turn);
        let marker_uid = format!("r{idx}");
        let marker_text = truncate_marker_text(text);
        let payload_json = self
            .session
            .synthetic_reasons
            .get(&idx)
            .and_then(|reason| marker_payload(vec![("synthetic_reason", json!(reason))]));
        self.outcome.markers += insert_session_marker(
            self.conn,
            GROK_SOURCE,
            self.sid,
            &NewSessionMarker {
                marker_uid: &marker_uid,
                kind: "synthetic_turn",
                ts_ms: Some(ts),
                text: Some(&marker_text),
                payload_json: payload_json.as_deref(),
                ..Default::default()
            },
        )?;
        Ok(())
    }

    fn ingest_human_user(&mut self, idx: usize, line_ts: Option<i64>, text: &str) -> Result<()> {
        let group = self.session.updates.user_messages.get(self.user_ordinal);
        self.user_ordinal += 1;
        // `updates.jsonl` numbers the turns; the chat-side counter is only the
        // fallback for a session whose stream is missing.
        self.turn =
            Some(group.map_or_else(|| self.turn.map_or(0, |turn| turn + 1), |group| group.turn));
        let ts = self.resolve_ts(line_ts, group.and_then(|group| group.ts_ms), self.turn);
        if self.first_prompt.is_none() {
            self.first_prompt = Some(crate::discover::excerpt(text));
        }
        let uid = grok_event_uid(group.and_then(|group| group.event_key.as_deref()), idx);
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
                role: "user",
                kind: "text",
                text: Some(text),
                event_uid: &uid,
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        self.outcome.prompts += insert_history(
            self.conn,
            &HistoryEntry {
                event_uid: None,
                id: 0,
                source: GROK_SOURCE.into(),
                session_id: Some(self.sid.to_string()),
                project: self.session.cwd.clone(),
                prompt_hash: Some(prompt_hash(text)),
                prompt: text.to_string(),
                timestamp_ms: ts,
            },
        )?;
        Ok(())
    }

    fn ingest_reasoning(
        &mut self,
        idx: usize,
        line_ts: Option<i64>,
        summary: Option<&str>,
        encrypted: bool,
    ) -> Result<()> {
        // Every reasoning record occupies an `agent_thoughts` ordinal,
        // including encrypted-only traces with no readable summary.
        let group = self
            .session
            .updates
            .agent_thoughts
            .get(self.thought_ordinal);
        self.thought_ordinal += 1;
        if let Some(group) = group {
            self.turn = Some(group.turn);
        }
        let ts = self.resolve_ts(line_ts, group.and_then(|group| group.ts_ms), self.turn);
        let Some(summary) = summary else {
            if encrypted {
                // The trace exists but is opaque. Recording the fact that Grok
                // thought here is honest; inventing readable thinking for it
                // would not be.
                self.outcome.encrypted_reasoning += 1;
                let marker_uid = format!("r{idx}");
                self.outcome.markers += insert_session_marker(
                    self.conn,
                    GROK_SOURCE,
                    self.sid,
                    &NewSessionMarker {
                        marker_uid: &marker_uid,
                        kind: "encrypted_reasoning",
                        subkind: Some("reasoning"),
                        ts_ms: Some(ts),
                        ..Default::default()
                    },
                )?;
            }
            return Ok(());
        };
        let uid = grok_event_uid(group.and_then(|group| group.event_key.as_deref()), idx);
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
                kind: "thinking",
                text: Some(summary),
                event_uid: &uid,
                raw_facts: RawMessageFacts {
                    request_span: grok_unified::grok_turn_span(self.turn).as_deref(),
                    ..RawMessageFacts::default()
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        if let Some(turn) = self.turn {
            self.turn_thinking_tail.insert(turn, uid);
        }
        Ok(())
    }

    fn ingest_assistant(
        &mut self,
        idx: usize,
        line_ts: Option<i64>,
        text: Option<&str>,
        model: Option<&str>,
        calls: &[grok::GrokToolCall],
    ) -> Result<()> {
        if let Some(text) = text {
            self.ingest_assistant_prose(idx, line_ts, text, model)?;
        }
        for (nth, call) in calls.iter().enumerate() {
            self.ingest_assistant_tool_call(idx, nth, line_ts, model, call)?;
        }
        Ok(())
    }

    fn ingest_assistant_prose(
        &mut self,
        idx: usize,
        line_ts: Option<i64>,
        text: &str,
        model: Option<&str>,
    ) -> Result<()> {
        let group = self
            .session
            .updates
            .agent_messages
            .get(self.message_ordinal);
        self.message_ordinal += 1;
        if let Some(group) = group {
            self.turn = Some(group.turn);
        }
        let ts = self.resolve_ts(line_ts, group.and_then(|group| group.ts_ms), self.turn);
        let uid = grok_event_uid(group.and_then(|group| group.event_key.as_deref()), idx);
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
                kind: "text",
                text: Some(text),
                model,
                event_uid: &uid,
                raw_facts: RawMessageFacts {
                    request_span: grok_unified::grok_turn_span(self.turn).as_deref(),
                    ..RawMessageFacts::default()
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        if let Some(turn) = self.turn {
            self.turn_tail.insert(turn, uid);
        }
        Ok(())
    }
}
