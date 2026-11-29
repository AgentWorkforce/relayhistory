//! Muse session transcript ingestion.

use super::*;

mod tools;

const MUSE_SOURCE: &str = "muse";

struct MuseIngestCtx<'a> {
    conn: &'a Connection,
    transcript: &'a muse::MuseTranscript,
    sid: &'a str,
    project: Option<&'a str>,
    version: Option<&'a str>,
    role: MuseRole,
    outcomes: HashMap<&'a str, (&'a str, Option<&'a str>)>,
    tool_names: HashMap<&'a str, &'a str>,
    steps: muse::ModelSteps,
    answered: HashSet<String>,
    model: Option<String>,
    first_prompt: Option<String>,
    last_assistant_text: Option<String>,
    results: ToolResultIndexer,
    outcome: MuseIngestOutcome,
}

struct MuseRecordCtx<'a> {
    idx: usize,
    ts: i64,
    run_id: Option<&'a str>,
    record_uid: String,
    facts: RawMessageFacts<'a>,
}

/// `role` says whose transcript this is. A [`MuseRole::Session`]'s prompts
/// were typed and become `history`; a [`MuseRole::Subagent`]'s run-start
/// prompt is the objective its parent assigned, which is an event but never
/// a prompt anybody typed.
pub(crate) fn ingest_muse_session(
    conn: &Connection,
    transcript: &muse::MuseTranscript,
    raw_path: &str,
    role: MuseRole,
) -> Result<MuseIngestOutcome> {
    let sid = transcript.metadata.session_id.as_str();
    let project = transcript.metadata.workspace_root.as_deref();
    let version = transcript.metadata.cli_version.as_deref();
    // History ownership is snapshotted before this read rewrites the events
    // it is judged against. A prompt the transcript no longer has stops being
    // searchable. A session also known remotely shares its `history` identity
    // with that evidence, so there only the rows this transcript wrote last
    // time — the ones its stored prompt events name — are removed; replacing
    // the whole identity would delete prompts it never wrote.
    let scope = if session_has_remote_presence(conn, MUSE_SOURCE, sid)? {
        HistoryScope::OwnPromptEvents
    } else {
        HistoryScope::Session
    };
    let (order, mut reconcile) = session_order_scope::muse(conn, sid, scope)?;

    let steps = muse::pair_model_steps(transcript);
    let outcome = MuseIngestOutcome {
        unparsed_lines: transcript.unparsed_lines,
        unattached_usage: steps.orphans,
        ..Default::default()
    };
    let mut ctx = MuseIngestCtx {
        conn,
        transcript,
        sid,
        project,
        version,
        role,
        outcomes: muse::tool_outcomes(transcript),
        tool_names: muse::tool_names(transcript),
        steps,
        answered: HashSet::new(),
        model: transcript.metadata.model_id.clone(),
        first_prompt: None,
        last_assistant_text: None,
        results: ToolResultIndexer::default(),
        outcome,
    };

    for (idx, record) in transcript.records.iter().enumerate() {
        check_capture_cancelled()?;
        ctx.ingest_record(idx, record)?;
    }
    ctx.apply_unanswered_outcomes()?;
    ctx.upsert_catalog(raw_path)?;
    evidence_reconcile::finish(conn, &mut reconcile)?;
    session_order_scope::finish(order, ctx.outcome)
}

impl<'a> MuseIngestCtx<'a> {
    /// The step a record belongs to: its model and finish reason are every one
    /// of its records', and its usage is its first record's alone, never a
    /// neighbour's.
    fn step_of(&self, index: usize) -> Option<MuseStep<'a>> {
        self.steps.members.get(&index).map(|step| {
            let mut step_facts = MuseStep::of(self.transcript, *step);
            if !self.steps.owners.contains_key(&index) {
                step_facts.token_json = None;
            }
            step_facts
        })
    }

    fn ingest_record(&mut self, idx: usize, record: &'a muse::MuseRecord) -> Result<()> {
        let run_id = record.run_id.as_deref();
        let record_uid = record
            .record_id
            .clone()
            .unwrap_or_else(|| format!("r{}", record.sequence.unwrap_or(idx as i64)));
        let rctx = MuseRecordCtx {
            idx,
            ts: record.ts_ms,
            run_id,
            record_uid,
            facts: RawMessageFacts {
                agent_version: self.version,
                turn_id: run_id,
                ..Default::default()
            },
        };
        match &record.event {
            muse::MuseEvent::Prompt { text } => self.ingest_prompt(&rctx, text),
            // Paired with its assistant record up front; only the running
            // model is tracked here.
            muse::MuseEvent::ModelCompleted {
                model: step_model, ..
            } => {
                if step_model.is_some() {
                    self.model = step_model.clone();
                }
                Ok(())
            }
            muse::MuseEvent::Reasoning {
                message_id,
                text,
                encrypted,
            } => self.ingest_reasoning(&rctx, message_id.as_deref(), text.as_deref(), *encrypted),
            muse::MuseEvent::AssistantText {
                message_id,
                response_id,
                text,
            } => self.ingest_assistant_text(
                &rctx,
                message_id.as_deref(),
                response_id.as_deref(),
                text,
            ),
            muse::MuseEvent::ToolCalls {
                message_id,
                response_id,
                calls,
            } => {
                self.ingest_tool_calls(&rctx, message_id.as_deref(), response_id.as_deref(), calls)
            }
            muse::MuseEvent::ToolResults { results: batch } => {
                self.ingest_tool_results(&rctx, batch)
            }
            muse::MuseEvent::RunTerminal { status, reason } => {
                self.ingest_run_terminal(&rctx, status.as_deref(), reason.as_deref())
            }
            muse::MuseEvent::SessionOpened { resume } => {
                let payload_json = marker_payload(vec![("resume", json!(resume))]);
                self.insert_marker(
                    &rctx,
                    "session_start",
                    Some("session.opened.observed"),
                    None,
                    payload_json.as_deref(),
                    None,
                )
            }
            muse::MuseEvent::SessionResumed => self.insert_marker(
                &rctx,
                "session_resumed",
                Some("session.resumed"),
                None,
                None,
                None,
            ),
            muse::MuseEvent::SessionEnd { exit_reason } => self.insert_marker(
                &rctx,
                "session_end",
                Some("session.end"),
                exit_reason.as_deref(),
                None,
                None,
            ),
            muse::MuseEvent::Metadata(metadata) => {
                if metadata.model_id.is_some() {
                    self.model = metadata.model_id.clone();
                }
                self.insert_marker(
                    &rctx,
                    "model_switch",
                    Some(muse::METADATA_PAYLOAD_TYPE),
                    metadata.model_id.as_deref(),
                    None,
                    None,
                )
            }
            // Folded into the result rows above, by call id.
            muse::MuseEvent::ToolOutcome { .. } => Ok(()),
            // Read by `link_muse_subagents`, which owns the edges.
            muse::MuseEvent::SubagentLinked(_) => Ok(()),
        }
    }

    fn ingest_prompt(&mut self, rctx: &MuseRecordCtx<'_>, text: &str) -> Result<()> {
        // A subagent's run-start prompt is its assigned objective,
        // not a title anybody typed.
        if self.role == MuseRole::Session && self.first_prompt.is_none() {
            self.first_prompt = Some(crate::discover::excerpt(text));
        }
        insert_session_event(
            self.conn,
            &EventRow {
                source: MUSE_SOURCE,
                session_id: self.sid,
                project: self.project,
                cwd: self.project,
                message_id: &rctx.record_uid,
                ts_ms: rctx.ts,
                role: "user",
                kind: "text",
                text: Some(text),
                event_uid: &rctx.record_uid,
                raw_facts: rctx.facts,
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        if self.role == MuseRole::Session {
            self.outcome.prompts += insert_history(
                self.conn,
                &HistoryEntry {
                    event_uid: None,
                    id: 0,
                    source: MUSE_SOURCE.into(),
                    session_id: Some(self.sid.to_string()),
                    project: self.project.map(str::to_string),
                    prompt_hash: Some(prompt_hash(text)),
                    prompt: text.to_string(),
                    timestamp_ms: rctx.ts,
                },
            )?;
        }
        Ok(())
    }

    fn ingest_reasoning(
        &mut self,
        rctx: &MuseRecordCtx<'_>,
        message_id: Option<&str>,
        text: Option<&str>,
        encrypted: bool,
    ) -> Result<()> {
        if let Some(text) = text {
            let step = self.step_of(rctx.idx);
            let token_json = step.as_ref().and_then(|step| step.token_json.clone());
            let row_model = step
                .as_ref()
                .and_then(|step| step.model)
                .or(self.model.as_deref());
            let message_id = message_id.unwrap_or(&rctx.record_uid);
            insert_session_event(
                self.conn,
                &EventRow {
                    source: MUSE_SOURCE,
                    session_id: self.sid,
                    project: self.project,
                    cwd: self.project,
                    message_id,
                    ts_ms: rctx.ts,
                    role: "assistant",
                    kind: "thinking",
                    text: Some(text),
                    model: row_model,
                    token_json: token_json.as_deref(),
                    event_uid: &rctx.record_uid,
                    raw_facts: RawMessageFacts {
                        stop_reason: step.as_ref().and_then(|step| step.finish_reason),
                        ..rctx.facts
                    },
                    ..EventRow::default()
                },
            )?;
            self.outcome.events += 1;
            return Ok(());
        }
        if encrypted {
            // The trace exists but is opaque: record that Muse thought
            // here, never readable thinking for it.
            self.outcome.encrypted_reasoning += 1;
            self.outcome.markers += insert_session_marker(
                self.conn,
                MUSE_SOURCE,
                self.sid,
                &NewSessionMarker {
                    marker_uid: &rctx.record_uid,
                    kind: "encrypted_reasoning",
                    subkind: Some("reasoning_committed"),
                    ts_ms: Some(rctx.ts),
                    message_id,
                    turn_id: rctx.run_id,
                    ..Default::default()
                },
            )?;
        }
        Ok(())
    }

    fn ingest_assistant_text(
        &mut self,
        rctx: &MuseRecordCtx<'_>,
        message_id: Option<&str>,
        response_id: Option<&str>,
        text: &str,
    ) -> Result<()> {
        let step = self.step_of(rctx.idx);
        let token_json = step.as_ref().and_then(|step| step.token_json.clone());
        let row_model = step
            .as_ref()
            .and_then(|step| step.model)
            .or(self.model.as_deref());
        let finish_reason = step.as_ref().and_then(|step| step.finish_reason);
        let message_id = message_id.unwrap_or(&rctx.record_uid);
        insert_session_event(
            self.conn,
            &EventRow {
                source: MUSE_SOURCE,
                session_id: self.sid,
                project: self.project,
                cwd: self.project,
                message_id,
                ts_ms: rctx.ts,
                role: "assistant",
                kind: "text",
                text: Some(text),
                model: row_model,
                token_json: token_json.as_deref(),
                identity: RequestIdentity {
                    request_id: response_id,
                    provider_message_id: Some(message_id),
                },
                event_uid: &rctx.record_uid,
                raw_facts: RawMessageFacts {
                    request_id: response_id,
                    stop_reason: finish_reason,
                    ..rctx.facts
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        self.last_assistant_text = Some(text.to_string());
        Ok(())
    }

    fn ingest_run_terminal(
        &mut self,
        rctx: &MuseRecordCtx<'_>,
        status: Option<&str>,
        reason: Option<&str>,
    ) -> Result<()> {
        let payload_json =
            marker_payload(vec![("terminal", json!(status)), ("reason", json!(reason))]);
        self.insert_marker(
            rctx,
            "turn_end",
            Some("terminal"),
            status,
            payload_json.as_deref(),
            rctx.run_id,
        )
    }

    fn insert_marker(
        &mut self,
        rctx: &MuseRecordCtx<'_>,
        kind: &str,
        subkind: Option<&str>,
        text: Option<&str>,
        payload_json: Option<&str>,
        turn_id: Option<&str>,
    ) -> Result<()> {
        self.outcome.markers += insert_session_marker(
            self.conn,
            MUSE_SOURCE,
            self.sid,
            &NewSessionMarker {
                marker_uid: &rctx.record_uid,
                kind,
                subkind,
                ts_ms: Some(rctx.ts),
                turn_id,
                text,
                payload_json,
                ..Default::default()
            },
        )?;
        Ok(())
    }
}
