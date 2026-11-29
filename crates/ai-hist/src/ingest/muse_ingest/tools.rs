//! Muse tool-call, tool-result, and catalog persistence helpers.

use super::*;

impl<'a> MuseIngestCtx<'a> {
    pub(super) fn ingest_tool_calls(
        &mut self,
        rctx: &MuseRecordCtx<'_>,
        message_id: Option<&str>,
        response_id: Option<&str>,
        calls: &[muse::MuseToolCall],
    ) -> Result<()> {
        let message_id = message_id.unwrap_or(&rctx.record_uid);
        let step = self.step_of(rctx.idx);
        let row_model = step
            .as_ref()
            .and_then(|step| step.model)
            .or(self.model.as_deref());
        let finish_reason = step.as_ref().and_then(|step| step.finish_reason);
        // One request, several calls: its usage is stored once, on the first
        // call's row.
        let mut step_usage = step.as_ref().and_then(|step| step.token_json.clone());
        for call in calls {
            let token_json = step_usage.take();
            let target = muse::pick_tool_target(&call.name, &call.arguments);
            let uid = format!("tool:{}", call.call_id);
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
                    kind: "tool_use",
                    text: Some(&format_tool_event_text(
                        &call.name,
                        target.as_deref(),
                        &call.arguments,
                    )),
                    model: row_model,
                    token_json: token_json.as_deref(),
                    identity: RequestIdentity {
                        request_id: response_id,
                        provider_message_id: Some(message_id),
                    },
                    event_uid: &uid,
                    raw_facts: RawMessageFacts {
                        request_id: response_id,
                        stop_reason: finish_reason,
                        ..rctx.facts
                    },
                    ..EventRow::default()
                },
            )?;
            self.outcome.events += 1;
            let call_ref = ToolCallRef {
                source: MUSE_SOURCE,
                session_id: self.sid,
                message_id,
                tool_use_id: &call.call_id,
                ts_ms: rctx.ts,
                git_branch: None,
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
            if muse::is_subagent_tool(&call.name) {
                self.outcome.subagent_calls += 1;
            }
            if muse::is_file_edit_tool(&call.name) {
                if let Some(path) = target.as_deref() {
                    upsert_file_edit_from_call(self.conn, &call_ref, path, &call.name)?;
                    self.outcome.file_edits += 1;
                }
            }
        }
        Ok(())
    }

    pub(super) fn ingest_tool_results(
        &mut self,
        rctx: &MuseRecordCtx<'_>,
        batch: &[muse::MuseToolResult],
    ) -> Result<()> {
        for result in batch {
            self.answered.insert(result.call_id.clone());
            let text = result.text.as_deref();
            let mut result_facts = tool_result_facts::muse_tool_result_facts(
                text,
                &result.call_id,
                self.tool_names.get(result.call_id.as_str()).copied(),
                self.outcomes.get(result.call_id.as_str()).copied(),
            );
            if result_facts.result_status.as_deref() == Some(tool_result_facts::STATUS_UNKNOWN) {
                self.outcome.results_without_outcome += 1;
            }
            let (call_index, event_index) = self.results.next(&result.call_id);
            result_facts = result_facts.with_ordering(call_index, event_index);
            let uid = format!("result:{}", result.call_id);
            insert_session_event(
                self.conn,
                &EventRow {
                    source: MUSE_SOURCE,
                    session_id: self.sid,
                    project: self.project,
                    cwd: self.project,
                    message_id: &uid,
                    ts_ms: rctx.ts,
                    role: "tool_result",
                    kind: "tool_result",
                    text,
                    event_uid: &uid,
                    tool_result_facts: Some(&result_facts),
                    raw_facts: rctx.facts,
                    ..EventRow::default()
                },
            )?;
            self.outcome.events += 1;
            match result_facts.result_status.as_deref() {
                Some(tool_result_facts::STATUS_ERRORED)
                | Some(tool_result_facts::STATUS_CANCELLED) => {
                    set_tool_call_error(self.conn, MUSE_SOURCE, self.sid, &result.call_id, true)?
                }
                Some(tool_result_facts::STATUS_COMPLETED) => {
                    set_tool_call_error(self.conn, MUSE_SOURCE, self.sid, &result.call_id, false)?
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) fn apply_unanswered_outcomes(&self) -> Result<()> {
        // A call can end without a result record — cancelled, or failed before
        // producing output. Its outcome is still Muse's word on how it ended,
        // so it sets the call's status; a call that has a result was settled
        // above, where the result's own evidence (a `bash` exit code) is
        // weighed too.
        for (call_id, (status, _)) in &self.outcomes {
            if self.answered.contains(*call_id) {
                continue;
            }
            let failed = match *status {
                "completed" => false,
                "failed" | "cancelled" | "canceled" | "skipped" => true,
                _ => continue,
            };
            set_tool_call_error(self.conn, MUSE_SOURCE, self.sid, call_id, failed)?;
        }
        Ok(())
    }

    pub(super) fn upsert_catalog(&self, raw_path: &str) -> Result<()> {
        let first_ts = self.transcript.first_ts().unwrap_or_default();
        let last_ts = self.transcript.last_ts().unwrap_or(first_ts);
        upsert_session(
            self.conn,
            &SessionCatalogRow {
                session_id: self.sid,
                source: MUSE_SOURCE,
                cwd: self.project,
                git_branch: None,
                first_ts,
                last_ts,
                last_assistant_text: self.last_assistant_text.as_deref(),
                raw_path: Some(raw_path),
            },
        )?;
        // `upsert_session` merges, which suits an append-only log read in
        // pieces. This read is the whole transcript, so the fields it owns are
        // assigned from it, empty values included. A subagent has no typed
        // prompt to own, so its read leaves `first_prompt` as it is.
        let models = self.transcript.models();
        self.conn.execute(
            "UPDATE sessions SET first_activity_ms = ?, last_activity_ms = ?, \
             last_assistant_text = ?, models_json = ?, \
             first_prompt = CASE WHEN ? THEN ? ELSE first_prompt END, \
             agent_version = COALESCE(?, agent_version) \
             WHERE source = 'muse' AND session_id = ?",
            params![
                first_ts,
                last_ts,
                self.last_assistant_text.as_deref(),
                (!models.is_empty()).then(|| serde_json::to_string(&models).unwrap_or_default()),
                self.role == MuseRole::Session,
                self.first_prompt.as_deref(),
                self.version,
                self.sid,
            ],
        )?;
        Ok(())
    }
}
