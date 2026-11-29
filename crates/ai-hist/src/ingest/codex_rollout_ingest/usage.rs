//! Token accounting, inherited baseline verification, and turn-boundary commit logic for Codex rollouts.

use super::*;

impl CodexRolloutCtx<'_> {
    pub(super) fn ingest_token_count(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let info = line.payload.get("info").unwrap_or(&Value::Null);
        record_codex_usage_snapshot(
            self.conn,
            self.session_id,
            line.index,
            line.ts_ms,
            self.turn_id.as_deref(),
            info,
        )?;
        let Some(usage) = info.get("total_token_usage") else {
            return Ok(());
        };
        let closing_span = self.request_span;
        self.request_span += 1;
        let Some(totals) = CodexTokenTotals::from_usage(usage) else {
            self.record_unreadable_snapshot(usage);
            return Ok(());
        };
        self.verify_inherited_baseline(line.payload, totals)?;
        self.apply_token_totals(totals, usage, closing_span)
    }

    fn record_unreadable_snapshot(&mut self, usage: &Value) {
        if let Some(uid) = &self.untokened_assistant_uid {
            self.unreadable_snapshots.push(UnreadableSnapshot {
                uid: uid.clone(),
                generation: self.baseline_generation,
                raw: usage.to_string(),
            });
        }
        if self.prev_totals.is_none() && !self.saw_model_output {
            self.baseline_unknown = true;
        }
    }

    fn verify_inherited_baseline(
        &mut self,
        payload: &Map<String, Value>,
        totals: CodexTokenTotals,
    ) -> Result<()> {
        let (Some(marker_uid), Some(inherited)) =
            (self.inherited_baseline_marker.take(), self.prev_totals)
        else {
            return Ok(());
        };
        let last = payload
            .get("info")
            .and_then(|info| info.get("last_token_usage"))
            .and_then(CodexTokenTotals::from_usage);
        let (kept, basis) = inherited_baseline_verdict(inherited, totals, last);
        if !kept {
            self.prev_totals = None;
        }
        self.conn.execute(
            "UPDATE session_markers SET payload_json = json_set(payload_json, \
               '$.inherited_baseline', ?1, '$.inherited_baseline_basis', ?2) \
             WHERE source = 'codex' AND session_id = ?3 AND marker_uid = ?4 \
               AND json_valid(payload_json)",
            params![
                if kept { "applied" } else { "dropped" },
                basis,
                self.session_id,
                marker_uid
            ],
        )?;
        Ok(())
    }

    fn apply_token_totals(
        &mut self,
        totals: CodexTokenTotals,
        usage: &Value,
        closing_span: u64,
    ) -> Result<()> {
        match self.prev_totals {
            None if !self.saw_model_output => {
                self.prev_totals = Some(totals);
                self.baseline_generation += 1;
                self.span_run_start = self.request_span;
                Ok(())
            }
            None if self.baseline_unknown => {
                self.prev_totals = Some(totals);
                self.baseline_unknown = false;
                self.span_run_start = self.request_span;
                self.baseline_generation += 1;
                Ok(())
            }
            Some(prev) if totals.regressed_from(&prev) || !totals.advanced_from(&prev) => Ok(()),
            _ => {
                let baseline = self.prev_totals.unwrap_or_default();
                let measured = totals.minus(&baseline);
                self.prev_totals = Some(totals);
                if measured.is_some() {
                    self.measured_generations.insert(self.baseline_generation);
                    if closing_span > self.span_run_start {
                        self.span_merges.push((self.span_run_start, closing_span));
                    }
                }
                self.span_run_start = self.request_span;
                self.baseline_generation += 1;
                let next = match measured {
                    Some(delta) => match self.pending_usage.take() {
                        Some(pending) => pending.merged(delta, usage),
                        None => PendingCodexUsage::Delta(delta),
                    },
                    None => PendingCodexUsage::Unusable(usage.to_string()),
                };
                self.usage_pass.attach(
                    self.conn,
                    self.session_id,
                    &mut self.pending_usage,
                    &mut self.untokened_assistant_uid,
                    next,
                )
            }
        }
    }

    pub(super) fn ingest_task_complete(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        if let Some(message) = line
            .payload_str("last_agent_message")
            .filter(|m| !m.trim().is_empty())
        {
            self.outcome.last_assistant_text = Some(message.trim().chars().take(4096).collect());
        }
        resolve_codex_tool_results(
            self.conn,
            self.session_id,
            &mut self.pending_results,
            &mut self.turn_error_signals,
            Settle::TurnComplete,
        )?;
        let usage_settled = self.pending_usage.is_none()
            && self.span_run_start == self.request_span
            && !self.baseline_unknown
            && surviving_refusals(&self.unreadable_snapshots, &self.measured_generations)
                .is_empty();
        if usage_settled {
            self.committed = (
                line.reader_position,
                transcript_cursor::CodexCursorState {
                    next_line_index: self.line_index,
                    model: self.model.clone(),
                    prev_totals: self.prev_totals,
                    request_span: self.request_span,
                    baseline_generation: self.baseline_generation,
                    untokened_assistant_uid: self.untokened_assistant_uid.clone(),
                    tool_results: self.indexer.clone(),
                    turn_id: self.turn_id.clone(),
                    turn_context_digest: self.turn_context_digest.clone(),
                    saw_model_output: self.saw_model_output,
                    previous_human_message: self.human_messages.remembered(),
                    inherited_baseline_marker: self.inherited_baseline_marker.clone(),
                    state_markers: CODEX_STATE_MARKER_GENERATION,
                    fork_replay: CODEX_FORK_REPLAY_GENERATION,
                    record_ts: self.clock.last,
                    record_ts_from_start: true,
                },
            );
        }
        Ok(())
    }

    pub(super) fn merge_request_spans(&self) -> Result<()> {
        for &(from, to) in &self.span_merges {
            for span in (from + 1)..=to {
                self.conn.execute(
                    "UPDATE session_events SET request_span = ?1 \
                     WHERE source = 'codex' AND session_id = ?2 AND request_span = ?3",
                    params![from.to_string(), self.session_id, span.to_string()],
                )?;
            }
        }
        Ok(())
    }
}
