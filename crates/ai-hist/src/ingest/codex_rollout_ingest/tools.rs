//! Tool-end events and response_item tool calls/outputs for Codex rollouts.

use super::*;

impl CodexRolloutCtx<'_> {
    pub(super) fn ingest_mcp_tool_call_end(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let Some(call_id) = line.payload_str("call_id").filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        let invocation = line.payload.get("invocation");
        let name = invocation
            .map(|inv| {
                format!(
                    "{}.{}",
                    inv.get("server").and_then(Value::as_str).unwrap_or("mcp"),
                    inv.get("tool").and_then(Value::as_str).unwrap_or("tool"),
                )
            })
            .unwrap_or_else(|| "mcp.tool".to_string());
        let args_json = invocation
            .and_then(|inv| serde_json::to_string(inv).ok())
            .unwrap_or_else(|| "null".to_string());
        let is_error = line
            .payload
            .get("result")
            .and_then(Value::as_object)
            .map(|r| r.contains_key("Err"));
        if is_error == Some(true) {
            self.turn_error_signals
                .insert(call_id.to_string(), tool_result_facts::ERROR_SIGNAL_MCP_ERR);
        }
        insert_tool_call(
            self.conn,
            &ToolCallRef {
                source: "codex",
                session_id: self.session_id,
                message_id: &format!("{}:mcp_tool_call_end", line.index),
                tool_use_id: call_id,
                ts_ms: line.ts_ms,
                ..Default::default()
            },
            &name,
            None,
            &args_json,
            is_error,
        )
    }

    pub(super) fn ingest_web_search_end(&self, line: &CodexLineCtx<'_>) -> Result<()> {
        let Some(call_id) = line.payload_str("call_id").filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        insert_tool_call(
            self.conn,
            &ToolCallRef {
                source: "codex",
                session_id: self.session_id,
                message_id: &format!("{}:web_search_end", line.index),
                tool_use_id: call_id,
                ts_ms: line.ts_ms,
                ..Default::default()
            },
            "web_search",
            line.payload_str("query"),
            "null",
            None,
        )
    }

    pub(super) fn ingest_patch_apply_end(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let Some(call_id) = line.payload_str("call_id").filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        if let Some(success) = line.payload.get("success").and_then(Value::as_bool) {
            set_tool_call_error(self.conn, "codex", self.session_id, call_id, !success)?;
            if !success {
                self.turn_error_signals.insert(
                    call_id.to_string(),
                    tool_result_facts::ERROR_SIGNAL_PATCH_APPLY,
                );
            }
        }
        let Some(changes) = line.payload.get("changes").and_then(Value::as_object) else {
            return Ok(());
        };
        for (file_path, change) in changes {
            let edit_id = format!("{call_id}#{file_path}");
            upsert_file_edit_from_call(
                self.conn,
                &ToolCallRef {
                    source: "codex",
                    session_id: self.session_id,
                    message_id: &format!("{}:patch_apply_end", line.index),
                    tool_use_id: &edit_id,
                    ts_ms: line.ts_ms,
                    git_branch: self.branch,
                    cwd: self.cwd,
                },
                file_path,
                "apply_patch",
            )?;
            let diff = change
                .get("unified_diff")
                .and_then(Value::as_str)
                .unwrap_or("");
            let (added, removed) = count_unified_diff_lines(diff);
            self.conn.execute(
                "UPDATE file_edits SET lines_added = ?, lines_removed = ?, structured_patch_json = ? \
                 WHERE source = 'codex' AND session_id = ? AND tool_use_id = ?",
                params![
                    added,
                    removed,
                    serde_json::to_string(change).ok(),
                    self.session_id,
                    edit_id,
                ],
            )?;
        }
        Ok(())
    }

    pub(super) fn ingest_exec_command_end(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let Some(call_id) = line.payload_str("call_id").filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        let Some(exit_code) = line.payload.get("exit_code").and_then(Value::as_i64) else {
            return Ok(());
        };
        set_tool_call_error(self.conn, "codex", self.session_id, call_id, exit_code != 0)?;
        if exit_code != 0 {
            self.turn_error_signals.insert(
                call_id.to_string(),
                tool_result_facts::ERROR_SIGNAL_EXIT_CODE,
            );
        }
        Ok(())
    }

    pub(super) fn dispatch_response_item(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        match line.payload_type {
            "function_call" | "custom_tool_call" => self.ingest_response_tool_call(line),
            "function_call_output" | "custom_tool_call_output" => {
                self.ingest_response_tool_output(line)
            }
            "reasoning" => {
                self.saw_model_output = true;
                Ok(())
            }
            "message" if line.payload_str("role") == Some("assistant") => {
                self.saw_model_output = true;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn ingest_response_tool_call(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let name = line.payload_str("name").unwrap_or("");
        let call_id = line.payload_str("call_id").unwrap_or("");
        let args = if line.payload_type == "function_call" {
            let raw_args = line.payload_str("arguments").unwrap_or("");
            serde_json::from_str::<Value>(raw_args)
                .unwrap_or_else(|_| json!({ "arguments": raw_args }))
        } else {
            json!({ "input": line.payload_str("input").unwrap_or("") })
        };
        let target = if name == "apply_patch" {
            codex_apply_patch_target(line.payload_str("input").unwrap_or(""))
        } else {
            codex_capture::pick_tool_target(name, &args)
        };
        let uid = format!("{}:{}", line.index, line.payload_type);
        let message_id = line.payload_str("id").unwrap_or(uid.as_str()).to_string();
        let event_text = format_tool_event_text(name, target.as_deref(), &args);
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
                message_id: &message_id,
                ts_ms: line.ts_ms,
                role: "assistant",
                kind: "tool_use",
                text: Some(&event_text),
                model: self.model.as_deref(),
                token_json: token_json.as_deref(),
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
        self.saw_model_output = true;
        if !call_id.is_empty() && !name.is_empty() {
            let args_json = serde_json::to_string(&args).unwrap_or_else(|_| "null".to_string());
            insert_tool_call(
                self.conn,
                &ToolCallRef {
                    source: "codex",
                    session_id: self.session_id,
                    message_id: &message_id,
                    tool_use_id: call_id,
                    ts_ms: line.ts_ms,
                    ..Default::default()
                },
                name,
                target.as_deref(),
                &args_json,
                None,
            )?;
        }
        Ok(())
    }

    fn ingest_response_tool_output(&mut self, line: &CodexLineCtx<'_>) -> Result<()> {
        let output = line.payload.get("output").unwrap_or(&Value::Null);
        let output_text = materialize_codex_output_text(output).unwrap_or_default();
        let uid = format!("{}:{}", line.index, line.payload_type);
        let message_id = line.payload_str("id").unwrap_or(uid.as_str()).to_string();
        let call_id = line.payload_str("call_id").unwrap_or("");
        let (call_index, event_index) = self.indexer.next(call_id);
        let facts = tool_result_facts::codex_output_facts(output, call_id)
            .with_ordering(call_index, event_index);
        insert_session_event(
            self.conn,
            &EventRow {
                source: "codex",
                session_id: self.session_id,
                project: self.cwd,
                cwd: self.cwd,
                git_branch: self.branch,
                message_id: &message_id,
                ts_ms: line.ts_ms,
                role: "tool_result",
                kind: "tool_result",
                text: Some(&output_text),
                event_uid: &uid,
                tool_result_facts: Some(&facts),
                raw_facts: RawMessageFacts {
                    turn_id: self.turn_id.as_deref(),
                    request_span: None,
                    ..RawMessageFacts::default()
                },
                ..EventRow::default()
            },
        )?;
        self.outcome.events += 1;
        if !call_id.is_empty() {
            self.pending_results.push((uid, call_id.to_string()));
        }
        Ok(())
    }
}
