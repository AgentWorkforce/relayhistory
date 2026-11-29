//! Cursor JSONL transcript ingestion.

use super::*;

struct CursorIngestCtx<'a> {
    conn: &'a Connection,
    session_id: &'a str,
    project: Option<&'a str>,
    mtime_ms: i64,
    history_from_offset: u64,
    stored_ts: HashMap<u64, i64>,
    turn_ts: Option<i64>,
    tool_results: tool_result_facts::ToolResultIndexer,
    outcome: CursorTranscriptOutcome,
}

struct CursorRecordMeta<'a> {
    record_offset: u64,
    role: &'a str,
    model: Option<&'a str>,
    token_json: Option<String>,
    ts_ms: i64,
    message_id: String,
}

/// Index a Cursor transcript from byte zero up to `index_through`.
///
/// Cursor transcripts are rewritten or appended in place and carry no stable
/// timestamps on untimed builds. Callers that resume mid-file pass the offset
/// they had already committed in `history_from_offset`, and only records at or
/// after it become history. Callers that rebuild the session's history first
/// pass `0`.
pub(crate) fn ingest_cursor_transcript<'a>(
    conn: &Connection,
    records: impl Into<cursor_store::Records<'a>>,
    session_id: &str,
    project: Option<&str>,
    mtime_ms: i64,
    history_from_offset: u64,
    index_through: u64,
) -> Result<CursorTranscriptOutcome> {
    // An unreadable transcript is a failure, not an empty one. Swallowing the
    // error here would index the session as having no records at all — after
    // the caller has already deleted the rows it is about to rebuild — and
    // then let the byte checkpoint advance over content nobody read. The
    // error propagates so the whole transaction, including the checkpoint
    // update, rolls back and the next sync retries the same offset.
    let text = records.into().text()?;
    // This walk emits records from byte zero; history_from_offset only
    // limits prompts. A bounded prefix or incomplete tail discards capture.
    let order = native_order::begin(conn, "cursor", Some(session_id))?;
    // One query for the session, keyed by record offset. The per-record
    // `substr(event_uid, …)` lookup cannot use the uid index, so an advanced
    // sync of a long untimed transcript would otherwise scan events once per
    // old record.
    let stored_ts = if history_from_offset > 0 {
        cursor::stored_record_timestamps(conn, session_id)?
    } else {
        HashMap::new()
    };
    let mut ctx = CursorIngestCtx {
        conn,
        session_id,
        project,
        mtime_ms,
        history_from_offset,
        stored_ts,
        turn_ts: None,
        tool_results: tool_result_facts::ToolResultIndexer::default(),
        outcome: CursorTranscriptOutcome::default(),
    };
    let mut offset: u64 = 0;
    // Only complete records are indexed, matching `CompleteJsonlReader` and
    // `complete_jsonl_records`. A transcript Cursor is mid-write has a partial
    // final line; indexing it would publish a truncated prompt that the next
    // read replaces at a different byte offset, leaving both.
    for line in text
        .split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
    {
        check_capture_cancelled()?;
        let record_offset = offset;
        offset += line.len() as u64;
        // Cursor can append between the byte scan and this read. Those bytes
        // are past the checkpoint the scan committed, so indexing them would
        // publish evidence the next sync reads again from the checkpoint —
        // and an untimed prompt re-read after the mtime moved is a duplicate,
        // not an upsert. Stop at what was actually scanned; the append is
        // picked up by the next sync, from the offset that still points at it.
        if offset > index_through {
            break;
        }
        ctx.ingest_line(line.trim_end_matches(['\n', '\r']), record_offset)?;
    }
    ctx.outcome.consumed_through = offset;
    cursor::finish_native_order(order, &text, index_through)?;
    Ok(ctx.outcome)
}

impl CursorIngestCtx<'_> {
    fn ingest_line(&mut self, line: &str, record_offset: u64) -> Result<()> {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return Ok(());
        };
        let Some(obj) = value.as_object() else {
            return Ok(());
        };
        let Some(role) = cursor::record_role(obj) else {
            return Ok(());
        };
        let blocks = cursor::record_blocks(obj);
        if blocks.is_empty() {
            return Ok(());
        }
        self.outcome.records += 1;
        let message = obj.get("message").and_then(Value::as_object);
        let model = message.and_then(|m| m.get("model")).and_then(Value::as_str);
        self.record_model(model);
        let token_json = message
            .and_then(|m| m.get("usage"))
            .filter(|usage| !usage.is_null())
            .and_then(|usage| serde_json::to_string(usage).ok());
        let (ts_ms, ts_is_guessed) = self.resolve_timestamp(obj, role, &blocks, record_offset);
        let message_id = message
            .and_then(|m| m.get("id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("cursor:{record_offset}"));

        let meta = CursorRecordMeta {
            record_offset,
            role,
            model,
            token_json,
            ts_ms,
            message_id,
        };
        // The window is taken after the blocks, from records that actually
        // stored something, and never from a guessed stamp.
        let mut emitted_evidence = false;
        for (block_index, block) in blocks.iter().enumerate() {
            if self.ingest_block(&meta, block_index, block)? {
                emitted_evidence = true;
            }
        }
        self.maybe_insert_turn_prompt(role, &blocks, record_offset, ts_ms)?;
        self.outcome
            .observe_activity(emitted_evidence, ts_is_guessed, ts_ms);
        Ok(())
    }

    fn record_model(&mut self, model: Option<&str>) {
        if let Some(model) = model.filter(|model| !model.is_empty()) {
            if !self.outcome.models.iter().any(|seen| seen == model) {
                self.outcome.models.push(model.to_string());
            }
        }
    }

    fn resolve_timestamp(
        &mut self,
        obj: &Map<String, Value>,
        role: &str,
        blocks: &[Value],
        record_offset: u64,
    ) -> (i64, bool) {
        // A build that does write a record timestamp is believed over the
        // injected tag; none observed so far does.
        let record_ts = obj
            .get("timestamp")
            .and_then(|v| v.as_str().and_then(parse_iso_ms).or_else(|| v.as_i64()))
            // A record `timestamp` is a provider field and is believed
            // whatever the role; the injected tag is a clock only in a human
            // turn's own text. See `cursor::injected_turn_time`.
            .or_else(|| cursor::injected_turn_time(Some(role), blocks));
        // A *human* turn opens a new one, so it replaces the inherited time —
        // including with `None`. Assistant records, and user records that are
        // not human turns (e.g. tool_result-only), move the time only when they
        // carry one of their own.
        let opens_human_turn = role == "user"
            && blocks
                .iter()
                .any(|block| block.get("type").and_then(Value::as_str) == Some("text"));
        if opens_human_turn || record_ts.is_some() {
            self.turn_ts = record_ts;
        }
        if let Some(ts) = self.turn_ts {
            return (ts, false);
        }
        self.outcome.used_mtime_fallback = true;
        // A record this pass is only re-reading keeps the stamp it already has;
        // only records at or past the resumed offset take the current mtime.
        if record_offset < self.history_from_offset {
            match self.stored_ts.get(&record_offset).copied() {
                Some(stored) => (stored, false),
                None => (self.mtime_ms, true),
            }
        } else {
            (self.mtime_ms, false)
        }
    }

    fn ingest_block(
        &mut self,
        meta: &CursorRecordMeta<'_>,
        block_index: usize,
        block: &Value,
    ) -> Result<bool> {
        let block_type = block.get("type").and_then(Value::as_str).unwrap_or("");
        let event_uid = format!("{}:{block_index}", meta.record_offset);
        match block_type {
            "text" => self.ingest_text_block(meta, block, &event_uid),
            "thinking" | "reasoning" => self.ingest_thinking_block(meta, block, &event_uid),
            "tool_use" | "tool_call" => {
                self.ingest_tool_use_block(meta, block_index, block, &event_uid)
            }
            "tool_result" => self.ingest_tool_result_block(meta, block, &event_uid),
            // `turn_ended` closes a turn; it is a marker, not an event, and
            // there is no `session_events.kind` that it honestly is.
            _ => Ok(false),
        }
    }

    fn ingest_text_block(
        &mut self,
        meta: &CursorRecordMeta<'_>,
        block: &Value,
        event_uid: &str,
    ) -> Result<bool> {
        let Some(raw) = block.get("text").and_then(Value::as_str) else {
            return Ok(false);
        };
        let is_user = meta.role == "user";
        let text = if is_user {
            cursor::unwrap_user_text(raw)
        } else {
            raw.trim().to_string()
        };
        if text.is_empty() {
            return Ok(false);
        }
        if !is_user {
            // Same 4096-character cap discovery writes.
            self.outcome.last_assistant_text = Some(crate::discover::excerpt(&text));
        }
        insert_session_event(
            self.conn,
            &EventRow {
                source: "cursor",
                session_id: self.session_id,
                project: self.project,
                cwd: self.project,
                message_id: &meta.message_id,
                ts_ms: meta.ts_ms,
                role: if is_user { "user" } else { "assistant" },
                kind: "text",
                text: Some(&text),
                model: meta.model,
                token_json: meta.token_json.as_deref(),
                // Cursor records no request identity on this path.
                identity: RequestIdentity::none(),
                event_uid,
                ..EventRow::default()
            },
        )?;
        Ok(true)
    }

    fn ingest_thinking_block(
        &mut self,
        meta: &CursorRecordMeta<'_>,
        block: &Value,
        event_uid: &str,
    ) -> Result<bool> {
        let thinking = block
            .get("thinking")
            .or_else(|| block.get("text"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty());
        let Some(thinking) = thinking else {
            return Ok(false);
        };
        insert_session_event(
            self.conn,
            &EventRow {
                source: "cursor",
                session_id: self.session_id,
                project: self.project,
                cwd: self.project,
                message_id: &meta.message_id,
                ts_ms: meta.ts_ms,
                role: "assistant",
                kind: "thinking",
                text: Some(thinking),
                model: meta.model,
                token_json: meta.token_json.as_deref(),
                event_uid,
                ..EventRow::default()
            },
        )?;
        Ok(true)
    }

    fn ingest_tool_use_block(
        &mut self,
        meta: &CursorRecordMeta<'_>,
        block_index: usize,
        block: &Value,
        event_uid: &str,
    ) -> Result<bool> {
        let name = block
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if name.is_empty() {
            return Ok(false);
        }
        let args = block
            .get("input")
            .or_else(|| block.get("args"))
            .unwrap_or(&Value::Null);
        let target = cursor::pick_tool_target(&name, args);
        // Cursor writes no `id` on a tool_use block, so the call is addressed
        // by where it sits in the file. A build that does write one is
        // preferred, because it also links a tool_result.
        let tool_use_id = block
            .get("id")
            .or_else(|| block.get("tool_use_id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("cursor:{}:{block_index}", meta.record_offset));
        if cursor::is_subagent_tool(&name) {
            self.outcome.subagent_calls += 1;
        }
        insert_session_event(
            self.conn,
            &EventRow {
                source: "cursor",
                session_id: self.session_id,
                project: self.project,
                cwd: self.project,
                message_id: &meta.message_id,
                ts_ms: meta.ts_ms,
                role: "assistant",
                kind: "tool_use",
                text: Some(&format_tool_event_text(&name, target.as_deref(), args)),
                model: meta.model,
                token_json: meta.token_json.as_deref(),
                // Cursor records no request identity on this path.
                identity: RequestIdentity::none(),
                event_uid,
                ..EventRow::default()
            },
        )?;
        let call = ToolCallRef {
            source: "cursor",
            session_id: self.session_id,
            message_id: &meta.message_id,
            tool_use_id: &tool_use_id,
            ts_ms: meta.ts_ms,
            git_branch: None,
            cwd: self.project,
        };
        insert_tool_call(
            self.conn,
            &call,
            &name,
            target.as_deref(),
            &serde_json::to_string(args).unwrap_or_else(|_| "null".to_string()),
            None,
        )?;
        if cursor::is_file_edit_tool(&name) {
            self.record_cursor_file_edits(&call, &tool_use_id, &name, target.as_deref(), args)?;
        }
        Ok(true)
    }

    fn record_cursor_file_edits(
        &self,
        call: &ToolCallRef<'_>,
        tool_use_id: &str,
        name: &str,
        target: Option<&str>,
        args: &Value,
    ) -> Result<()> {
        // One `ApplyPatch` call routinely rewrites several files. `file_edits`
        // keys on `tool_use_id`, so each path gets its own scoped id and its
        // own slice of the patch — the same shape the Codex `patch_apply_end`
        // path uses.
        let patched = cursor::patch_text(args)
            .map(cursor::split_patch_files)
            .unwrap_or_default();
        if patched.is_empty() {
            // A non-patch edit tool (Write, StrReplace) names exactly one file
            // and carries no diff, so its edit keeps the unscoped call id and
            // no line counts are invented for it.
            if let Some(file_path) = target {
                upsert_file_edit_from_call(self.conn, call, file_path, name)?;
            }
            return Ok(());
        }
        for file in &patched {
            let edit_id = format!("{tool_use_id}#{}", file.path);
            let edit = ToolCallRef {
                tool_use_id: &edit_id,
                ..*call
            };
            upsert_file_edit_from_call(self.conn, &edit, &file.path, name)?;
            // Line counts come from this file's own slice of the patch,
            // through the same counter the Claude edits use.
            update_file_edit_from_tool_result(
                self.conn,
                &edit,
                &json!({ "structuredPatch": file.patch }),
            )?;
        }
        Ok(())
    }

    fn ingest_tool_result_block(
        &mut self,
        meta: &CursorRecordMeta<'_>,
        block: &Value,
        event_uid: &str,
    ) -> Result<bool> {
        let tool_use_id = block
            .get("tool_use_id")
            .or_else(|| block.get("toolUseId"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let content = block.get("content").unwrap_or(&Value::Null);
        // Measured over the raw block before the text column is materialized,
        // like Claude's; the walk always starts at offset 0, so the indexes are
        // the same on every pass.
        let (call_index, event_index) = self.tool_results.next(&tool_use_id);
        let facts = tool_result_facts::cursor_tool_result_facts(block)
            .with_ordering(call_index, event_index);
        insert_session_event(
            self.conn,
            &EventRow {
                source: "cursor",
                session_id: self.session_id,
                project: self.project,
                cwd: self.project,
                message_id: &meta.message_id,
                ts_ms: meta.ts_ms,
                role: "tool_result",
                kind: "tool_result",
                text: materialize_tool_result_text(content).as_deref(),
                model: meta.model,
                token_json: meta.token_json.as_deref(),
                // Cursor records no request identity on this path.
                identity: RequestIdentity::none(),
                event_uid,
                tool_result_facts: Some(&facts),
                ..EventRow::default()
            },
        )?;
        if !tool_use_id.is_empty() {
            if let Some(is_error) = block.get("is_error").and_then(Value::as_bool) {
                set_tool_call_error(self.conn, "cursor", self.session_id, &tool_use_id, is_error)?;
            }
            if let Some(result) = find_tool_use_result(block) {
                update_file_edit_from_tool_result(
                    self.conn,
                    &ToolCallRef {
                        source: "cursor",
                        session_id: self.session_id,
                        message_id: &meta.message_id,
                        tool_use_id: &tool_use_id,
                        ts_ms: meta.ts_ms,
                        git_branch: None,
                        cwd: self.project,
                    },
                    result,
                )?;
            }
        }
        Ok(true)
    }

    fn maybe_insert_turn_prompt(
        &mut self,
        role: &str,
        blocks: &[Value],
        record_offset: u64,
        ts_ms: i64,
    ) -> Result<()> {
        // One row for the turn, after the blocks, so the prompt carries
        // everything the person wrote in it. `cursor::human_turn_prompt` is the
        // same function the catalog's `first_prompt` goes through, so the two
        // cannot drift. Records before the offset this read resumed from are
        // already in `history` under a timestamp this pass must not restate.
        let turn_prompt = (role == "user")
            .then(|| cursor::human_turn_prompt(blocks))
            .flatten();
        if let Some(prompt) = turn_prompt.filter(|_| record_offset >= self.history_from_offset) {
            self.outcome.prompts_inserted += insert_history(
                self.conn,
                &HistoryEntry {
                    event_uid: None,
                    id: 0,
                    source: "cursor".into(),
                    session_id: Some(self.session_id.to_string()),
                    project: self.project.map(str::to_string),
                    prompt_hash: Some(prompt_hash(&prompt)),
                    prompt,
                    timestamp_ms: ts_ms,
                },
            )?;
        }
        Ok(())
    }
}
