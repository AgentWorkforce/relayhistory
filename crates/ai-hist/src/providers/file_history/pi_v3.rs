//! Pi v3 message envelopes shared by Pi and OMP. Each adapter parses its
//! own header and applies its own complete-file metadata.
use super::{blocks, Keys};
use crate::ingest::{
    insert_session_event, set_tool_call_error, upsert_session_rebuilt, EventRow, RawMessageFacts,
    SessionCatalogRow, ToolResultFacts,
};
use crate::{insert_session_marker, NewSessionMarker};
use anyhow::{Context, Result};
use rusqlite::Connection;
use serde_json::Value;
use std::collections::HashSet;
use std::path::Path;

fn text(content: &Value) -> String {
    if let Some(text) = content.as_str() {
        return text.into();
    }
    content
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|b| b["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

pub(crate) fn first_prompt(entries: &[Value]) -> Option<String> {
    entries
        .iter()
        .filter(|e| e["type"] == "message" && e["message"]["role"] == "user")
        .map(|e| text(&e["message"]["content"]))
        .find(|value| !value.is_empty())
        .map(|value| value.chars().take(4096).collect())
}

pub(crate) struct Writer {
    pub source: &'static str,
    pub code: &'static str,
    pub retire_locator: bool,
    pub preserve_result_blocks: bool,
}

impl Writer {
    pub(crate) fn string<'a>(&self, value: &'a Value, field: &str) -> Result<&'a str> {
        blocks::string(self.code, value, field)
    }

    pub(crate) fn time(&self, value: &Value) -> Result<i64> {
        Ok(
            chrono::DateTime::parse_from_rfc3339(self.string(value, "timestamp")?)
                .with_context(|| format!("{}_INVALID_RECORD: timestamp", self.code))?
                .timestamp_millis(),
        )
    }

    pub(crate) fn check_identity(&self, conn: &Connection, sid: &str, path: &Path) -> Result<()> {
        super::check_identity(conn, self.source, self.code, sid, path)
    }

    /// Parse complete records after any provider-specific preamble. The
    /// adapter validates the header and identifies roles requiring content.
    pub(crate) fn parse(
        &self,
        bytes: &[u8],
        shallow: bool,
        header: impl Fn(&mut Value) -> Result<()>,
        requires_content: impl Fn(&str) -> bool,
    ) -> Result<Vec<Value>> {
        let code = self.code;
        let mut entries = Vec::new();
        let mut ids = HashSet::new();
        for line in bytes.split(|b| *b == b'\n').filter(|s| !s.is_empty()) {
            let mut entry: Value = serde_json::from_slice(line).with_context(|| {
                format!("{code}_INVALID_RECORD: malformed complete JSONL record")
            })?;
            if entries.is_empty() {
                header(&mut entry)?;
                self.string(&entry, "id")?;
                self.string(&entry, "cwd")?;
                self.time(&entry)?;
            } else {
                self.validate_entry(&entry, &mut ids, &requires_content)?;
            }
            entries.push(entry);
            if shallow && entries.len() >= 128 {
                break;
            }
        }
        anyhow::ensure!(!entries.is_empty(), "{code}_INCOMPLETE_HEADER");
        Ok(entries)
    }

    fn validate_entry(
        &self,
        entry: &Value,
        ids: &mut HashSet<String>,
        requires_content: impl Fn(&str) -> bool,
    ) -> Result<()> {
        let code = self.code;
        let kind = self.string(entry, "type")?;
        anyhow::ensure!(kind != "session", "{code}_INVALID_RECORD: duplicate header");
        let id = self.string(entry, "id")?;
        anyhow::ensure!(
            ids.insert(id.into()),
            "{code}_INVALID_RECORD: duplicate entry id"
        );
        anyhow::ensure!(
            entry
                .get("parentId")
                .is_some_and(|p| p.is_null() || p.as_str().is_some()),
            "{code}_INVALID_RECORD: parentId"
        );
        self.time(entry)?;
        if kind == "message" {
            let role = self.string(&entry["message"], "role")?;
            anyhow::ensure!(
                !requires_content(role)
                    || entry["message"]["content"].is_string()
                    || entry["message"]["content"].is_array(),
                "{code}_INVALID_RECORD: message content"
            );
        }
        Ok(())
    }

    pub(crate) fn write(
        &self,
        conn: &Connection,
        entries: &[Value],
        path: &Path,
        complete: bool,
        refresh_metadata: impl FnOnce(&Connection, &str, &Value, &[Value]) -> Result<()>,
    ) -> Result<usize> {
        let header = &entries[0];
        let sid = self.string(header, "id")?;
        self.check_identity(conn, sid, path)?;
        let cwd = header["cwd"].as_str();
        let first = self.time(header)?;
        let mut last = first;
        let mut assistant = None;
        let mut keys = Keys::default();
        let mut inserted = 0;
        self.marker(conn, sid, header, "header", &mut keys)?;
        for entry in &entries[1..] {
            crate::ingest::check_capture_cancelled()?;
            last = last.max(self.time(entry)?);
            if entry["type"] == "message" {
                inserted += self.message(conn, sid, cwd, entry, &mut keys)?;
                if entry["message"]["role"] == "assistant" {
                    let text = text(&entry["message"]["content"]);
                    if !text.trim().is_empty() {
                        assistant = Some(text);
                    }
                }
            } else {
                self.marker(conn, sid, entry, self.string(entry, "id")?, &mut keys)?;
            }
        }

        if complete {
            super::retire(conn, self.source, sid, &keys)?;
            if self.retire_locator {
                super::retire_locator_sessions(conn, self.source, path, Some(sid))?;
            }
        }
        let catalog_writer = if complete {
            upsert_session_rebuilt
        } else {
            crate::ingest::upsert_session
        };
        catalog_writer(
            conn,
            &SessionCatalogRow {
                source: self.source,
                session_id: sid,
                cwd,
                git_branch: None,
                first_ts: first,
                last_ts: last,
                last_assistant_text: complete.then_some(assistant.as_deref()).flatten(),
                raw_path: Some(&path.to_string_lossy()),
            },
        )?;
        if complete {
            refresh_metadata(conn, sid, header, entries)?;
        }
        Ok(inserted)
    }

    fn marker(
        &self,
        conn: &Connection,
        sid: &str,
        entry: &Value,
        id: &str,
        keys: &mut Keys,
    ) -> Result<()> {
        let kind = self.string(entry, "type")?;
        let payload = serde_json::to_string(&crate::ingest::bound_marker_value(entry.clone()))?;
        insert_session_marker(
            conn,
            self.source,
            sid,
            &NewSessionMarker {
                marker_uid: id,
                kind,
                ts_ms: Some(self.time(entry)?),
                parent_id: entry["parentId"].as_str(),
                message_id: Some(id),
                text: entry["summary"].as_str(),
                payload_json: Some(&payload),
                ..Default::default()
            },
        )?;
        keys.markers.insert(id.into());
        Ok(())
    }

    fn message(
        &self,
        conn: &Connection,
        sid: &str,
        cwd: Option<&str>,
        entry: &Value,
        keys: &mut Keys,
    ) -> Result<usize> {
        let msg = &entry["message"];
        let role = self.string(msg, "role")?;
        if !["user", "assistant", "toolResult"].contains(&role) {
            self.marker(conn, sid, entry, self.string(entry, "id")?, keys)?;
            return Ok(0);
        }
        let mid = self.string(entry, "id")?;
        let ts = match msg.get("timestamp") {
            Some(value) => value.as_i64().with_context(|| {
                format!(
                    "{}_INVALID_RECORD: message timestamp must be integer milliseconds",
                    self.code
                )
            })?,
            None => self.time(entry)?,
        };
        let token = (role == "assistant")
            .then(|| msg.get("usage"))
            .flatten()
            .map(serde_json::to_string)
            .transpose()?;
        let base = EventRow {
            source: self.source,
            session_id: sid,
            message_id: mid,
            parent_id: entry["parentId"].as_str(),
            cwd,
            project: cwd,
            ts_ms: ts,
            role: if role == "toolResult" {
                "tool_result"
            } else {
                role
            },
            model: msg["model"].as_str(),
            provider: msg["provider"].as_str(),
            token_json: token.as_deref(),
            raw_kind: Some("message"),
            raw_facts: RawMessageFacts {
                stop_reason: msg["stopReason"].as_str(),
                ..Default::default()
            },
            ..Default::default()
        };
        if role == "toolResult" {
            self.result(conn, &base, msg, keys)?;
        } else {
            blocks::content(
                conn,
                &base,
                &msg["content"],
                keys,
                self.code,
                blocks::Tools::Pi,
                blocks::opaque_block,
            )?;
        }
        if role != "user" {
            return Ok(0);
        }
        blocks::prompt(conn, &base, text(&msg["content"]), keys)
    }

    fn result(
        &self,
        conn: &Connection,
        base: &EventRow<'_>,
        msg: &Value,
        keys: &mut Keys,
    ) -> Result<()> {
        let id = self.string(msg, "toolCallId")?;
        let error = msg["isError"]
            .as_bool()
            .with_context(|| format!("{}_INVALID_RECORD: tool isError", self.code))?;
        if self.preserve_result_blocks {
            for (index, block) in msg["content"].as_array().into_iter().flatten().enumerate() {
                if block["type"] != "text" {
                    blocks::opaque_block(
                        conn,
                        base,
                        block,
                        &format!("{}:{index}", base.message_id),
                        keys,
                    )?;
                }
            }
        }
        let text = text(&msg["content"]);
        let mut facts = ToolResultFacts::from_payload(&msg["content"]);
        facts.tool_use_id = Some(id.into());
        facts.result_status = Some(if error { "errored" } else { "completed" }.into());
        facts.error_signal = error.then(|| "is_error".into());
        let uid = format!("{}:0", base.message_id);
        insert_session_event(
            conn,
            &EventRow {
                event_uid: &uid,
                kind: "tool_result",
                text: Some(&text),
                tool_result_facts: Some(&facts),
                ..*base
            },
        )?;
        set_tool_call_error(conn, self.source, base.session_id, id, error)?;
        keys.results.insert(id.into());
        keys.events.insert(uid);
        Ok(())
    }
}
