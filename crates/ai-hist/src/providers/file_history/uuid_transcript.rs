//! Cortex and Qoder use UUID-addressed messages and inline tool results.
//! The adapters supply their native timestamp, marker and tool status rules.
use super::{blocks, Keys};
use crate::ingest::{
    insert_session_event, set_tool_call_error, EventRow, RawMessageFacts, ToolResultFacts,
};
use crate::{insert_session_marker, NewSessionMarker};
use anyhow::{Context, Result};
use rusqlite::Connection;
use serde_json::Value;
use std::borrow::Cow;

/// A provider can split injected text from human input. Replay and initial
/// capture must use identical block indexes for stable event identities.
pub(crate) struct UserContent {
    pub content: Value,
    pub controls: Vec<Option<&'static str>>,
    pub prompt: Option<String>,
}

pub(crate) trait Transcript {
    fn user_content(_entry: &Value) -> Option<UserContent> {
        None
    }

    const SOURCE: &'static str;
    const CODE: &'static str;
    fn time(entry: &Value) -> Result<Option<i64>>;
    fn text(content: &Value) -> String;
    fn marker_id(entry: &Value, index: usize) -> Result<Cow<'_, str>>;
    fn result_facts(block: &Value) -> ToolResultFacts;

    fn timestamp_marker(
        _conn: &Connection,
        _base: &EventRow<'_>,
        _entry: &Value,
        _keys: &mut Keys,
    ) -> Result<()> {
        Ok(())
    }
}

pub(crate) struct WrittenRows {
    pub inserted: usize,
    pub last: i64,
    pub assistant: Option<String>,
}

pub(crate) fn write_rows<T: Transcript>(
    conn: &Connection,
    sid: &str,
    cwd: Option<&str>,
    entries: &[Value],
    keys: &mut Keys,
) -> Result<WrittenRows> {
    let first = T::time(&entries[0])?
        .with_context(|| format!("{}_INVALID_RECORD: first timestamp", T::CODE))?;
    let mut last = first;
    let mut assistant = None;
    let mut inserted = 0;
    for (index, entry) in entries.iter().enumerate() {
        crate::ingest::check_capture_cancelled()?;
        if let Some(ts) = T::time(entry)? {
            last = last.max(ts);
        }
        if matches!(entry["type"].as_str(), Some("user" | "assistant")) {
            inserted += message::<T>(conn, sid, cwd, entry, keys)?;
            if entry["type"] == "assistant" {
                let text = T::text(&entry["message"]["content"]);
                if !text.trim().is_empty() {
                    assistant = Some(text);
                }
            }
        } else {
            marker::<T>(conn, sid, entry, &T::marker_id(entry, index)?, keys)?;
        }
    }
    Ok(WrittenRows {
        inserted,
        last,
        assistant,
    })
}

pub(crate) fn reconcile_complete<T: Transcript>(
    conn: &Connection,
    sid: &str,
    entries: &[Value],
    mut replay_message: impl FnMut(&Value) -> Result<()>,
) -> Result<()> {
    let replay =
        super::reconcile_event_order(conn, T::SOURCE, sid, &ordered_events::<T>(entries)?)?;
    for entry in entries {
        if matches!(entry["type"].as_str(), Some("user" | "assistant"))
            && T::time(entry)?.is_some_and(|ts| replay.contains(&ts))
        {
            replay_message(entry)?;
        }
    }
    Ok(())
}

fn ordered_events<T: Transcript>(entries: &[Value]) -> Result<Vec<(i64, String)>> {
    let mut events = Vec::new();
    for entry in entries {
        if !matches!(entry["type"].as_str(), Some("user" | "assistant")) {
            continue;
        }
        let timestamp = T::time(entry)?
            .with_context(|| format!("{}_INVALID_RECORD: message timestamp", T::CODE))?;
        let id = blocks::string(T::CODE, entry, "uuid")?;
        let user = T::user_content(entry);
        let content = user
            .as_ref()
            .map_or(&entry["message"]["content"], |u| &u.content);
        let blocks = content.as_array();
        if let Some(blocks) = blocks {
            if blocks.is_empty() {
                events.push((timestamp, format!("{id}:0")));
            }
            for (index, block) in blocks.iter().enumerate() {
                if matches!(
                    block["type"].as_str(),
                    Some("text" | "thinking" | "tool_use" | "tool_result")
                ) {
                    events.push((timestamp, format!("{id}:{index}")));
                }
            }
        } else {
            events.push((timestamp, format!("{id}:0")));
        }
    }
    Ok(events)
}

fn marker<T: Transcript>(
    conn: &Connection,
    sid: &str,
    entry: &Value,
    id: &str,
    keys: &mut Keys,
) -> Result<()> {
    let kind = blocks::string(T::CODE, entry, "type")?;
    let payload = serde_json::to_string(&crate::ingest::bound_marker_value(entry.clone()))?;
    insert_session_marker(
        conn,
        T::SOURCE,
        sid,
        &NewSessionMarker {
            marker_uid: id,
            kind,
            ts_ms: T::time(entry)?,
            parent_id: entry["parentUuid"].as_str(),
            message_id: entry["uuid"].as_str(),
            text: entry["summary"]
                .as_str()
                .or_else(|| entry["customTitle"].as_str()),
            payload_json: Some(&payload),
            ..Default::default()
        },
    )?;
    keys.markers.insert(id.into());
    Ok(())
}

pub(crate) fn message<T: Transcript>(
    conn: &Connection,
    sid: &str,
    cwd: Option<&str>,
    entry: &Value,
    keys: &mut Keys,
) -> Result<usize> {
    let msg = &entry["message"];
    let role = blocks::string(T::CODE, msg, "role")?;
    if !["user", "assistant"].contains(&role) {
        return Ok(0);
    }
    let mid = blocks::string(T::CODE, entry, "uuid")?;
    let ts = T::time(entry)?
        .with_context(|| format!("{}_INVALID_RECORD: message timestamp", T::CODE))?;
    let base = EventRow {
        source: T::SOURCE,
        session_id: sid,
        message_id: mid,
        parent_id: entry["parentUuid"].as_str(),
        cwd,
        project: cwd,
        ts_ms: ts,
        role,
        model: msg["model"].as_str(),
        provider: msg["provider"].as_str(),
        token_json: None,
        raw_kind: Some(role),
        raw_facts: RawMessageFacts {
            stop_reason: msg["stopReason"].as_str(),
            ..Default::default()
        },
        ..Default::default()
    };
    T::timestamp_marker(conn, &base, entry, keys)?;
    let user = T::user_content(entry);
    let content = user.as_ref().map_or(&msg["content"], |u| &u.content);
    let controls = user.as_ref().map_or(&[][..], |u| u.controls.as_slice());
    blocks::content(
        conn,
        &base,
        content,
        keys,
        T::CODE,
        blocks::Tools::Anthropic(controls),
        result::<T>,
    )?;
    if role != "user"
        || msg["content"]
            .as_array()
            .is_some_and(|a| a.iter().any(|b| b["type"] == "tool_result"))
    {
        return Ok(0);
    }
    let prompt = match user {
        Some(u) => u.prompt.unwrap_or_default(),
        None => T::text(content),
    };
    blocks::prompt(conn, &base, prompt, keys)
}

fn result<T: Transcript>(
    conn: &Connection,
    base: &EventRow<'_>,
    block: &Value,
    uid: &str,
    keys: &mut Keys,
) -> Result<()> {
    let id = blocks::string(T::CODE, block, "tool_use_id")?;
    let text = T::text(&block["content"]);
    let facts = T::result_facts(block);
    let error = block["is_error"].as_bool();
    insert_session_event(
        conn,
        &EventRow {
            event_uid: uid,
            kind: "tool_result",
            role: "tool_result",
            text: Some(&text),
            tool_result_facts: Some(&facts),
            ..*base
        },
    )?;
    if let Some(error) = error {
        set_tool_call_error(conn, T::SOURCE, base.session_id, id, error)?;
    } else {
        conn.execute(
            "UPDATE tool_calls SET is_error=NULL WHERE source=?3 AND session_id=?1 AND tool_use_id=?2 AND location='local' AND is_error IS NOT NULL",
            rusqlite::params![base.session_id, id, T::SOURCE],
        )?;
    }
    keys.results.insert(id.into());
    keys.events.insert(uid.into());
    Ok(())
}
