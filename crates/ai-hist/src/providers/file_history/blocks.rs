//! Common block and prompt writes. The envelope carries the native identity
//! and usage. Only the tool vocabulary and handling of inline results vary.
use super::Keys;
use crate::ingest::{
    insert_session_event, insert_tool_call, EventRow, ToolCallRef, ToolResultFacts,
};
use crate::{insert_history, insert_session_marker, HistoryEntry, NewSessionMarker};
use anyhow::{Context, Result};
use rusqlite::Connection;
use serde_json::Value;

pub(in crate::ingest::providers) fn string<'a>(
    code: &str,
    value: &'a Value,
    field: &str,
) -> Result<&'a str> {
    value[field]
        .as_str()
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .with_context(|| format!("{code}_INVALID_RECORD: missing/invalid {field}"))
}

pub(super) fn prompt(
    conn: &Connection,
    base: &EventRow<'_>,
    text: String,
    keys: &mut Keys,
) -> Result<usize> {
    if text.is_empty() {
        return Ok(0);
    }
    let hash = crate::prompt_hash(&text);
    keys.prompts.insert(format!("{}:{hash}", base.ts_ms));
    insert_history(
        conn,
        &HistoryEntry {
            event_uid: None,
            id: 0,
            source: base.source.into(),
            session_id: Some(base.session_id.into()),
            project: base.cwd.map(str::to_owned),
            prompt: text,
            prompt_hash: Some(hash),
            timestamp_ms: base.ts_ms,
        },
    )
}

pub(super) enum Tools<'a> {
    Pi,
    Anthropic(&'a [Option<&'static str>]),
}

pub(super) fn content(
    conn: &Connection,
    base: &EventRow<'_>,
    value: &Value,
    keys: &mut Keys,
    code: &str,
    tools: Tools,
    result: impl Fn(&Connection, &EventRow<'_>, &Value, &str, &mut Keys) -> Result<()>,
) -> Result<()> {
    // A scalar is a single text block. Borrow arrays directly, including
    // opaque payloads and large tool arguments.
    let scalar;
    let blocks = if let Some(blocks) = value.as_array() {
        blocks.as_slice()
    } else {
        scalar = serde_json::json!({"type":"text", "text":value});
        std::slice::from_ref(&scalar)
    };
    for (index, block) in blocks.iter().enumerate() {
        let uid = format!("{}:{index}", base.message_id);
        let kind = block["type"].as_str().unwrap_or("unknown");
        let serialized;
        let (kind, text, tool_use_id) = match (&tools, kind) {
            (_, "text") => ("text", block["text"].as_str(), None),
            (_, "thinking") => ("thinking", block["thinking"].as_str(), None),
            (Tools::Pi, "toolCall") | (Tools::Anthropic(_), "tool_use") => {
                let id = call(conn, base, block, keys, code, &tools)?;
                serialized = serde_json::to_string(block)?;
                ("tool_use", Some(serialized.as_str()), Some(id))
            }
            (Tools::Anthropic(_), "tool_result") => {
                result(conn, base, block, &uid, keys)?;
                continue;
            }
            _ => {
                opaque_block(conn, base, block, &uid, keys)?;
                continue;
            }
        };
        let mut raw_facts = base.raw_facts;
        if let Tools::Anthropic(controls) = &tools {
            if let Some(kind) = controls.get(index) {
                raw_facts.control_kind = *kind;
            }
        }
        let facts = ToolResultFacts {
            tool_use_id,
            ..Default::default()
        };
        insert_session_event(
            conn,
            &EventRow {
                raw_facts,
                event_uid: &uid,
                kind,
                tool_result_facts: Some(&facts),
                text,
                ..*base
            },
        )?;
        keys.events.insert(uid);
    }
    // Empty assistant responses can still contain measured usage.
    if blocks.is_empty() {
        let uid = format!("{}:0", base.message_id);
        insert_session_event(
            conn,
            &EventRow {
                event_uid: &uid,
                kind: "text",
                ..*base
            },
        )?;
        keys.events.insert(uid);
    }
    Ok(())
}

pub(super) fn opaque_block(
    conn: &Connection,
    base: &EventRow<'_>,
    block: &Value,
    uid: &str,
    keys: &mut Keys,
) -> Result<()> {
    let payload = serde_json::to_string(&crate::ingest::bound_marker_value(block.clone()))?;
    insert_session_marker(
        conn,
        base.source,
        base.session_id,
        &NewSessionMarker {
            marker_uid: uid,
            kind: "unknown",
            subkind: block["type"].as_str(),
            ts_ms: Some(base.ts_ms),
            message_id: Some(base.message_id),
            parent_id: base.parent_id,
            payload_json: Some(&payload),
            ..Default::default()
        },
    )?;
    keys.markers.insert(uid.into());
    Ok(())
}

fn call(
    conn: &Connection,
    base: &EventRow<'_>,
    block: &Value,
    keys: &mut Keys,
    code: &str,
    tools: &Tools,
) -> Result<String> {
    let id = string(code, block, "id")?;
    let name = string(code, block, "name")?;
    let (arguments, path) = match tools {
        Tools::Pi => (&block["arguments"], "path"),
        Tools::Anthropic(_) => (&block["input"], "file_path"),
    };
    let args = serde_json::to_string(arguments)?;
    insert_tool_call(
        conn,
        &ToolCallRef {
            source: base.source,
            session_id: base.session_id,
            message_id: base.message_id,
            tool_use_id: id,
            ts_ms: base.ts_ms,
            cwd: base.cwd,
            ..Default::default()
        },
        name,
        arguments[path].as_str(),
        &args,
        None,
    )?;
    keys.tools.insert(id.into());
    Ok(id.to_owned())
}
