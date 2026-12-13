use super::*;
use crate::ingest::{insert_session_event, EventRow};
use crate::ingest::{upsert_session_rebuilt, SessionCatalogRow, ToolResultFacts};
use crate::providers::file_history::{
    self,
    uuid_transcript::{self, Transcript, WrittenRows},
    Keys,
};
use crate::providers::shared_evidence::Snapshot;
use crate::{insert_session_marker, NewSessionMarker};
use std::borrow::Cow;
struct Cortex;
impl Transcript for Cortex {
    const SOURCE: &'static str = ID;
    const CODE: &'static str = "CORTEX";
    fn time(entry: &Value) -> Result<Option<i64>> {
        format::time(entry)
    }

    fn text(content: &Value) -> String {
        format::text(content)
    }

    fn marker_id(entry: &Value, _index: usize) -> Result<Cow<'_, str>> {
        Ok(Cow::Borrowed(format::string(entry, "uuid")?))
    }

    fn result_facts(block: &Value) -> ToolResultFacts {
        result_facts(block)
    }

    fn timestamp_marker(
        conn: &Connection,
        base: &EventRow<'_>,
        entry: &Value,
        keys: &mut Keys,
    ) -> Result<()> {
        let mid = base.message_id;
        let ts = base.ts_ms;
        let sid = base.session_id;
        if let Some(origin) = entry["timestamp_origin"]
            .as_str()
            .filter(|o| *o != "native")
        {
            let uid = format!("{mid}:timestamp_inferred");
            let payload = serde_json::to_string(
                &serde_json::json!({"native_message_id":mid,"native_timestamp":null,"inferred_from":origin,"effective_timestamp_ms":ts}),
            )?;
            insert_session_marker(
                conn,
                ID,
                sid,
                &NewSessionMarker {
                    marker_uid: &uid,
                    kind: "timestamp_inferred",
                    ts_ms: Some(ts),
                    message_id: Some(mid),
                    payload_json: Some(&payload),
                    ..Default::default()
                },
            )?;
            keys.markers.insert(uid);
        }
        Ok(())
    }
}

pub(super) fn check_identity(conn: &Connection, sid: &str, path: &Path) -> Result<()> {
    file_history::check_identity(conn, ID, "CORTEX", sid, path)
}

pub(super) fn write(conn: &Connection, payload: &Value, path: &Path) -> Result<usize> {
    anyhow::ensure!(
        payload["tail"].as_array().is_some_and(Vec::is_empty),
        "CORTEX_PARTIAL_TAIL: incomplete final record; prior evidence retained"
    );
    let entries = payload["entries"]
        .as_array()
        .context("Cortex entries missing")?;
    let meta = &payload["metadata"];
    let sid = format::string(meta, "session_id")?;
    check_identity(conn, sid, path)?;
    let shared = Snapshot::capture(conn, ID, sid)?;
    let cwd = meta["working_directory"].as_str();
    let mut keys = Keys::default();
    let written = if entries.is_empty() {
        WrittenRows {
            inserted: 0,
            last: format::created_at(meta)?,
            assistant: None,
        }
    } else {
        uuid_transcript::write_rows::<Cortex>(conn, sid, cwd, entries, &mut keys)?
    };
    file_history::retire(conn, ID, sid, &keys)?;
    uuid_transcript::reconcile_complete::<Cortex>(conn, sid, entries, |entry| {
        replay_message_events(conn, sid, cwd, entry)
    })?;
    write_catalog(conn, sid, cwd, path, entries, meta, &written)?;
    shared.ensure_unchanged(conn, sid)?;
    file_history::retire_locator_sessions(conn, ID, path, Some(sid))?;
    Ok(written.inserted)
}

fn replay_message_events(
    conn: &Connection,
    sid: &str,
    cwd: Option<&str>,
    entry: &Value,
) -> Result<()> {
    let role = format::string(&entry["message"], "role")?;
    let mid = format::string(entry, "uuid")?;
    let ts = format::time(entry)?.context("CORTEX_INVALID_RECORD: message timestamp")?;
    let base = EventRow {
        source: ID,
        session_id: sid,
        message_id: mid,
        cwd,
        project: cwd,
        ts_ms: ts,
        role,
        model: entry["message"]["model"].as_str(),
        raw_kind: Some(role),
        ..Default::default()
    };
    let blocks = entry["message"]["content"]
        .as_array()
        .context("CORTEX_INVALID_RECORD: content")?;
    for (index, block) in blocks.iter().enumerate() {
        let uid = format!("{mid}:{index}");
        let kind = block["type"].as_str().unwrap_or("unknown");
        let (text, facts) = match kind {
            "text" => (block["text"].as_str().map(str::to_owned), None),
            "thinking" => (block["thinking"].as_str().map(str::to_owned), None),
            "tool_use" => (
                Some(serde_json::to_string(block)?),
                Some(ToolResultFacts {
                    tool_use_id: block["id"].as_str().map(str::to_owned),
                    ..Default::default()
                }),
            ),
            "tool_result" => (
                Some(format::text(&block["content"])),
                Some(result_facts(block)),
            ),
            _ => continue,
        };
        insert_session_event(
            conn,
            &EventRow {
                event_uid: &uid,
                kind,
                role: if kind == "tool_result" {
                    "tool_result"
                } else {
                    role
                },
                text: text.as_deref(),
                tool_result_facts: facts.as_ref(),
                ..base
            },
        )?;
    }
    if blocks.is_empty() {
        let uid = format!("{mid}:0");
        insert_session_event(
            conn,
            &EventRow {
                event_uid: &uid,
                kind: "text",
                ..base
            },
        )?;
    }
    Ok(())
}

fn result_facts(block: &Value) -> ToolResultFacts {
    let mut facts = ToolResultFacts::from_payload(&block["content"]);
    facts.tool_use_id = block["tool_use_id"].as_str().map(str::to_owned);
    facts.result_status = Some(
        match block["native_status"].as_str() {
            Some("success" | "completed") => "completed",
            Some("error" | "failed") => "errored",
            Some("cancelled" | "canceled") => "cancelled",
            Some("running") => "running",
            _ => "unknown",
        }
        .into(),
    );
    facts.error_signal = block["is_error"]
        .as_bool()
        .filter(|b| *b)
        .map(|_| "native_status".into());
    facts
}

fn write_catalog(
    conn: &Connection,
    sid: &str,
    cwd: Option<&str>,
    path: &Path,
    entries: &[Value],
    meta: &Value,
    written: &WrittenRows,
) -> Result<()> {
    let first = entries
        .iter()
        .map(format::time)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .min()
        .map_or_else(|| format::created_at(meta), Ok)?;
    upsert_session_rebuilt(
        conn,
        &SessionCatalogRow {
            source: ID,
            session_id: sid,
            cwd,
            git_branch: None,
            first_ts: first,
            last_ts: written.last,
            last_assistant_text: written.assistant.as_deref(),
            raw_path: Some(&path.to_string_lossy()),
        },
    )?;
    let title = meta["title"].as_str();
    crate::ingest::set_session_title(conn, ID, sid, title)?;
    let first_prompt = format::first_prompt(entries);
    conn.execute("UPDATE sessions SET first_prompt=?2 WHERE source='cortex' AND session_id=?1 AND first_prompt IS NOT ?2", rusqlite::params![sid,first_prompt])?;
    Ok(())
}
