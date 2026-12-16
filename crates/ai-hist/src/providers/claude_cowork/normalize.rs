use super::*;
use crate::ingest::control::{claude_record_control_kind, split_system_reminders, ControlKind};
use crate::ingest::{upsert_session_rebuilt, SessionCatalogRow, ToolResultFacts};
use crate::providers::file_history::{
    self,
    uuid_transcript::{self, Transcript},
    Keys,
};
use crate::providers::shared_evidence::Snapshot;
use std::borrow::Cow;
struct Cowork;
impl Transcript for Cowork {
    const SOURCE: &'static str = ID;
    const CODE: &'static str = "COWORK";
    fn time(entry: &Value) -> Result<Option<i64>> {
        Ok(storage::time(&entry["timestamp"]))
    }

    fn text(content: &Value) -> String {
        crate::ingest::claude_user_text(content)
    }

    fn user_content(entry: &Value) -> Option<uuid_transcript::UserContent> {
        let message = &entry["message"];
        if message["role"] != "user" {
            return None;
        }
        let content = &message["content"];
        let split = split_system_reminders(&Self::text(content));
        let kind = claude_record_control_kind(entry.as_object()?, &split.prompt);
        if kind.is_none() && split.reminders.is_empty() {
            return None;
        }

        // Keep non-text blocks in their native slots. Append injected reminders
        // after the original blocks so tool-result identities do not shift.
        let mut blocks = match content.as_array() {
            Some(array) => array.clone(),
            None => vec![serde_json::json!({"type":"text","text":content})],
        };
        let mut controls = vec![None; blocks.len()];
        let mut extra = Vec::new();
        let mut inside = false;
        for (index, block) in blocks.iter_mut().enumerate() {
            if block["type"] != "text" {
                continue;
            }
            let text = block["text"].as_str().unwrap_or_default();
            if !inside && !text.contains("<system-reminder>") {
                controls[index] = kind.map(ControlKind::as_str);
                continue;
            }
            let part = reminder_fragment(text, &mut inside);
            let mut reminders = part.reminders.into_iter();
            if part.prompt.trim().is_empty() && reminders.len() > 0 {
                block["text"] = reminders.next()?.into();
                controls[index] = Some(ControlKind::SystemReminder.as_str());
            } else {
                block["text"] = part.prompt.into();
                controls[index] = kind.map(ControlKind::as_str);
            }
            extra.extend(reminders);
        }
        for reminder in extra {
            blocks.push(serde_json::json!({"type":"text","text":reminder}));
            controls.push(Some(ControlKind::SystemReminder.as_str()));
        }
        Some(uuid_transcript::UserContent {
            content: Value::Array(blocks),
            controls,
            prompt: kind.is_none().then_some(split.prompt),
        })
    }

    fn marker_id(entry: &Value, index: usize) -> Result<Cow<'_, str>> {
        Ok(Cow::Owned(format!("{index}:{}", entry["type"])))
    }

    fn result_facts(block: &Value) -> ToolResultFacts {
        let mut facts = ToolResultFacts {
            payload_bytes: block["payload_bytes"].as_i64(),
            payload_hash: block["payload_hash"].as_str().map(str::to_owned),
            payload_truncated: block["payload_truncated"].as_bool(),
            ..Default::default()
        };
        facts.tool_use_id = block["tool_use_id"].as_str().map(str::to_owned);
        let error = block["is_error"].as_bool();
        facts.result_status = error.map(|e| if e { "errored" } else { "completed" }.into());
        facts.error_signal = error.filter(|e| *e).map(|_| "is_error".into());
        facts
    }
}

pub(super) fn check_identity(conn: &Connection, sid: &str, path: &Path) -> Result<()> {
    file_history::check_identity(conn, ID, "COWORK", sid, path)
}

pub(super) fn write(conn: &Connection, payload: &Value, path: &Path) -> Result<usize> {
    anyhow::ensure!(
        payload["revision"] == storage::revision(path)?,
        "Stale Cowork snapshot"
    );
    let entries = payload["entries"]
        .as_array()
        .context("Cowork entries missing")?;

    let m = &payload["manifest"];
    let sid = m["cliSessionId"].as_str().context("Missing CLI id")?;
    check_identity(conn, sid, path)?;
    let shared = Snapshot::capture(conn, ID, sid)?;
    let cwd = None;
    let mut keys = Keys::default();
    let written = uuid_transcript::write_rows::<Cowork>(conn, sid, cwd, entries, &mut keys)?;
    let complete = payload["partial"] == false;
    if complete {
        file_history::retire(conn, ID, sid, &keys)?;
        uuid_transcript::reconcile_complete::<Cowork>(conn, sid, entries, |entry| {
            uuid_transcript::message::<Cowork>(conn, sid, cwd, entry, &mut keys)?;
            Ok(())
        })?;
    }

    let first = m["createdAt"]
        .as_i64()
        .or_else(|| storage::time(&entries[0]["timestamp"]))
        .context("Missing Cowork start time")?;
    let catalog_writer = if complete {
        upsert_session_rebuilt
    } else {
        crate::ingest::upsert_session
    };
    catalog_writer(
        conn,
        &SessionCatalogRow {
            source: ID,
            session_id: sid,
            cwd,
            git_branch: None,
            first_ts: first,
            last_ts: m["lastActivityAt"]
                .as_i64()
                .unwrap_or_default()
                .max(written.last),
            last_assistant_text: complete
                .then_some(payload["lastAssistant"].as_str())
                .flatten(),
            raw_path: Some(&path.to_string_lossy()),
        },
    )?;

    if complete {
        crate::ingest::set_session_title(conn, ID, sid, m["title"].as_str())?;
        let first_prompt = payload["firstPrompt"].as_str();
        conn.execute(
            "UPDATE sessions SET first_prompt=?2
             WHERE source='claude-cowork' AND session_id=?1 AND first_prompt IS NOT ?2",
            rusqlite::params![sid, first_prompt],
        )?;
    }
    shared.ensure_unchanged(conn, sid)?;
    if complete {
        file_history::retire_locator_sessions(conn, ID, path, Some(sid))?;
    }
    Ok(written.inserted)
}

// Carry an open wrapper across native blocks, without synthesizing tag bytes
// in the evidence or moving tool results to different slots.
fn reminder_fragment(text: &str, inside: &mut bool) -> crate::ingest::control::ReminderSplit {
    const OPEN: &str = "<system-reminder>";
    const CLOSE: &str = "</system-reminder>";
    let joined;
    let input = if *inside {
        joined = format!("{OPEN}{text}");
        &joined
    } else {
        text
    };
    let mut part = crate::ingest::control::split_reminder_evidence(input);
    let continued = *inside;
    *inside = part.reminders.last().is_some_and(|r| !r.ends_with(CLOSE));
    if continued {
        part.reminders[0].drain(..OPEN.len());
    }
    part
}
