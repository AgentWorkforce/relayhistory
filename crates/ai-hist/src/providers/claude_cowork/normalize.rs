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
        for (index, block) in blocks.iter_mut().enumerate() {
            if block["type"] != "text" {
                continue;
            }
            let part = split_system_reminders(block["text"].as_str().unwrap_or_default());
            let mut reminders = part.reminders.into_iter();
            if part.prompt.is_empty() && reminders.len() > 0 {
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
        let mut facts = ToolResultFacts::from_payload(&block["content"]);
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
    let entries = payload["entries"]
        .as_array()
        .context("Cowork entries missing")?;

    let m = &payload["manifest"];
    let sid = m["cliSessionId"].as_str().context("Missing CLI id")?;
    check_identity(conn, sid, path)?;
    let shared = Snapshot::capture(conn, ID, sid)?;
    let cwd = payload["cwd"].as_str();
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
            last_ts: m["lastActivityAt"].as_i64().unwrap_or(written.last),
            last_assistant_text: complete.then_some(written.assistant.as_deref()).flatten(),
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
