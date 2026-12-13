use super::*;
use crate::ingest::{upsert_session_rebuilt, SessionCatalogRow, ToolResultFacts};
use crate::providers::file_history::{
    self,
    uuid_transcript::{self, Transcript, WrittenRows},
    Keys,
};
use crate::providers::shared_evidence::Snapshot;
use std::borrow::Cow;
struct Qoder;
impl Transcript for Qoder {
    const SOURCE: &'static str = ID;
    const CODE: &'static str = "QODER";
    fn time(entry: &Value) -> Result<Option<i64>> {
        format::time(entry)
    }

    fn text(content: &Value) -> String {
        format::text(content)
    }

    fn marker_id(entry: &Value, index: usize) -> Result<Cow<'_, str>> {
        Ok(Cow::Owned(format!(
            "{index}:{}",
            format::string(entry, "type")?
        )))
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
    file_history::check_identity(conn, ID, "QODER", sid, path)
}

pub(super) fn write(conn: &Connection, payload: &Value, path: &Path) -> Result<usize> {
    let entries = payload["entries"]
        .as_array()
        .context("Qoder entries missing")?;
    let header = &entries[0];
    let sid = format::string(header, "sessionId")?;
    check_identity(conn, sid, path)?;
    let shared = Snapshot::capture(conn, ID, sid)?;
    let cwd = header["cwd"].as_str();
    let mut keys = Keys::default();
    let written = uuid_transcript::write_rows::<Qoder>(conn, sid, cwd, entries, &mut keys)?;
    let complete = payload["tail"].as_array().is_some_and(Vec::is_empty);
    if complete {
        file_history::retire(conn, ID, sid, &keys)?;
        uuid_transcript::reconcile_complete::<Qoder>(conn, sid, entries, |entry| {
            uuid_transcript::message::<Qoder>(conn, sid, cwd, entry, &mut keys)?;
            Ok(())
        })?;
    }
    write_catalog(conn, sid, cwd, path, entries, &written, complete)?;
    shared.ensure_unchanged(conn, sid)?;
    if complete {
        file_history::retire_locator_sessions(conn, ID, path, Some(sid))?;
    }
    Ok(written.inserted)
}

fn write_catalog(
    conn: &Connection,
    sid: &str,
    cwd: Option<&str>,
    path: &Path,
    entries: &[Value],
    written: &WrittenRows,
    complete: bool,
) -> Result<()> {
    let first = format::time(&entries[0])?.context("QODER_INVALID_RECORD: first timestamp")?;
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
            last_ts: written.last,
            last_assistant_text: complete.then_some(written.assistant.as_deref()).flatten(),
            raw_path: Some(&path.to_string_lossy()),
        },
    )?;
    let title = entries
        .iter()
        .rev()
        .find(|e| e["type"] == "custom-title")
        .and_then(|e| e["customTitle"].as_str());
    if complete {
        crate::ingest::set_session_title(conn, ID, sid, title)?;
        let first_prompt = format::first_prompt(entries);
        conn.execute("UPDATE sessions SET first_prompt=?2 WHERE source='qoder' AND session_id=?1 AND first_prompt IS NOT ?2", rusqlite::params![sid,first_prompt])?;
    }
    Ok(())
}
