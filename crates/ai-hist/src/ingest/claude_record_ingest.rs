//! Ingestion of a single Claude Code JSONL transcript record.

use super::*;

mod blocks;
mod markers;
use markers::{
    ingest_synthetic_notice, ingest_system_record, insert_record_level_marker,
    observe_slash_command_triad,
};

pub(super) struct ClaudeRecordMeta<'a> {
    pub(super) session_id: &'a str,
    pub(super) project: Option<&'a str>,
    pub(super) cwd: Option<&'a str>,
    pub(super) git_branch: Option<&'a str>,
    pub(super) message_uuid: &'a str,
    pub(super) parent_id: Option<&'a str>,
    pub(super) ts_ms: i64,
    pub(super) model: Option<&'a str>,
    pub(super) token_json: Option<&'a str>,
    pub(super) identity: RequestIdentity<'a>,
    pub(super) raw_facts: RawMessageFacts<'a>,
}

/// Index one Claude transcript record.
///
/// Split out of the file walk so the whole-file and the incremental readers
/// index a record identically: the only thing that may differ between them is
/// which records they hand over, never what a record means.
///
/// `line` is the record's bytes as written, because a record carrying neither
/// `uuid` nor `message.id` takes its identity from a hash of them.
///
/// `stands_alone` is the reader's verdict on a record that stores no event of
/// its own (see [`claude_record_stores_no_event`]): no record of its message
/// that stores rows follows it, so it stores its thinking event.
pub(super) fn ingest_claude_record(
    conn: &Connection,
    file: &mut ClaudeFileParse<'_>,
    line: &str,
    obj: &Map<String, Value>,
    stands_alone: bool,
) -> Result<()> {
    let stem = file
        .path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("session");
    let Some(record_session_id) = obj
        .get("sessionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        if let Some(session_id) = file.attributed_session_id.or(file.file_session_id) {
            insert_sessionless_record_marker(conn, session_id, obj, line, stem)?;
        }
        return Ok(());
    };

    let session_id = file.attributed_session_id.unwrap_or(record_session_id);
    let is_sidechain = obj.get("isSidechain").and_then(Value::as_bool);
    let sidechain = is_sidechain.unwrap_or(false);
    let uuid = obj.get("uuid").and_then(Value::as_str);
    let message = obj.get("message").and_then(Value::as_object);
    let fallback_uid = claude_record_identity(obj, line, stem);
    let message_uuid = fallback_uid.as_str();
    let id_less = uuid.is_none()
        && message
            .and_then(|m| m.get("id"))
            .and_then(Value::as_str)
            .is_none();
    let time = claude_untimed::ClaudeRecordTime::resolve(obj, session_id, file.last_record_ts);
    let message_role = message
        .and_then(|m| m.get("role"))
        .and_then(Value::as_str)
        .or_else(|| obj.get("type").and_then(Value::as_str))
        .unwrap_or("");
    let model = message.and_then(|m| m.get("model")).and_then(Value::as_str);
    let mut token_json = message
        .and_then(|m| m.get("usage"))
        .and_then(|v| serde_json::to_string(v).ok());
    let identity = RequestIdentity::from_claude_record(obj, message);
    let parent_id = obj.get("parentUuid").and_then(Value::as_str);
    let base_raw_facts = build_raw_facts(obj, message, is_sidechain);

    let synthetic =
        message_role == "assistant" && model.is_some_and(is_claude_synthetic_placeholder_model);
    if message_role == "assistant" && !sidechain && !synthetic {
        note_assistant_cache_read(file.last_assistant_cache_read, session_id, message);
    }
    heal_parent_if_reattributed(
        conn,
        session_id,
        record_session_id,
        message_uuid,
        stem,
        id_less.then_some(time.stored_before()),
        ClaudeRecordParts {
            message,
            message_role,
            model,
            token_json: token_json.as_deref(),
        },
    )?;
    if no_message_content(synthetic, obj, message) {
        if let Some(ts) = time.ts_ms {
            claude_progress::prompts::reconcile(conn, session_id, message_uuid, ts, None)?;
        }
    }
    if synthetic {
        return ingest_synthetic_notice(
            conn,
            session_id,
            message_uuid,
            parent_id,
            time.ts_ms,
            obj,
            message,
        );
    }

    let record_token_json = settle_assistant_usage(
        conn,
        session_id,
        message_role,
        identity,
        base_raw_facts.request_id,
        &mut token_json,
        obj,
    )?;
    let raw_facts = RawMessageFacts {
        record_token_json: record_token_json.as_deref(),
        ..base_raw_facts
    };

    let mut record_rows = insert_record_level_marker(
        conn,
        session_id,
        message_uuid,
        parent_id,
        time.ts_ms,
        obj,
        file.last_assistant_cache_read.get(session_id).copied(),
    )?;

    let Some(ts_ms) = time.ts_ms else {
        return claude_untimed::keep_untimed_record(
            conn,
            claude_untimed::UntimedRecord {
                session_id,
                message_uuid,
                parent_id,
                obj,
                message,
                human_role: message_role == "user",
                sidechain,
                has_marker: record_rows > 0,
            },
        );
    };

    let cwd = obj.get("cwd").and_then(Value::as_str);
    let meta = ClaudeRecordMeta {
        session_id,
        project: cwd,
        cwd,
        git_branch: obj.get("gitBranch").and_then(Value::as_str),
        message_uuid,
        parent_id,
        ts_ms,
        model,
        token_json: token_json.as_deref(),
        identity,
        raw_facts,
    };

    if obj.get("type").and_then(Value::as_str) == Some("system") {
        return ingest_system_record(conn, &meta, obj, file.indexer);
    }

    let user_record = message_role == "user" && !sidechain;
    if user_record {
        retire_claude_system_reminders(conn, session_id, message_uuid)?;
    }
    let Some(content) = message.and_then(|m| m.get("content")) else {
        return maybe_insert_unknown_marker(conn, &meta, obj, record_rows);
    };

    let (raw_user_text, record_control) =
        sync_claude_user_history(conn, &meta, &time, obj, content, user_record)?;
    let first_text_event_uid = blocks::ingest_content(
        conn,
        &blocks::ClaudeContentInput {
            meta: &meta,
            obj,
            content,
            message_role,
            user_record,
            record_control,
            stands_alone,
        },
        file.indexer,
        &mut record_rows,
    )?;

    observe_slash_command_triad(
        conn,
        &meta,
        obj,
        record_control,
        first_text_event_uid.as_deref(),
        raw_user_text.as_deref(),
        file.triads,
    )?;
    maybe_insert_unknown_marker(conn, &meta, obj, record_rows)
}

fn heal_parent_if_reattributed(
    conn: &Connection,
    session_id: &str,
    record_session_id: &str,
    message_uuid: &str,
    stem: &str,
    legacy_ts_ms: Option<i64>,
    parts: ClaudeRecordParts<'_>,
) -> Result<()> {
    if session_id == record_session_id {
        return Ok(());
    }
    claude_record_rows::heal_record_under_parent(
        conn,
        record_session_id,
        message_uuid,
        stem,
        legacy_ts_ms,
        parts,
    )
}

fn maybe_insert_unknown_marker(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    obj: &Map<String, Value>,
    record_rows: usize,
) -> Result<()> {
    if record_rows == 0 {
        insert_unknown_record_marker(
            conn,
            meta.session_id,
            meta.message_uuid,
            Some(meta.ts_ms),
            meta.parent_id,
            obj.get("type").and_then(Value::as_str).unwrap_or(""),
        )?;
    }
    Ok(())
}

fn build_raw_facts<'a>(
    obj: &'a Map<String, Value>,
    message: Option<&'a Map<String, Value>>,
    is_sidechain: Option<bool>,
) -> RawMessageFacts<'a> {
    RawMessageFacts {
        request_id: obj
            .get("requestId")
            .or_else(|| obj.get("request_id"))
            .and_then(Value::as_str),
        stop_reason: message
            .and_then(|m| m.get("stop_reason"))
            .and_then(Value::as_str),
        agent_version: obj
            .get("version")
            .or_else(|| obj.get("sourceVersion"))
            .and_then(Value::as_str),
        is_sidechain,
        is_meta: obj.get("isMeta").and_then(Value::as_bool),
        turn_id: None,
        request_span: None,
        control_kind: None,
        record_token_json: None,
        origin_kind: control::origin_kind(obj),
    }
}

fn settle_assistant_usage(
    conn: &Connection,
    session_id: &str,
    message_role: &str,
    identity: RequestIdentity<'_>,
    raw_request_id: Option<&str>,
    token_json: &mut Option<String>,
    obj: &Map<String, Value>,
) -> Result<Option<String>> {
    if message_role != "assistant" {
        return Ok(None);
    }
    let Some(provider_message_id) = identity.provider_message_id else {
        return Ok(None);
    };
    let settled = claude_standalone::settle_record_usage(
        conn,
        session_id,
        identity
            .request_id
            .or(raw_request_id)
            .filter(|id| !id.is_empty()),
        provider_message_id,
        token_json.as_deref(),
        obj,
    )?;
    let own = std::mem::replace(token_json, settled);
    if own != *token_json {
        return Ok(Some(own.unwrap_or_else(|| "null".to_string())));
    }
    Ok(None)
}

fn retire_claude_system_reminders(
    conn: &Connection,
    session_id: &str,
    message_uuid: &str,
) -> Result<()> {
    crate::store::retire_evidence_share(
        conn,
        "session_events",
        "source = 'claude' AND session_id = ?1 AND message_id = ?2 \
           AND control_kind = 'system_reminder'",
        params![session_id, message_uuid],
        SessionLocation::Local,
    )?;
    Ok(())
}

fn sync_claude_user_history(
    conn: &Connection,
    meta: &ClaudeRecordMeta<'_>,
    time: &claude_untimed::ClaudeRecordTime,
    obj: &Map<String, Value>,
    content: &Value,
    user_record: bool,
) -> Result<(Option<String>, Option<control::ControlKind>)> {
    let raw_user_text = user_record.then(|| claude_user_text(content));
    let user_split = raw_user_text
        .as_deref()
        .map(control::split_system_reminders);
    let record_control = user_split
        .as_ref()
        .and_then(|split| control::claude_record_control_kind(obj, &split.prompt));
    let current = user_split
        .as_ref()
        .filter(|split| record_control.is_none() && !split.prompt.is_empty())
        .map(|split| split.prompt.as_str());
    claude_progress::prompts::reconcile(
        conn,
        meta.session_id,
        meta.message_uuid,
        meta.ts_ms,
        current,
    )?;
    if let Some(raw) = raw_user_text.as_deref() {
        if !raw.is_empty() && current != Some(raw) {
            retire_claude_history_row(conn, meta.session_id, meta.message_uuid, meta.ts_ms, raw)?;
        }
        claude_untimed::retire_history_stored_at_zero(
            conn,
            time,
            meta.session_id,
            meta.message_uuid,
            raw,
            current,
        )?;
        if let Some(prompt) = current {
            let inserted = insert_history(
                conn,
                &HistoryEntry {
                    event_uid: None,
                    id: 0,
                    source: "claude".into(),
                    session_id: Some(meta.session_id.to_string()),
                    project: meta.project.map(str::to_string),
                    prompt_hash: Some(prompt_hash(prompt)),
                    prompt: prompt.to_string(),
                    timestamp_ms: meta.ts_ms,
                },
            )?;
            let claim = if inserted != 0 {
                Some(conn.last_insert_rowid())
            } else if let Some(id) =
                crate::source_intake::retirement::reclaim_claude_prompt(conn, meta.ts_ms, prompt)?
            {
                Some(id)
            } else {
                conn.prepare_cached(
                    "SELECT h.id FROM history h
                     WHERE h.source='claude' AND h.timestamp_ms=?1 AND h.prompt=?2 AND h.event_uid IS NULL
                       AND EXISTS(SELECT 1 FROM claude_project_prompts p WHERE p.history_id=h.id)",
                )?
                .query_row(params![meta.ts_ms, prompt], |r| r.get::<_, i64>(0))
                .optional()?
            };
            if let Some(id) = claim {
                super::native_order::note_claude_prompt(
                    conn,
                    meta.session_id,
                    meta.message_uuid,
                    id,
                )?;
            }
        }
    }
    Ok((raw_user_text, record_control))
}

fn no_message_content(
    synthetic: bool,
    obj: &Map<String, Value>,
    message: Option<&Map<String, Value>>,
) -> bool {
    synthetic
        || obj.get("type").and_then(Value::as_str) == Some("system")
        || message.is_none_or(|m| !m.contains_key("content"))
}
