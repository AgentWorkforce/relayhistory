//! Search, recent, session replay, show, context, and resume commands.

use super::*;

pub(crate) struct SearchRequest {
    pub(crate) scope: SessionScopeArgs,
    pub(crate) query: Vec<String>,
    pub(crate) source: Option<String>,
    pub(crate) project: Option<String>,
    pub(crate) tag: Option<String>,
    pub(crate) role: String,
    pub(crate) agent: bool,
    pub(crate) human: bool,
    pub(crate) since_ms: Option<i64>,
    pub(crate) until_ms: Option<i64>,
    pub(crate) after_ms: Option<i64>,
    pub(crate) after_id: Option<i64>,
    pub(crate) after_match_source: Option<String>,
    pub(crate) limit: i64,
    pub(crate) fts: bool,
    pub(crate) json: bool,
}

pub(crate) fn run_search(conn: &Connection, req: SearchRequest) -> Result<()> {
    validate_source(req.source.as_deref())?;
    let role = resolve_search_role(&req.role, req.agent, req.human)?;
    let rows = search_all(
        conn,
        &req.query,
        req.fts,
        &QueryFilter {
            scope: req.scope.resolve(),
            source: req.source,
            project: req.project,
            tag: req.tag,
            since_ms: req.since_ms,
            until_ms: req.until_ms,
            after: history_cursor(req.after_ms, req.after_id, req.after_match_source),
            limit: req.limit,
            ..Default::default()
        },
        role,
    )?;
    if rows.is_empty() {
        if req.json {
            println!("[]");
        } else {
            println!("No results.");
        }
        std::process::exit(1);
    }
    print_search_rows(rows, req.json)
}

pub(crate) struct RecentRequest {
    pub(crate) scope: SessionScopeArgs,
    pub(crate) n: i64,
    pub(crate) source: Option<String>,
    pub(crate) project: Option<String>,
    pub(crate) tag: Option<String>,
    pub(crate) since_ms: Option<i64>,
    pub(crate) until_ms: Option<i64>,
    pub(crate) after_ms: Option<i64>,
    pub(crate) after_id: Option<i64>,
    pub(crate) json: bool,
}

pub(crate) fn run_recent(conn: &Connection, req: RecentRequest) -> Result<()> {
    validate_source(req.source.as_deref())?;
    let rows = recent(
        conn,
        &QueryFilter {
            scope: req.scope.resolve(),
            source: req.source,
            project: req.project,
            tag: req.tag,
            since_ms: req.since_ms,
            until_ms: req.until_ms,
            after: history_cursor(req.after_ms, req.after_id, None),
            limit: req.n,
            ..Default::default()
        },
    )?;
    print_entries(rows, req.json)
}

pub(crate) fn run_session(
    conn: &Connection,
    session_id: String,
    source: Option<String>,
    tag: Option<String>,
    full: bool,
    json: bool,
) -> Result<()> {
    validate_source(source.as_deref())?;
    let rows = session(conn, &session_id, source.as_deref(), tag.as_deref())?;
    if rows.is_empty() {
        if json {
            println!("[]");
        } else {
            println!("No entries for session {session_id}");
        }
        std::process::exit(1);
    }
    print_session_entries(&session_id, rows, json, full)
}

pub(crate) fn run_events(
    conn: &Connection,
    session_id: String,
    source: Option<String>,
    width: usize,
    json: bool,
) -> Result<()> {
    validate_source(source.as_deref())?;
    let events = session_events(conn, &session_id, source.as_deref())?;
    let tool_calls = session_tool_calls(conn, &session_id, source.as_deref())?;
    let file_edits = session_file_edits(conn, &session_id, source.as_deref())?;
    if events.is_empty() && tool_calls.is_empty() {
        if !json {
            println!("No events for session {session_id}");
        }
        std::process::exit(1);
    }
    print_session_events(&session_id, events, tool_calls, file_edits, width, json)
}

pub(crate) fn run_resume(
    conn: &Connection,
    scope: SessionScopeArgs,
    query: Vec<String>,
    fts: bool,
    json: bool,
) -> Result<()> {
    let requested_scope = scope.resolve();
    let entry = latest_resumable_match(
        conn,
        &query,
        fts,
        &QueryFilter {
            scope: requested_scope,
            ..Default::default()
        },
    )?;
    if let Some(entry) = entry {
        let (locations, cmd) = local_resume_details(conn, &entry)?;
        let locally_available =
            locations.is_empty() || locations.iter().any(|location| location == "local");
        if json {
            let mut out = entry_output(&entry);
            out["resume_cmd"] = json!(cmd);
            out["scope"] = json!(requested_scope);
            out["locations"] = json!(locations);
            if !locally_available {
                out["resume_unavailable_reason"] =
                    json!("session is remote-only; materialize it locally before resuming");
            }
            println!("{}", out);
        } else if let Some(cmd) = cmd {
            println!("{cmd}");
        } else if !locally_available {
            anyhow::bail!(
                "Session {} is remote-only and cannot be resumed locally; materialize it locally first.",
                entry.session_id.as_deref().unwrap_or("(unknown)")
            );
        } else {
            anyhow::bail!("No resume command available for source '{}'", entry.source);
        }
    } else {
        anyhow::bail!("No session found");
    }
    Ok(())
}

pub(crate) fn print_entries(rows: Vec<HistoryEntry>, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string(&entry_outputs(&rows))?);
        return Ok(());
    }
    for row in rows {
        println!("{}", fmt_row(&row, false));
    }
    Ok(())
}

/// The keyset cursor `--after-ms`/`--after-id` name, if given. clap pairs the
/// two flags; an unknown match source is left for `QueryFilter::validate` so
/// the CLI reports the same `INVALID_ARGUMENT` message as the SDK and MCP.
pub(crate) fn history_cursor(
    after_ms: Option<i64>,
    after_id: Option<i64>,
    match_source: Option<String>,
) -> Option<HistoryCursor> {
    Some(HistoryCursor {
        timestamp_ms: after_ms?,
        id: after_id?,
        match_source,
    })
}

pub(crate) fn resolve_search_role(raw: &str, agent: bool, human: bool) -> Result<SearchRole> {
    anyhow::ensure!(
        !(agent && human),
        "ai-hist search: --agent and --human are mutually exclusive"
    );
    if agent {
        return Ok(SearchRole::Assistant);
    }
    if human {
        return Ok(SearchRole::User);
    }
    SearchRole::parse(raw).map_err(|error| anyhow::anyhow!("ai-hist search: --role: {error}"))
}

/// One record of a session's JSON replay stream.
pub(crate) enum ReplayRecord<'a> {
    Event(&'a ai_hist::SessionEvent),
    ToolCall(&'a ai_hist::SessionToolCall),
    FileEdit(&'a ai_hist::SessionFileEdit),
}

/// Print a session as one JSON replay stream, merged chronologically across the three record
/// types (unknown timestamps last, ties broken by row id). Sorting
/// references and serializing at write time keeps peak memory at the
/// fetched rows themselves, not a second serialized copy.
pub(crate) fn print_session_replay(
    events: &[ai_hist::SessionEvent],
    tool_calls: &[ai_hist::SessionToolCall],
    file_edits: &[ai_hist::SessionFileEdit],
) -> Result<()> {
    let mut records: Vec<(Option<i64>, i64, ReplayRecord)> = Vec::new();
    for event in events {
        records.push((Some(event.ts_ms), event.id, ReplayRecord::Event(event)));
    }
    for call in tool_calls {
        records.push((call.ts_ms, call.id, ReplayRecord::ToolCall(call)));
    }
    for edit in file_edits {
        records.push((edit.ts_ms, edit.id, ReplayRecord::FileEdit(edit)));
    }
    records.sort_by_key(|(ts, id, _)| (ts.is_none(), ts.unwrap_or(0), *id));
    for (_, _, record) in records {
        let line = match record {
            ReplayRecord::Event(event) => {
                serde_json::to_string(&json!({ "type": "event", "record": event }))?
            }
            ReplayRecord::ToolCall(call) => {
                serde_json::to_string(&json!({ "type": "tool_call", "record": call }))?
            }
            ReplayRecord::FileEdit(edit) => {
                serde_json::to_string(&json!({ "type": "file_edit", "record": edit }))?
            }
        };
        println!("{line}");
    }
    Ok(())
}

pub(crate) fn print_session_events(
    session_id: &str,
    events: Vec<ai_hist::SessionEvent>,
    tool_calls: Vec<ai_hist::SessionToolCall>,
    file_edits: Vec<ai_hist::SessionFileEdit>,
    width: usize,
    json: bool,
) -> Result<()> {
    if json {
        return print_session_replay(&events, &tool_calls, &file_edits);
    }
    println!(
        "  Session {session_id}: {} events, {} tool calls, {} file edits\n",
        events.len(),
        tool_calls.len(),
        file_edits.len()
    );
    for event in &events {
        let text = event.text.as_deref().unwrap_or("");
        let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
        let shown = if width > 0 && flat.chars().count() > width {
            format!("{}…", flat.chars().take(width).collect::<String>())
        } else {
            flat
        };
        println!(
            "  {}  {:<11} {}",
            format_datetime(event.ts_ms),
            format!("{}/{}", event.role, event.kind),
            shown
        );
    }
    // Tool calls already render above as their tool_use events; file edits
    // have no event row, so list them explicitly.
    if !file_edits.is_empty() {
        println!("\n  Files changed:");
        for edit in &file_edits {
            let counts = match (edit.lines_added, edit.lines_removed) {
                (Some(added), Some(removed)) if added + removed > 0 => {
                    format!(" (+{added} -{removed})")
                }
                _ => String::new(),
            };
            println!("    {}{}", edit.file_path, counts);
        }
    }
    Ok(())
}

pub(crate) fn print_session_entries(
    session_id: &str,
    rows: Vec<HistoryEntry>,
    json: bool,
    full: bool,
) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string(&entry_outputs(&rows))?);
        return Ok(());
    }
    println!("  Session {session_id} ({} entries):\n", rows.len());
    for row in rows {
        println!("{}", fmt_row(&row, full));
    }
    Ok(())
}

pub(crate) fn entry_outputs(rows: &[HistoryEntry]) -> Vec<serde_json::Value> {
    rows.iter().map(entry_output).collect()
}

pub(crate) fn entry_output(row: &HistoryEntry) -> serde_json::Value {
    json!({
        "id": row.id,
        "source": row.source,
        "session_id": row.session_id,
        "project": row.project,
        "prompt": row.prompt,
        "timestamp_ms": row.timestamp_ms,
    })
}

/// Locations recorded for an indexed history entry.
///
/// A missing presence remains an empty list. Callers that select local rows
/// apply the legacy local fallback separately; output should report observed
/// presences, not invent one.
pub(crate) fn entry_locations(conn: &Connection, entry: &HistoryEntry) -> Result<Vec<String>> {
    let Some(session_id) = entry.session_id.as_deref() else {
        return Ok(Vec::new());
    };
    let mut stmt = conn.prepare(
        "SELECT location FROM session_presences \
         WHERE source = ? AND session_id = ? \
         ORDER BY CASE location WHEN 'local' THEN 0 ELSE 1 END",
    )?;
    let locations = stmt
        .query_map(params![entry.source, session_id], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(locations)
}

pub(crate) fn local_resume_details(
    conn: &Connection,
    entry: &HistoryEntry,
) -> Result<(Vec<String>, Option<String>)> {
    let locations = entry_locations(conn, entry)?;
    // A zero-presence row is legacy local evidence. Keep that compatibility
    // fallback for behavior without claiming an observed location in output.
    let locally_available =
        locations.is_empty() || locations.iter().any(|location| location == "local");
    let command = locally_available.then(|| resume_command(entry)).flatten();
    Ok((locations, command))
}

pub(crate) fn fmt_row(row: &HistoryEntry, verbose: bool) -> String {
    let dt = Local
        .timestamp_millis_opt(row.timestamp_ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|| "1970-01-01 00:00".to_string());
    let project = row
        .project
        .as_ref()
        .map(|p| format!(" [{p}]"))
        .unwrap_or_default();
    let prompt = if verbose {
        row.prompt.clone()
    } else if row.prompt.chars().count() > 120 {
        let truncated: String = row.prompt.chars().take(120).collect();
        format!("{}...", truncated.replace('\n', " "))
    } else {
        row.prompt.replace('\n', " ")
    };
    format!(
        "  #{:<5} {}  ({}){}  {}",
        row.id, dt, row.source, project, prompt
    )
}

pub(crate) fn validate_source(source: Option<&str>) -> Result<()> {
    if let Some(source) = source {
        anyhow::ensure!(
            SOURCE_CHOICES.contains(&source),
            "invalid source '{source}' (choose from {})",
            SOURCE_CHOICES.join(", ")
        );
    }
    Ok(())
}

pub(crate) fn show_entry(conn: &Connection, id: i64, as_json: bool) -> Result<()> {
    let entry = get_entry(conn, id)?;
    let (locations, resume) = local_resume_details(conn, &entry)?;
    let session_count: Option<i64> = if let Some(session_id) = &entry.session_id {
        Some(conn.query_row(
            "SELECT COUNT(*) FROM history WHERE source = ? AND session_id = ?",
            params![entry.source, session_id],
            |row| row.get(0),
        )?)
    } else {
        None
    };
    let tags = if let Some(session_id) = &entry.session_id {
        session_tags(conn, &entry.source, session_id)?
    } else {
        Vec::new()
    };
    if as_json {
        let mut out = entry_output(&entry);
        out["resume_cmd"] = json!(resume);
        out["locations"] = json!(locations);
        out["session_count"] = json!(session_count);
        out["tags"] = json!(tags);
        println!("{out}");
        return Ok(());
    }
    let dt = Local
        .timestamp_millis_opt(entry.timestamp_ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| "1970-01-01 00:00:00".to_string());
    println!("  ID:        {}", entry.id);
    println!("  Source:    {}", entry.source);
    println!(
        "  Session:   {}",
        entry.session_id.as_deref().unwrap_or("(none)")
    );
    println!(
        "  Project:   {}",
        entry.project.as_deref().unwrap_or("(none)")
    );
    println!("  Time:      {dt}");
    println!("  Prompt:\n");
    println!("{}", entry.prompt);
    println!();
    if let Some(session_id) = &entry.session_id {
        println!(
            "  Session has {} entries: ai-hist session {}",
            session_count.unwrap_or(0),
            session_id
        );
        if !tags.is_empty() {
            let names = tags
                .iter()
                .filter_map(|tag| tag.get("display_name").and_then(|v| v.as_str()))
                .collect::<Vec<_>>()
                .join(", ");
            println!("  Tags:    {names}");
        }
        if let Some(cmd) = resume {
            println!("  Resume:  {cmd}");
        }
    }
    println!("  Context: ai-hist context {}", entry.id);
    Ok(())
}

pub(crate) fn show_context(conn: &Connection, id: i64, window_minutes: i64) -> Result<()> {
    let entry = get_entry(conn, id)?;
    if let Some(session_id) = &entry.session_id {
        let rows = query_entries(
            conn,
            "SELECT id, source, session_id, project, prompt, timestamp_ms, event_uid FROM history WHERE session_id = ? ORDER BY timestamp_ms ASC",
            &[session_id],
        )?;
        if !rows.is_empty() {
            println!("  === Session {session_id} ({} entries) ===\n", rows.len());
            for row in rows {
                let marker = if row.id == id { " >>>" } else { "    " };
                println!("{marker}{}", fmt_row(&row, false));
            }
            println!();
        }
    }
    let window_ms = window_minutes * 60 * 1000;
    let sid = entry.session_id.as_deref().unwrap_or("");
    let mut stmt = conn.prepare(
        "SELECT id, source, session_id, project, prompt, timestamp_ms, event_uid FROM history \
         WHERE timestamp_ms BETWEEN ? AND ? AND (session_id IS NULL OR session_id != ?) \
         ORDER BY timestamp_ms ASC",
    )?;
    let rows = stmt
        .query_map(
            params![
                entry.timestamp_ms - window_ms,
                entry.timestamp_ms + window_ms,
                sid
            ],
            row_to_entry,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !rows.is_empty() {
        println!("  === Nearby ({window_minutes}min window, other sessions) ===\n");
        for row in rows {
            println!("    {}", fmt_row(&row, false));
        }
    }
    Ok(())
}
