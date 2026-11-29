//! `stats` (delegating to `ai_hist::stats_scoped_by`) and `pack` commands.

use super::*;

pub(crate) fn print_stats(
    conn: &Connection,
    scope: SessionScope,
    tag: Option<&str>,
    grouping: ProjectGrouping,
    as_json: bool,
) -> Result<()> {
    let tag_norm = tag.map(normalize_tag_name);
    let stats = ai_hist::stats_scoped_by(conn, tag, scope, grouping)?;
    let by_source = stats
        .by_source
        .iter()
        .map(|(source, count)| (source.clone(), json!(count)))
        .collect::<serde_json::Map<_, _>>();
    let top_projects = stats
        .by_project
        .iter()
        .map(|(project, count)| json!({ "project": project, "count": count }))
        .collect::<Vec<_>>();
    if as_json {
        println!(
            "{}",
            json!({
                "total": stats.total,
                "by_source": by_source,
                "top_projects": top_projects,
                "grouped_by": stats.grouping.as_str(),
                "first_timestamp_ms": stats.first_timestamp_ms,
                "last_timestamp_ms": stats.last_timestamp_ms,
                "tag": tag_norm,
                "scope": scope,
            })
        );
        return Ok(());
    }
    println!("\nTotal entries: {}", stats.total);
    println!("Scope: {}", session_scope_label(scope));
    if let Some(tag) = tag_norm {
        println!("Tag filter: {tag}");
    }
    println!("\nBy source:");
    for (source, count) in &stats.by_source {
        println!("  {source}: {count}");
    }
    if let (Some(first), Some(last)) = (stats.first_timestamp_ms, stats.last_timestamp_ms) {
        println!("\nDate range:");
        println!("  {} to {}", format_date(first), format_date(last));
    }
    println!("\nTop 10 projects (by {}):", stats.grouping.as_str());
    for (project, count) in &stats.by_project {
        println!("  {:>6}  {}", count, project);
    }
    Ok(())
}

pub(crate) fn pack_entries(
    conn: &Connection,
    query: Vec<String>,
    filter: QueryFilter,
    tokens: usize,
    raw_fts: bool,
    as_json: bool,
) -> Result<()> {
    let rows = search(conn, &query, raw_fts, &filter)?;
    if rows.is_empty() {
        if as_json {
            println!("{}", json!({ "query": query.join(" "), "entries": [] }));
        } else {
            println!("No results.");
        }
        std::process::exit(1);
    }
    let chars_budget = (tokens > 0).then_some(tokens * 4);
    let query_str = query.join(" ");
    let generated_ms = chrono::Utc::now().timestamp_millis();
    if as_json {
        let entries = rows
            .iter()
            .map(|entry| pack_entry_output(entry, chars_budget))
            .collect::<Vec<_>>();
        println!(
            "{}",
            json!({
                "query": query_str,
                "generated_ms": generated_ms,
                "token_budget": tokens,
                "entries": entries,
            })
        );
        return Ok(());
    }
    let dt = Local
        .timestamp_millis_opt(generated_ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_default();
    println!(
        "=== ai-hist pack: \"{query_str}\" | {dt} | {} entries ===\n",
        rows.len()
    );
    for (idx, entry) in rows.iter().enumerate() {
        print_pack_entry(idx, rows.len(), entry, chars_budget);
    }
    Ok(())
}

/// One `pack --json` entry, its prompt cut to the character budget.
pub(crate) fn pack_entry_output(
    entry: &HistoryEntry,
    chars_budget: Option<usize>,
) -> serde_json::Value {
    let mut out = entry_output(entry);
    if let Some(limit) = chars_budget {
        if entry.prompt.len() > limit {
            out["prompt"] = json!(entry.prompt.chars().take(limit).collect::<String>());
        }
    }
    out["resume_cmd"] = json!(resume_command(entry));
    out
}

/// One `pack` entry as text, its prompt cut to the character budget.
pub(crate) fn print_pack_entry(
    idx: usize,
    total: usize,
    entry: &HistoryEntry,
    chars_budget: Option<usize>,
) {
    let entry_dt = Local
        .timestamp_millis_opt(entry.timestamp_ms)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_default();
    let project = entry
        .project
        .as_ref()
        .map(|p| format!("  {p}"))
        .unwrap_or_default();
    let mut text = entry.prompt.replace('\n', " ");
    if let Some(limit) = chars_budget {
        if text.len() > limit {
            text = format!("{}...", text.chars().take(limit).collect::<String>());
        }
    }
    println!(
        "[{}/{}] #{}  {}  {}{}",
        idx + 1,
        total,
        entry.id,
        entry_dt,
        entry.source,
        project
    );
    println!("      {text}");
    if let Some(session_id) = &entry.session_id {
        if let Some(cmd) = resume_command(entry) {
            println!("      Resume: {cmd}");
        } else {
            let short = if session_id.len() > 16 {
                format!("{}...", &session_id[..16])
            } else {
                session_id.clone()
            };
            println!("      Session: {short}");
        }
    }
    println!();
}
