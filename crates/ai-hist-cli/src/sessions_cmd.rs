//! `sessions` subcommand dispatch and rendering.

use super::*;

pub(crate) fn run_sessions_action(
    conn: &Connection,
    action: SessionsAction,
    connectors: &remote::SourceConnectorSelection,
) -> Result<()> {
    match action {
        SessionsAction::List {
            scope,
            source,
            project,
            limit,
            before_ms,
            after_source,
            after_session_id,
            after_ms,
            json,
        } => {
            for source in &source {
                validate_source(Some(source))?;
            }
            // SQLite reads a negative LIMIT as "no limit", so `--limit -1`
            // would quietly dump the entire catalog instead of erroring.
            if let Some(limit) = limit {
                anyhow::ensure!(limit >= 0, "--limit must not be negative (got {limit})");
            }
            // clap's `requires` already pairs the two identity flags; the
            // timestamp is optional because the rows whose recency is
            // unknown sort last and are continued through without one.
            let after = match (after_source, after_session_id) {
                (Some(source), Some(session_id)) => Some(CatalogCursor {
                    last_activity_ms: after_ms,
                    source,
                    session_id,
                }),
                _ => None,
            };
            let page = list_session_catalog_page(
                conn,
                &CatalogListOptions {
                    scope: scope.resolve(),
                    sources: source,
                    limit,
                    before_ms,
                    after,
                    project_key: project,
                    ..CatalogListOptions::default()
                },
            )?;
            print_session_catalog(&page, json)
        }
        SessionsAction::Markers {
            source,
            session_id,
            limit,
            after_id,
            after_ms,
            json,
        } => {
            validate_source(Some(&source))?;
            anyhow::ensure!(
                !session_id.trim().is_empty(),
                "SESSION_ID must not be empty"
            );
            let limit = limit.unwrap_or(200);
            anyhow::ensure!(
                (1..=1_000).contains(&limit),
                "--limit must be between 1 and 1000 (got {limit})"
            );
            let after = after_id.map(|id| SessionEvidenceCursor {
                ts_ms: after_ms,
                id,
            });
            let page = session_markers_page(conn, &source, &session_id, limit, after.as_ref())?;
            print_session_markers(&source, &session_id, &page, json)
        }
        SessionsAction::Usage {
            source,
            session_id,
            json,
        } => {
            validate_source(Some(&source))?;
            anyhow::ensure!(
                !session_id.trim().is_empty(),
                "SESSION_ID must not be empty"
            );
            let summary = session_usage_summary(conn, &source, &session_id)?;
            print_session_usage(&source, &session_id, summary.as_ref(), json)
        }
        SessionsAction::Discover {
            scope,
            source,
            limit,
            json,
        } => run_session_discovery(conn, scope.resolve(), source, limit, json, connectors),
    }
}

/// Render `ai-hist sessions markers`.
///
/// One JSON object, so the contract version and the cursor travel with the
/// rows. Feed `next_cursor` back as `--after-id` (and `--after-ms` when it is
/// not null) to continue; it is null once the session's markers are exhausted.
pub(crate) fn print_session_markers(
    source: &str,
    session_id: &str,
    page: &SessionMarkerPage,
    as_json: bool,
) -> Result<()> {
    if as_json {
        println!(
            "{}",
            json!({
                "contract_version": SESSION_EVIDENCE_CONTRACT_VERSION,
                "source": source,
                "session_id": session_id,
                "markers": page.markers,
                "next_cursor": page.next_cursor,
            })
        );
        return Ok(());
    }
    if page.markers.is_empty() {
        println!("No markers for {source}/{session_id}.");
        return Ok(());
    }
    for marker in &page.markers {
        let ts = marker
            .ts_ms
            .and_then(|ms| Local.timestamp_millis_opt(ms).single())
            .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
            .unwrap_or_else(|| "-".to_string());
        println!(
            "{ts}  {}  {}  {}  {}",
            marker.kind,
            marker.subkind.as_deref().unwrap_or("-"),
            marker.message_id.as_deref().unwrap_or("-"),
            marker.text.as_deref().unwrap_or("-"),
        );
    }
    println!("  {} marker(s)", page.markers.len());
    if let Some(cursor) = &page.next_cursor {
        println!(
            "  more available: --after-id {}{}",
            cursor.id,
            cursor
                .ts_ms
                .map(|ts| format!(" --after-ms {ts}"))
                .unwrap_or_default()
        );
    }
    Ok(())
}

/// Render `ai-hist sessions usage`.
///
/// A session with no recorded request is `summary: null`; a session whose
/// usage could not be established is a summary with `usage: null` and the
/// diagnostics saying why. Neither is zero, because zero is a claim.
pub(crate) fn print_session_usage(
    source: &str,
    session_id: &str,
    summary: Option<&SessionUsageSummary>,
    as_json: bool,
) -> Result<()> {
    if as_json {
        println!(
            "{}",
            json!({
                "contract_version": SESSION_USAGE_CONTRACT_VERSION,
                "source": source,
                "session_id": session_id,
                "summary": summary,
            })
        );
        return Ok(());
    }
    let Some(summary) = summary else {
        println!("No requests recorded for {source}/{session_id}.");
        return Ok(());
    };
    println!(
        "{source}/{session_id}: {} of {} request(s) with usage",
        summary.request_count, summary.total_request_count
    );
    match &summary.usage {
        Some(usage) => {
            println!(
                "tokens: input={} output={} cache_read={} cache_write={} reasoning={} provider_total={}",
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
                usage
                    .reasoning_tokens
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "-".to_string()),
                usage
                    .provider_total_tokens
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "-".to_string()),
            );
            println!(
                "accounting: {}; reported cost: {}",
                summary
                    .accounting
                    .iter()
                    .map(|mode| mode.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                usage
                    .reported_cost_usd
                    .map(|cost| cost.to_string())
                    .unwrap_or_else(|| "none".to_string()),
            );
        }
        None => println!(
            "tokens: none established{}",
            if summary.overflowed {
                " (overflowed)"
            } else {
                ""
            }
        ),
    }
    if !summary.models.is_empty() {
        println!("models: {}", summary.models.join(", "));
    }
    for diagnostic in &summary.diagnostics {
        println!("diagnostic: {}", diagnostic.as_str());
    }
    Ok(())
}

/// Render `ai-hist sessions list`.
///
/// The JSON form is one object, not a bare array, so the contract version and
/// the pagination cursor travel with the payload:
/// `{"contract_version":3,"scope":"local","sessions":[…],"next_cursor":{…}|null}`. Feed
/// `next_cursor` back as `--after-ms/--after-source/--after-session-id` to get
/// the next page; it is null once the catalog is exhausted.
pub(crate) fn print_session_catalog(page: &SessionCatalogPage, as_json: bool) -> Result<()> {
    let rows = &page.sessions;
    if as_json {
        println!(
            "{}",
            json!({
                "contract_version": SESSION_CATALOG_CONTRACT_VERSION,
                "scope": page.scope,
                "sessions": rows,
                "next_cursor": page.next_cursor,
            })
        );
        return Ok(());
    }
    if rows.is_empty() {
        println!("No sessions in the catalog. Run `ai-hist sessions discover` to populate it.");
        return Ok(());
    }
    for row in rows {
        println!("{}", fmt_session_row(row));
    }
    println!("  {} session(s)", rows.len());
    if let Some(cursor) = &page.next_cursor {
        println!(
            "  more available: --after-source {} --after-session-id {}{}",
            cursor.source,
            cursor.session_id,
            cursor
                .last_activity_ms
                .map(|ms| format!(" --after-ms {ms}"))
                .unwrap_or_default()
        );
    }
    Ok(())
}

pub(crate) fn fmt_session_row(row: &ShallowSession) -> String {
    let when = row
        .last_activity_ms
        .and_then(|ms| Local.timestamp_millis_opt(ms).single())
        .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|| "------ --:--".to_string());
    let cwd = row.cwd.as_deref().unwrap_or("-");
    let prompt = row
        .first_prompt
        .as_deref()
        .map(|text| {
            let flat = text.replace('\n', " ");
            if flat.chars().count() > 80 {
                format!("{}...", flat.chars().take(80).collect::<String>())
            } else {
                flat
            }
        })
        .unwrap_or_default();
    let locations = row.locations.join(",");
    format!(
        "  {when}  {:<8} {:<12} {:<8} {:<38} {cwd}  {prompt}",
        row.source, locations, row.discovery_state, row.session_id
    )
}

/// Render `ai-hist sessions discover`, streaming rows as they are produced.
///
/// JSON mode is JSONL (the `events` command's precedent): one
/// `{"type":"session",…}` per row, `{"type":"diagnostic",…}` per failure, and a
/// closing `{"type":"summary",…}`. Per-provider failures are reported but do
/// not change the exit code; only an every-provider failure does.
pub(crate) fn run_session_discovery(
    conn: &Connection,
    scope: SessionScope,
    sources: Vec<String>,
    limit: Option<usize>,
    as_json: bool,
    connectors: &remote::SourceConnectorSelection,
) -> Result<()> {
    let options = DiscoverOptions::new(scope, sources, limit);
    let mut count = 0usize;
    let outcome = discover::discover_sessions_with_connectors(
        &DiscoveryEnv::new(conn),
        &options,
        connectors,
        |session| {
            count += 1;
            if as_json {
                match serde_json::to_value(session) {
                    Ok(Value::Object(mut map)) => {
                        map.insert("type".to_string(), json!("session"));
                        println!("{}", Value::Object(map));
                    }
                    _ => eprintln!(
                        "ai-hist: could not serialize session {}",
                        session.session_id
                    ),
                }
            } else {
                println!("{}", fmt_session_row(session));
            }
        },
    );
    // An every-provider failure is still a failure, but the diagnostics are
    // the reason a caller ran this at all. Render the collected stream and the
    // summary trailer first, so a JSONL consumer never sees a truncated stream
    // followed by an opaque exit code.
    let (summary, failure) = match outcome {
        Ok(summary) => (summary, None),
        // `downcast`'s Err arm carries the original error untouched, so `?`
        // propagates any other failure exactly as it arrived.
        Err(error) => {
            let failed = error.downcast::<AllProvidersFailed>()?;
            let summary = failed.summary.clone();
            (summary, Some(anyhow::Error::from(failed)))
        }
    };
    for diagnostic in &summary.diagnostics {
        if as_json {
            println!(
                "{}",
                json!({
                    "type": "diagnostic",
                    "source": diagnostic.source,
                    "locator": diagnostic.locator,
                    "error": diagnostic.error,
                })
            );
        } else {
            let scope = diagnostic.locator.as_deref().unwrap_or("(provider)");
            eprintln!(
                "ai-hist: [{}] {scope}: {}",
                diagnostic.source, diagnostic.error
            );
        }
    }
    if as_json {
        let mut payload = serde_json::to_value(&summary)?;
        if let Value::Object(map) = &mut payload {
            map.insert("type".to_string(), json!("summary"));
            map.remove("diagnostics");
        }
        println!("{payload}");
    } else {
        let locations_run = match summary.locations_run.is_empty() {
            true => "none".to_string(),
            false => summary.locations_run.join(", "),
        };
        println!(
            "  {count} session(s): {} discovered, {} unchanged ({} file(s) opened, {} shallow read(s)); requested scope: {}, connector locations run: {locations_run}",
            summary.discovered,
            summary.skipped_unchanged,
            summary.counters.files_opened,
            summary.counters.shallow_reads,
            session_scope_label(summary.scope),
        );
    }
    if let Some(failure) = failure {
        return Err(failure);
    }
    Ok(())
}

pub(crate) fn session_scope_label(scope: SessionScope) -> &'static str {
    match scope {
        SessionScope::Local => "local",
        SessionScope::Remote => "remote",
        SessionScope::All => "all",
    }
}
