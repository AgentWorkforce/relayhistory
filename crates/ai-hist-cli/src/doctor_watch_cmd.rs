//! `doctor`, `compact`, `watch`, and hook `ingest` commands.

use super::*;

pub(crate) fn doctor_report_json(report: &DoctorReport, db_path: &Path) -> Value {
    json!({
        "db_path": db_path.display().to_string(),
        "db_bytes": report.db_bytes,
        "wal_bytes": report.wal_bytes,
        "reclaimable_bytes": report.reclaimable,
        "free_bytes": report.free,
        "write_lock": match &report.lock {
            Ok(()) => json!("available"),
            Err(err) => json!({"blocked": err}),
        },
        "write_capable": report.lock.is_ok(),
        "holders": report.holders.iter().map(|h| json!({
            "pid": h.pid,
            "state": h.state,
            "command": h.command,
            "wedged": h.is_wedged(),
        })).collect::<Vec<_>>(),
        "problems": report.problems,
    })
}

pub(crate) fn doctor(db_path: &Path, json: bool) -> Result<()> {
    let report = doctor_report(db_path);
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&doctor_report_json(&report, db_path))?
        );
        return Ok(());
    }
    let DoctorReport {
        db_bytes,
        wal_bytes,
        reclaimable,
        free,
        lock,
        holders,
        problems,
    } = report;

    println!("database: {}", db_path.display());
    println!("  size:  {}", human_bytes(db_bytes));
    println!("  WAL:   {}", human_bytes(wal_bytes));
    println!(
        "  reclaimable: {}",
        reclaimable
            .map(human_bytes)
            .unwrap_or_else(|| "unknown".into())
    );
    println!(
        "  free:  {}",
        free.map(human_bytes).unwrap_or_else(|| "unknown".into())
    );
    match &lock {
        Ok(()) => println!("  write lock: available"),
        Err(err) => println!("  write lock: BLOCKED ({err})"),
    }
    if holders.is_empty() {
        println!("  holders: none detected");
    } else {
        println!("  holders:");
        for holder in &holders {
            let flag = if holder.is_wedged() {
                "  <-- WEDGED"
            } else {
                ""
            };
            println!(
                "    pid {:<8} {:<5} {}{flag}",
                holder.pid, holder.state, holder.command
            );
        }
    }
    if problems.is_empty() {
        println!("\nDatabase write capability is healthy.");
    } else {
        println!("\nProblems:");
        for problem in &problems {
            println!("  - {problem}");
        }
    }
    Ok(())
}

pub(crate) fn compact_report_json(report: &CompactReport, db_path: &Path) -> Value {
    json!({
        "db_path": db_path.display().to_string(),
        "db_bytes_before": report.db_bytes_before,
        "wal_bytes_before": report.wal_bytes_before,
        "db_bytes_after": report.db_bytes_after,
        "wal_bytes_after": report.wal_bytes_after,
        "reclaimable_bytes_before": report.reclaimable_before,
        "saved_bytes": report.saved_bytes(),
        "fts_optimized": report.fts_optimized,
        "wal_truncated": report.wal_truncated,
    })
}

pub(crate) fn compact(db_path: &Path, json: bool) -> Result<()> {
    if !json {
        eprintln!(
            "compacting {} (this rewrites the whole file; writers wait until it finishes)...",
            db_path.display()
        );
    }
    let report = compact_database(db_path)?;
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&compact_report_json(&report, db_path))?
        );
        return Ok(());
    }
    let before = report.db_bytes_before + report.wal_bytes_before;
    let after = report.db_bytes_after + report.wal_bytes_after;
    println!("database: {}", db_path.display());
    println!(
        "  before: {} ({} + {} WAL)",
        human_bytes(before),
        human_bytes(report.db_bytes_before),
        human_bytes(report.wal_bytes_before)
    );
    println!(
        "  after:  {} ({} + {} WAL)",
        human_bytes(after),
        human_bytes(report.db_bytes_after),
        human_bytes(report.wal_bytes_after)
    );
    let saved = report.saved_bytes();
    if saved >= 0 {
        println!("  saved:  {}", human_bytes(saved as u64));
    } else {
        println!("  grew:   {}", human_bytes(saved.unsigned_abs() as u64));
    }
    if !report.wal_truncated {
        println!(
            "  note:   a reader kept the WAL from being truncated; it shrinks at the next checkpoint once that reader closes"
        );
    }
    Ok(())
}

/// How `watch` should be driven. `--no-fsevents` is the escape hatch for a
/// filesystem whose change notifications lie; the debounce window is how long
/// a burst of events is allowed to collapse for; and `--no-leading-edge`
/// makes every event-driven sweep wait out that window, instead of sweeping a
/// change that finds the loop quiet at once — fewer sweeps under bursty
/// writes, at the cost of latency.
pub(crate) struct WatchDrivers {
    pub(crate) use_fs_events: bool,
    pub(crate) debounce_ms: u64,
    pub(crate) leading_edge: bool,
}

pub(crate) fn watch_loop(db_path: &Path, interval: u64, scope: SessionScope) -> Result<()> {
    watch_loop_with_connectors(
        db_path,
        interval,
        scope,
        &remote::SourceConnectorSelection::default(),
        WatchDrivers {
            use_fs_events: true,
            debounce_ms: ai_hist::watch::DEFAULT_DEBOUNCE_MS,
            leading_edge: true,
        },
    )
}

pub(crate) fn watch_loop_with_connectors(
    db_path: &Path,
    interval: u64,
    scope: SessionScope,
    connectors: &remote::SourceConnectorSelection,
    drivers: WatchDrivers,
) -> Result<()> {
    let roots = watch_roots_for_scope(scope);
    let remote_only = scope == SessionScope::Remote;
    let db = db_path.to_path_buf();
    let connectors = connectors.clone();
    let tick: ai_hist::watch::TickFn = Arc::new(move |force| {
        let tick = sync_tick_at(&db, scope, &connectors, SyncOutput::Progress, force)?;
        Ok(ai_hist::watch::TickOutcome::from(tick))
    });
    let mut watch = ai_hist::watch::WatchLoop::new(tick)
        .with_roots(roots)
        .with_fs_events(drivers.use_fs_events)
        .with_debounce_ms(drivers.debounce_ms)
        .with_leading_edge(drivers.leading_edge)
        .with_poll_interval_ms(interval.saturating_mul(1000))
        .with_immediate(true)
        .on_error(Arc::new(|error| eprintln!("Error: {error:#}")))
        .on_driver(Arc::new(move |status| {
            match status.driver {
                ai_hist::watch::WatchDriver::FsEvents => println!(
                    "Watching {} session root(s) for changes (debounce {}ms, {}s backstop; Ctrl-C to stop)...",
                    status.watched.len(),
                    drivers.debounce_ms,
                    ai_hist::watch::DEFAULT_SLOW_POLL_MS / 1000
                ),
                ai_hist::watch::WatchDriver::Polling if remote_only => println!(
                    "Watching remote connectors every {interval}s (Ctrl-C to stop)..."
                ),
                ai_hist::watch::WatchDriver::Polling => {
                    println!("Watching every {interval}s (Ctrl-C to stop)...")
                }
            }
            // Saying which roots are uncovered is the difference between "live
            // capture is on" and "live capture is on for the providers that
            // were installed when you started it".
            if !status.pending.is_empty() {
                println!(
                    "  not watched yet (retried every {}s): {}",
                    ai_hist::watch::DEFAULT_SLOW_POLL_MS / 1000,
                    status
                        .pending
                        .iter()
                        .map(|path| path.display().to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
        }));
    if !remote_only {
        // Re-derived on the backstop, so a root whose name could not have
        // been known at startup is still reached; the pending-retry path
        // alone covers only roots that were named but missing.
        watch = watch.with_roots_refresh(Arc::new(|| watch_roots_for_scope(SessionScope::Local)));
    }
    watch.run().map(|_| ())
}

/// The roots watch installs for a scope.
///
/// A remote-scoped watch installs none. Local provider roots would otherwise
/// select the filesystem-event driver, and every local Claude or Codex write —
/// which a remote-only run is not collecting at all — would fire the remote
/// connectors, plus the 30s backstop on top. The user asked for remote at
/// `--interval`; that is what they get.
pub(crate) fn watch_roots_for_scope(scope: SessionScope) -> Vec<ai_hist::discover::WatchRoot> {
    if scope == SessionScope::Remote {
        return Vec::new();
    }
    sync_watch_roots(&home_dir(), &default_opencode_db_path())
}

/// `ingest --hook <harness>`: read one lifecycle-hook payload from stdin and
/// ingest the transcript it names.
///
/// Never returns `Err`. A hook runs inside the agent's tool call, and a
/// non-zero exit there is a failed tool call — so a missing transcript, an
/// unparseable payload, or a locked database are all reported and shrugged off.
/// `--quiet` silences the reporting, not the shrug.
pub(crate) fn run_hook_ingest(db_path: &Path, hook: &str, quiet: bool, json: bool) -> Result<()> {
    let note = |message: String| {
        if !quiet {
            eprintln!("ai-hist ingest: {message}");
        }
    };
    if !ai_hist::HOOK_HARNESSES.contains(&hook) {
        note(format!(
            "unsupported hook harness '{hook}'; known: {}",
            ai_hist::HOOK_HARNESSES.join(", ")
        ));
        return Ok(());
    }
    let mut payload = String::new();
    if let Err(error) = std::io::Read::read_to_string(&mut std::io::stdin(), &mut payload) {
        note(format!("could not read the hook payload: {error}"));
        return Ok(());
    }
    if payload.trim().is_empty() {
        note("empty hook payload; nothing to do".into());
        return Ok(());
    }
    let parsed: serde_json::Value = match serde_json::from_str(&payload) {
        Ok(value) => value,
        Err(error) => {
            note(format!("hook payload is not JSON: {error}"));
            return Ok(());
        }
    };
    // Mirrors the harness contract: a payload with no `session_id` is not a
    // session lifecycle event we can attribute, so it is ignored rather than
    // guessed at.
    let Some(session_id) = parsed
        .get("session_id")
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        note("hook payload has no session_id; ignoring".into());
        return Ok(());
    };
    let transcript = parsed
        .get("transcript_path")
        .and_then(serde_json::Value::as_str)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from);

    let outcome = match &transcript {
        // Some hook events elide `transcript_path`. Falling back to a forced
        // sweep still makes progress rather than dropping the event: forced,
        // because the hook fired precisely because something just changed.
        None => {
            note("hook payload has no transcript_path; running a full sweep".into());
            sync_tick_at(
                db_path,
                SessionScope::Local,
                &remote::SourceConnectorSelection::default(),
                SyncOutput::Silent,
                true,
            )
            .map(|tick| {
                serde_json::json!({
                    "source": hook,
                    "status": if tick.swept { "swept" } else { "skipped" },
                })
            })
        }
        // The payload names both the session and the file. Passing the
        // session through is what lets the ingest refuse a pairing the two
        // disagree about, rather than hydrating whatever the file turns out
        // to be.
        Some(path) => ai_hist::ingest_transcript_at(db_path, hook, path, Some(session_id), true)
            .and_then(|report| Ok(serde_json::to_value(&report)?)),
    };
    match outcome {
        Ok(report) => {
            // `--quiet` outranks `--json`. A hook's contract is "exit 0, say
            // nothing"; a caller passing both asked for silence and for a
            // shape to parse if anything *is* said, and silence is the
            // stronger of the two. Printing anyway would put JSON on the
            // stdout of a hook that was told to stay out of the way.
            match (quiet, json) {
                (true, _) => {}
                (false, true) => println!("{report}"),
                (false, false) => {
                    let status = report
                        .get("status")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("done");
                    eprintln!("ai-hist ingest: {hook} {status}");
                }
            }
        }
        Err(error) => note(format!("{error:#}")),
    }
    Ok(())
}

/// Resolve the absolute path of the running ai-hist binary so the git hook
/// invokes it directly rather than through a development launcher.
pub(crate) fn hook_binary() -> Result<PathBuf> {
    std::env::current_exe().context("could not resolve the ai-hist binary path for the git hook")
}
