//! Single-transaction application of one classified discovery read window.

use super::*;

struct WindowWrites {
    rows: Vec<ShallowSession>,
    sessions: BTreeMap<(String, String), usize>,
    discovered: usize,
    discovered_by_source: BTreeMap<String, usize>,
    discovered_by_connector: BTreeMap<usize, usize>,
}

impl WindowWrites {
    fn new() -> Self {
        Self {
            rows: Vec::new(),
            sessions: BTreeMap::new(),
            discovered: 0,
            discovered_by_source: BTreeMap::new(),
            discovered_by_connector: BTreeMap::new(),
        }
    }

    fn record_row(&mut self, emitted_sessions: &BTreeSet<(String, String)>, row: ShallowSession) {
        let key = (row.source.clone(), row.session_id.clone());
        if emitted_sessions.contains(&key) {
            return;
        }
        match self.sessions.get(&key) {
            Some(&index) => self.rows[index] = row,
            None => {
                self.sessions.insert(key, self.rows.len());
                self.rows.push(row);
            }
        }
    }
}

pub(super) fn apply_window(
    env: &DiscoveryEnv<'_>,
    scan: &ScanEnv<'_>,
    entries: Vec<WindowEntry<'_>>,
    emitted_sessions: &BTreeSet<(String, String)>,
    summary: &mut DiscoverySummary,
) -> Result<Vec<ShallowSession>> {
    let conn = env.conn();
    let has_writes = entries
        .iter()
        .any(|entry| matches!(entry, WindowEntry::Read { .. }));
    let synchronous = if has_writes {
        Some(RelaxedSynchronous::new(conn)?)
    } else {
        None
    };
    if has_writes {
        conn.execute_batch("BEGIN IMMEDIATE")?;
    }
    let result = apply_window_entries(env, scan, entries, emitted_sessions, summary);
    let writes = match finalize_window_transaction(conn, has_writes, result) {
        Ok(writes) => writes,
        Err(error) => {
            drop(synchronous);
            return Err(error);
        }
    };
    drop(synchronous);
    summary.discovered += writes.discovered;
    for (source, discovered) in writes.discovered_by_source {
        if let Some(entry) = summary.providers.get_mut(&source) {
            entry.discovered += discovered;
        }
    }
    for (provider_index, discovered) in writes.discovered_by_connector {
        summary.connectors[provider_index].summary.discovered += discovered;
    }
    Ok(writes.rows)
}

fn finalize_window_transaction(
    conn: &Connection,
    has_writes: bool,
    result: Result<WindowWrites>,
) -> Result<WindowWrites> {
    let rollback = || {
        if has_writes {
            let _ = conn.execute_batch("ROLLBACK");
            observed_stamps::on_rollback(conn);
        }
    };
    let writes = match result {
        Ok(writes) => writes,
        Err(error) => {
            rollback();
            return Err(error);
        }
    };
    if let Err(error) = crate::ingest::check_capture_cancelled() {
        rollback();
        return Err(error);
    }
    if has_writes {
        if let Err(error) = crate::reconcile_claude_remote_relationships(conn) {
            rollback();
            return Err(error);
        }
        if let Err(error) = conn.execute_batch("COMMIT") {
            rollback();
            return Err(error.into());
        }
    }
    Ok(writes)
}

struct ReadItem<'a> {
    provider_index: usize,
    candidate: &'a Candidate,
    provider: &'a dyn ShallowSessionProvider,
    expected: String,
    result: Option<Result<Option<ShallowSession>>>,
}

fn apply_window_entries(
    env: &DiscoveryEnv<'_>,
    scan: &ScanEnv<'_>,
    entries: Vec<WindowEntry<'_>>,
    emitted_sessions: &BTreeSet<(String, String)>,
    summary: &mut DiscoverySummary,
) -> Result<WindowWrites> {
    let mut writes = WindowWrites::new();
    for entry in entries {
        crate::ingest::check_capture_cancelled()?;
        match entry {
            WindowEntry::Unchanged => {}
            WindowEntry::Cached(row) => writes.record_row(emitted_sessions, row),
            WindowEntry::Read {
                provider_index,
                candidate,
                provider,
                expected,
                result,
            } => apply_read_entry(
                env,
                scan,
                ReadItem {
                    provider_index,
                    candidate,
                    provider,
                    expected,
                    result,
                },
                emitted_sessions,
                summary,
                &mut writes,
            )?,
        }
    }
    Ok(writes)
}

fn apply_read_entry(
    env: &DiscoveryEnv<'_>,
    scan: &ScanEnv<'_>,
    mut item: ReadItem<'_>,
    emitted_sessions: &BTreeSet<(String, String)>,
    summary: &mut DiscoverySummary,
    writes: &mut WindowWrites,
) -> Result<()> {
    let conn = env.conn();
    let read = item
        .result
        .take()
        .unwrap_or_else(|| item.provider.read_shallow(scan, Some(conn), item.candidate));
    let session = match read {
        Ok(Some(session)) => session,
        Ok(None) => {
            observed_stamps::record_non_session(
                conn,
                item.provider,
                item.candidate.source,
                &item.candidate.locator,
                &item.expected,
            )?;
            return Ok(());
        }
        Err(error) => {
            push_candidate_diagnostic(summary, item.provider, item.candidate, format!("{error:#}"));
            return Ok(());
        }
    };
    if session.source != item.provider.source()
        || session.session_id.is_empty()
        || item
            .candidate
            .session_id
            .as_ref()
            .is_some_and(|id| id != &session.session_id)
    {
        push_candidate_diagnostic(
            summary,
            item.provider,
            item.candidate,
            "source connector returned an empty or mismatched session identity".to_string(),
        );
        return Ok(());
    }
    persist_discovered_session(env, &item, session, emitted_sessions, writes)
}

fn push_candidate_diagnostic(
    summary: &mut DiscoverySummary,
    provider: &dyn ShallowSessionProvider,
    candidate: &Candidate,
    error: String,
) {
    summary.diagnostics.push(DiscoveryDiagnostic {
        connector_id: Some(provider.connector_id().into()),
        connector_instance: Some(provider.connector_instance().into()),
        location: Some(provider.location()),
        source: candidate.source.to_string(),
        locator: Some(candidate.locator.clone()),
        error,
    });
}

fn persist_discovered_session(
    env: &DiscoveryEnv<'_>,
    item: &ReadItem<'_>,
    mut session: ShallowSession,
    emitted_sessions: &BTreeSet<(String, String)>,
    writes: &mut WindowWrites,
) -> Result<()> {
    let conn = env.conn();
    claude_shallow::recover_hook_owner(env, item.provider, item.candidate, &mut session)?;
    session.source_stamp = Some(claude_shallow::stamp_for_row(env, item.provider, &session, &item.expected)?);
    session.discovery_state = "shallow".to_string();
    let row = upsert_shallow_session_in_transaction(
        conn,
        &session,
        item.provider.location(),
        Some(&env.provider_roots),
    )?;
    crate::observations::upsert_for_discovery(
        conn,
        &crate::observations::SessionObservation {
            key: observation_key(item.provider, &session.source, &session.session_id),
            raw_locator: Some(item.candidate.locator.clone()),
            source_stamp: session.source_stamp.clone(),
            discovery_state: session.discovery_state.clone(),
            access_state: "available".into(),
            updated_ms: now_ms(),
            first_prompt: session.first_prompt.clone(),
            last_assistant_text: session.last_assistant_text.clone(),
        },
    )?;
    observed_stamps::note_observation(
        conn,
        item.provider,
        item.candidate.source,
        &session.session_id,
        &item.candidate.locator,
    );
    let mut row = fetch_catalog_row(conn, &row.source, &row.session_id)?.unwrap_or(row);
    row.from_cache = false;
    observed_stamps::clear_non_session(
        conn,
        item.provider,
        item.candidate.source,
        &item.candidate.locator,
    )?;
    *writes
        .discovered_by_connector
        .entry(item.provider_index)
        .or_default() += 1;
    writes.discovered += 1;
    *writes
        .discovered_by_source
        .entry(item.candidate.source.to_string())
        .or_default() += 1;
    writes.record_row(emitted_sessions, row);
    Ok(())
}

