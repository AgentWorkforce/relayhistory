//! Windowed shallow discovery pass engine.
//!
//! Decomposes the pass into four explicit stages:
//! 1. Provider identity validation and candidate enumeration (`prepare_pass`)
//! 2. Serial catalog classification into a bounded read window (`classify_read_window`)
//! 3. Parallel filesystem reads (`cached_reads::read_files`)
//! 4. Single-transaction window write application and ordered row emission (`apply_window`)

use super::*;

pub(super) fn discover_sessions_with_worker_limit(
    env: &DiscoveryEnv<'_>,
    options: &DiscoverOptions,
    providers: &[&dyn ShallowSessionProvider],
    mut on_row: impl FnMut(&ShallowSession),
    worker_limit: usize,
    identity: IdentityRefresh,
) -> Result<DiscoverySummary> {
    let _protected_folders = crate::protected_folder::guard(options.skip_protected_folder_identity);
    crate::project_identity::begin_acquisition_pass();
    validate_provider_identities(providers)?;
    let _pass_guards = providers
        .iter()
        .map(|provider| provider.begin_discovery_pass())
        .collect::<Result<Vec<_>>>()?;
    let conn = env.conn();
    let mut summary = initial_summary(options, providers);
    let mut candidates = enumerate_candidates(env, options, providers, &mut summary)?;
    candidates.sort_by(|(_, a), (_, b)| {
        b.recency_hint_ms
            .cmp(&a.recency_hint_ms)
            .then_with(|| a.source.cmp(b.source))
            .then_with(|| a.locator.cmp(&b.locator))
    });
    let _observed =
        observed_stamps::Guard::arm(conn, env.path_scope(), options.limit, candidates.len());
    let limit = options.limit.unwrap_or(usize::MAX);
    let mut emitted = 0usize;
    let mut emitted_sessions: BTreeSet<(String, String)> = BTreeSet::new();
    let claude_files = env.claude_files.borrow().clone();
    let mut scan = env.scan();
    scan.claude_files = claude_files.as_deref();
    let mut position = 0usize;

    while position < candidates.len() {
        crate::ingest::check_capture_cancelled()?;
        let window_cap = observed_stamps::read_window(emitted, limit);
        let plan = WindowPlan {
            env,
            providers,
            emitted,
            limit,
            emitted_sessions: &emitted_sessions,
            identity,
        };
        let mut entries =
            classify_window_entries(&plan, &candidates, &mut position, window_cap, &mut summary)?;
        cached_reads::read_files(&mut entries, &scan, worker_limit)?;
        crate::ingest::check_capture_cancelled()?;
        let window_rows = window_apply::apply_window(env, &scan, entries, &emitted_sessions, &mut summary)?;
        emit_window_rows(
            conn,
            window_rows,
            &mut emitted_sessions,
            &mut emitted,
            &mut on_row,
        )?;
    }

    identity.refresh(env.conn);
    summary.counters = env.counters();
    Ok(summary)
}

fn validate_provider_identities(providers: &[&dyn ShallowSessionProvider]) -> Result<()> {
    let mut identities = std::collections::HashSet::new();
    for provider in providers {
        observation_key(*provider, provider.source(), "validation").validate()?;
        anyhow::ensure!(
            identities.insert((
                provider.source(),
                provider.location().as_str(),
                provider.connector_id(),
                provider.connector_instance()
            )),
            "INVALID_ARGUMENT: duplicate source connector instance"
        );
    }
    Ok(())
}

fn initial_summary(
    options: &DiscoverOptions,
    providers: &[&dyn ShallowSessionProvider],
) -> DiscoverySummary {
    let mut locations_run: BTreeSet<&'static str> = BTreeSet::new();
    for provider in providers {
        locations_run.insert(provider.location().as_str());
    }
    DiscoverySummary {
        contract_version: SESSION_CATALOG_CONTRACT_VERSION,
        scope: options.scope,
        exempt_sources: DISCOVERY_EXEMPTIONS.to_vec(),
        connectors: providers
            .iter()
            .map(|provider| ConnectorSummary {
                source: provider.source().into(),
                location: provider.location(),
                connector_id: provider.connector_id().into(),
                connector_instance: provider.connector_instance().into(),
                summary: ProviderSummary::default(),
            })
            .collect(),
        locations_run: locations_run.into_iter().map(str::to_string).collect(),
        ..Default::default()
    }
}

fn enumerate_candidates(
    env: &DiscoveryEnv<'_>,
    options: &DiscoverOptions,
    providers: &[&dyn ShallowSessionProvider],
    summary: &mut DiscoverySummary,
) -> Result<Vec<(usize, Candidate)>> {
    let mut candidates = Vec::new();
    let mut failed_providers = 0usize;
    for (provider_index, provider) in providers.iter().enumerate() {
        crate::ingest::check_capture_cancelled()?;
        let entry = summary
            .providers
            .entry(provider.source().to_string())
            .or_default();
        match provider.enumerate(env, options.limit) {
            Ok(found) => {
                if found.iter().any(|c| c.source != provider.source()) {
                    anyhow::bail!(
                        "source connector '{}' returned a mismatched candidate source",
                        provider.connector_id()
                    );
                }
                entry.candidates += found.len();
                summary.connectors[provider_index].summary.candidates += found.len();
                env.note_candidates(found.len() as u64);
                candidates.extend(found.into_iter().map(|c| (provider_index, c)));
            }
            Err(error) => {
                entry.failed = true;
                summary.connectors[provider_index].summary.failed = true;
                failed_providers += 1;
                summary.diagnostics.push(DiscoveryDiagnostic {
                    connector_id: Some(provider.connector_id().into()),
                    connector_instance: Some(provider.connector_instance().into()),
                    location: Some(provider.location()),
                    source: provider.source().to_string(),
                    locator: None,
                    error: format!("{error:#}"),
                });
            }
        }
    }
    if !providers.is_empty() && failed_providers == providers.len() {
        summary.counters = env.counters();
        return Err(AllProvidersFailed {
            summary: std::mem::take(summary),
        }
        .into());
    }
    Ok(candidates)
}

fn record_skipped(
    env: &DiscoveryEnv<'_>,
    summary: &mut DiscoverySummary,
    source: &str,
    provider_index: usize,
) {
    env.note_skipped();
    summary.skipped_unchanged += 1;
    if let Some(entry) = summary.providers.get_mut(source) {
        entry.skipped_unchanged += 1;
        summary.connectors[provider_index].summary.skipped_unchanged += 1;
    }
}

fn lookup_unchanged_entry<'c>(
    env: &DiscoveryEnv<'_>,
    provider: &dyn ShallowSessionProvider,
    candidate: &Candidate,
    expected: &str,
    identity: IdentityRefresh,
) -> Result<Option<WindowEntry<'c>>> {
    let conn = env.conn();
    let observed = observed_stamps::observed_candidate_stamp(conn, provider, candidate)?;
    let Some((id, stamp)) = super::claude_shallow::preferred_cached_owner(env, provider, candidate, observed)?
    else {
        return Ok(None);
    };
    if !observed_stamps::matches(
        env.fresh_paths, stamp.as_deref(), expected, provider, candidate,
    ) {
        return Ok(None);
    }
    match identity {
        IdentityRefresh::Sweep => Ok(Some(WindowEntry::Unchanged)),
        IdentityRefresh::Streamed | IdentityRefresh::ExactPaths => {
            match identity.cached_row(conn, candidate.source, &id)? {
                Some(mut cached) => {
                    cached.source_stamp = stamp;
                    upgrade_cached_project_identity(conn, &mut cached)?;
                    Ok(Some(WindowEntry::Cached(cached)))
                }
                None => Ok(None),
            }
        }
    }
}

struct WindowPlan<'a, 'c> {
    env: &'a DiscoveryEnv<'a>,
    providers: &'a [&'c dyn ShallowSessionProvider],
    emitted: usize,
    limit: usize,
    emitted_sessions: &'a BTreeSet<(String, String)>,
    identity: IdentityRefresh,
}

fn classify_window_entries<'c>(
    plan: &WindowPlan<'_, 'c>,
    candidates: &'c [(usize, Candidate)],
    position: &mut usize,
    window_cap: usize,
    summary: &mut DiscoverySummary,
) -> Result<Vec<WindowEntry<'c>>> {
    let conn = plan.env.conn();
    let mut entries: Vec<WindowEntry<'c>> = Vec::new();
    let mut potential = 0usize;
    while *position < candidates.len() && potential < window_cap {
        crate::ingest::check_capture_cancelled()?;
        let (provider_index, candidate) = &candidates[*position];
        *position += 1;
        if plan.emitted >= plan.limit
            && !candidate.session_id.as_ref().is_some_and(|id| {
                plan.emitted_sessions
                    .contains(&(candidate.source.to_string(), id.clone()))
            })
        {
            continue;
        }
        let provider = plan.providers[*provider_index];
        let expected = stored_stamp(&candidate.stamp);
        if let Some(entry) =
            lookup_unchanged_entry(plan.env, provider, candidate, &expected, plan.identity)?
        {
            record_skipped(plan.env, summary, candidate.source, *provider_index);
            potential += 1;
            entries.push(entry);
            continue;
        }
        if observed_stamps::is_known_non_session(
            conn,
            provider,
            candidate.source,
            &candidate.locator,
            &expected,
        )? {
            record_skipped(plan.env, summary, candidate.source, *provider_index);
            continue;
        }
        plan.env.note_shallow_read();
        potential += 1;
        entries.push(WindowEntry::Read {
            provider_index: *provider_index,
            candidate,
            provider,
            expected,
            result: None,
        });
    }
    Ok(entries)
}

fn emit_window_rows(
    conn: &Connection,
    window_rows: Vec<ShallowSession>,
    emitted_sessions: &mut BTreeSet<(String, String)>,
    emitted: &mut usize,
    on_row: &mut impl FnMut(&ShallowSession),
) -> Result<()> {
    for row in window_rows {
        crate::ingest::check_capture_cancelled()?;
        emitted_sessions.insert((row.source.clone(), row.session_id.clone()));
        *emitted += 1;
        let changes_before = conn.total_changes();
        on_row(&row);
        observed_stamps::after_emit(conn, changes_before);
    }
    crate::ingest::check_capture_cancelled()?;
    Ok(())
}
