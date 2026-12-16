//! Passive Claude Desktop Cowork chats. Manifest and transcript form one snapshot.
use super::*;
use crate::discover::{Candidate, DiscoveryEnv, ScanEnv, ShallowSession, ShallowSessionProvider};
use crate::hydrate::{IngestOutcome, SelectedIngest, SelectedIngestResult};
use crate::sources::catalog::{Discovery, Fixtures, Hydration, LocalSource, Relationships};
use crate::EvidenceKind;
use anyhow::Context;
use storage::snapshot;

mod normalize;
mod storage;
#[cfg(test)]
mod tests;
const ID: &str = "claude-cowork";
const GENERATION: &str = "claude_cowork_v3";
pub(crate) const LOCAL_SOURCE: LocalSource = LocalSource {
    id: ID,
    discovery: Discovery::Provider(|| Box::new(Provider)),
    hydration: Hydration::Parser(ingest),
    transcript_roots: |r| r.for_provider(ID).to_vec(),
    relationships: Relationships::NONE,
    resume: None,
    fixtures: Fixtures::Dir(ID),
};
pub(crate) const METADATA: ProviderMetadata = ProviderMetadata {
    markers: true,
    message_ids: MessageIdOrigin::Provider,
    usage: None,
};
pub(crate) const ADAPTER: Option<ProviderAdapter> = Some(ProviderAdapter {
    generation: GENERATION,
    acquire,
    sweep: super::Sweep::Snapshot(sweep),
    resolve_roots,
    watch_roots: |r| {
        r.for_provider(ID)
            .iter()
            .cloned()
            .map(WatchRoot::tree)
            .collect()
    },
});

fn resolve_roots(home: &Path, use_env: bool) -> ResolvedProviderRoots {
    let base = if cfg!(target_os = "macos") {
        home.join("Library/Application Support")
    } else if cfg!(windows) {
        use_env
            .then(|| std::env::var_os("APPDATA"))
            .flatten()
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| home.join("AppData/Roaming"))
    } else {
        home.join(".config")
    };
    let root = base.join("Claude/local-agent-mode-sessions");
    ResolvedProviderRoots {
        paths: if use_env
            && std::env::var_os("AI_HIST_CLAUDE_COWORK").as_deref()
                == Some(std::ffi::OsStr::new("1"))
        {
            vec![root.clone()]
        } else {
            Vec::new()
        },
        default_root: Some(root),
        error: None,
    }
}
struct Provider;
impl ShallowSessionProvider for Provider {
    fn source(&self) -> &'static str {
        ID
    }
    fn evidence_kinds(&self) -> &'static [EvidenceKind] {
        &[
            EvidenceKind::History,
            EvidenceKind::SessionEvent,
            EvidenceKind::ToolCall,
            EvidenceKind::SessionMarker,
        ]
    }
    fn enumerate(&self, env: &DiscoveryEnv<'_>, _: Option<usize>) -> Result<Vec<Candidate>> {
        storage::enumerate(env)
    }
    fn read_access(&self) -> crate::discover::ShallowReadAccess {
        // Native identity ownership must be checked against each preceding
        // catalog write, including two files in a fresh discovery run.
        crate::discover::ShallowReadAccess::Catalog
    }
    fn read_shallow(
        &self,
        scan: &ScanEnv<'_>,
        conn: Option<&Connection>,
        c: &Candidate,
    ) -> Result<Option<ShallowSession>> {
        let row = storage::shallow(scan, c)?;
        if let Some(conn) = conn {
            normalize::check_identity(conn, &row.session_id, Path::new(&c.locator))?;
        }
        Ok(Some(row))
    }
}
fn acquire(
    options: &HydrateSessionOptions,
    path: &Path,
    context: &AcquisitionContext<'_>,
) -> Result<AcquiredSession> {
    let result = snapshot(path, context)?;
    anyhow::ensure!(
        result.payload["manifest"]["cliSessionId"].as_str() == Some(&options.session_id),
        "SESSION_SOURCE_MISMATCH: Cowork native identity changed"
    );
    Ok(result)
}
fn ingest(ctx: SelectedIngest<'_>) -> Result<SelectedIngestResult> {
    let snapshot = ctx
        .provider_session
        .context("Cowork acquisition snapshot missing")?;
    normalize::write(
        ctx.conn,
        &snapshot.payload,
        ctx.path.context("Cowork path missing")?,
    )?;
    let diagnostics = if snapshot.payload["partial"] == true {
        vec![crate::hydrate::HydrationDiagnostic {
            code: "COWORK_PARTIAL_TAIL".into(),
            message: "Deferred incomplete final JSONL record; prior evidence retained".into(),
            duration_ms: None,
            source_bytes: Some(snapshot.bytes),
            records_parsed: Some(snapshot.records),
        }]
    } else {
        Vec::new()
    };
    Ok((
        IngestOutcome {
            records: snapshot.records,
            ..Default::default()
        },
        diagnostics,
        None,
    ))
}
fn cache_hit(
    conn: &Connection,
    candidate: &Candidate,
    previous: &Value,
    repairs: &crate::ingest::SweepRepairs,
) -> Result<bool> {
    let Some(sid) = previous["sid"].as_str() else {
        return Ok(false);
    };
    if previous["stamp"].as_str() != Some(&candidate.stamp)
        || previous["generation"].as_str() != Some(GENERATION)
        || repairs.contains(ID, sid)
    {
        return Ok(false);
    }
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE source='claude-cowork' AND session_id=?1)",
        [sid],
        |row| row.get(0),
    )?)
}
fn sweep(ctx: SweepContext<'_>) -> Result<SweepResult> {
    let env = DiscoveryEnv::with_provider_roots(ctx.conn, ctx.roots.clone())
        .with_path_scope(ctx.paths.cloned());
    let mut result = SweepResult::default();
    let cache_key = "claude-cowork_file_stamps";
    let mut cache = ctx
        .state
        .get(cache_key)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let candidates = Provider.enumerate(&env, None)?;
    if ctx.paths.is_none() {
        let visited: std::collections::BTreeSet<_> =
            candidates.iter().map(|c| c.locator.as_str()).collect();
        cache.retain(|path, _| visited.contains(path.as_str()));
    }
    for candidate in candidates {
        crate::ingest::check_capture_cancelled()?;
        if candidate.session_id.is_none() {
            result.unread += 1;
            cache.remove(&candidate.locator);
            continue;
        }
        let path = Path::new(&candidate.locator);
        let generation = GENERATION;
        if let Some(previous) = cache.get(&candidate.locator) {
            if cache_hit(ctx.conn, &candidate, previous, ctx.repairs)? {
                continue;
            }
        }
        let ingest = || -> Result<(usize, bool, String)> {
            let snapshot = snapshot(path, &AcquisitionContext::new(ID, ctx.roots))?;
            let tx = crate::store::immediate_transaction(ctx.conn)?;
            let inserted = normalize::write(&tx, &snapshot.payload, path)?;
            tx.commit()?;
            Ok((
                inserted,
                snapshot.payload["partial"] == true,
                snapshot.payload["manifest"]["cliSessionId"]
                    .as_str()
                    .context("Missing CLI id")?
                    .to_owned(),
            ))
        };
        match ingest() {
            Ok((n, partial, sid)) => {
                if partial {
                    cache.remove(&candidate.locator);
                } else {
                    cache.insert(candidate.locator.clone(), serde_json::json!({"stamp": candidate.stamp, "generation": generation, "sid": sid}));
                }
                result.inserted += n;
                result.unread += u64::from(partial);
            }
            Err(error) => {
                crate::ingest::check_capture_cancelled()?;
                eprintln!("Cowork {}: {error:#}", path.display());
                cache.remove(&candidate.locator);
                result.unread += 1;
            }
        }
    }
    // A missing local transcript may be evicted while the chat survives.
    // Only a validated replacement snapshot can retire evidence.
    ctx.state.insert(cache_key.into(), Value::Object(cache));
    Ok(result)
}
