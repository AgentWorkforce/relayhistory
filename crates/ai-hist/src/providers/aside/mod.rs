//! Passive Aside desktop task history from each account's `bayside.sqlite`
//! event store. Off by default: it records browsing on signed-in sites, so a
//! person opts in with `AI_HIST_ASIDE=1` or explicit provider roots. No agent
//! process, account file, credential or model access. See
//! plans/history-providers/aside.md.
use super::*;
use crate::discover::{Candidate, DiscoveryEnv, ScanEnv, ShallowSession, ShallowSessionProvider};
use crate::hydrate::{IngestOutcome, SelectedIngest, SelectedIngestResult};
use crate::sources::catalog::{Discovery, Fixtures, Hydration, LocalSource, Relationships};
use crate::EvidenceKind;
mod normalize;
mod roots;
mod storage;
#[cfg(test)]
mod tests;
const ID: &str = "aside";
const GENERATION: &str = "aside_bayside_v1";
pub(crate) const LOCAL_SOURCE: LocalSource = LocalSource {
    id: ID,
    discovery: Discovery::Provider(|| Box::new(Provider)),
    hydration: Hydration::Parser(ingest),
    transcript_roots: |roots| roots.for_provider(ID).to_vec(),
    relationships: Relationships::NONE,
    resume: None,
    fixtures: Fixtures::Dir(ID),
};
pub(crate) const METADATA: ProviderMetadata = ProviderMetadata {
    markers: true,
    // Message IDs derive from the native per-session event sequence.
    message_ids: MessageIdOrigin::Synthesized,
    usage: Some(UsageRegistration {
        accounting: UsageAccounting::PerMessage,
        normalize: usage,
        splits_requests: false,
    }),
};
pub(crate) const ADAPTER: Option<ProviderAdapter> = Some(ProviderAdapter {
    generation: GENERATION,
    acquire: |options, path, context| storage::capture(context, path, &options.session_id),
    sweep: super::Sweep::Snapshot(sweep),
    resolve_roots: |home, use_env| roots::resolve_with(home, use_env, |key| std::env::var_os(key)),
    watch_roots: storage::watch_roots,
});
/// Pi counters plus Aside's recorded `reasoning` count. Reasoning is
/// reported alongside, never added to, the provider's totals.
fn usage(v: &Value) -> std::result::Result<Option<NormalizedUsage>, UsageError> {
    let Some(mut usage) = super::pi_usage::normalize(v)? else {
        return Ok(None);
    };
    let reasoning = super::counter(v, "reasoning")?;
    usage.reasoning_tokens = reasoning;
    usage.coverage.has_reasoning_tokens = reasoning.is_some();
    Ok(Some(usage))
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
    fn enumerate(&self, env: &DiscoveryEnv<'_>, limit: Option<usize>) -> Result<Vec<Candidate>> {
        storage::enumerate(&env.provider_roots, limit)
    }
    fn fingerprint_inputs(&self, env: &DiscoveryEnv<'_>) -> Result<Vec<Candidate>> {
        storage::fingerprint_inputs(&env.provider_roots)
    }
    fn read_shallow(
        &self,
        scan: &ScanEnv<'_>,
        _: Option<&Connection>,
        c: &Candidate,
    ) -> Result<Option<ShallowSession>> {
        storage::shallow(scan, c)
    }
}
fn ingest(ctx: SelectedIngest<'_>) -> Result<SelectedIngestResult> {
    let snapshot = ctx
        .provider_session
        .ok_or_else(|| anyhow::anyhow!("missing Aside snapshot"))?;
    let path = ctx
        .path
        .ok_or_else(|| anyhow::anyhow!("missing Aside database path"))?;
    normalize::write(ctx.conn, &snapshot.payload, path)?;
    Ok((
        IngestOutcome {
            records: snapshot.records,
            ..Default::default()
        },
        vec![],
        None,
    ))
}
fn sweep(ctx: SweepContext<'_>) -> Result<SweepResult> {
    let context = AcquisitionContext::new(ID, ctx.roots);
    let mut inserted = 0;
    let mut unread = 0;
    // WAL-only commits change the stamp; always re-read a coherent snapshot.
    for path in storage::databases(ctx.roots)? {
        if !storage::in_scope(&path, ctx.paths) {
            continue;
        }
        crate::ingest::check_capture_cancelled()?;
        let candidates = normalize::recorded(ctx.conn, &path)?;
        let scanned = match storage::scan(&context, &path, |id, result| {
            let payload = match result {
                Ok(payload) => payload,
                Err(error) => {
                    crate::ingest::check_capture_cancelled()?;
                    eprintln!("Aside {id}: {error:#}");
                    unread += 1;
                    return Ok(());
                }
            };
            let write = || -> Result<usize> {
                let tx = crate::store::immediate_transaction(ctx.conn)?;
                let count = normalize::write(&tx, &payload, &path)?;
                tx.commit()?;
                Ok(count)
            };
            match write() {
                Ok(count) => inserted += count,
                Err(error) => {
                    crate::ingest::check_capture_cancelled()?;
                    eprintln!("Aside {id}: {error:#}");
                    unread += 1;
                }
            }
            Ok(())
        }) {
            Ok(scanned) => scanned,
            Err(error) => {
                crate::ingest::check_capture_cancelled()?;
                eprintln!("Aside {}: {error:#}", path.display());
                unread += 1;
                continue;
            }
        };
        let retire = || -> Result<()> {
            let tx = crate::store::immediate_transaction(ctx.conn)?;
            normalize::retire_absent(&tx, &path, &candidates, &scanned)?;
            tx.commit()?;
            Ok(())
        };
        if let Err(error) = retire() {
            crate::ingest::check_capture_cancelled()?;
            eprintln!("Aside {} retirement: {error:#}", path.display());
            unread += 1;
        }
    }
    if unread == 0 {
        unread += retire_missing_databases(&ctx)?;
    }
    Ok(SweepResult { inserted, unread })
}

fn retire_missing_databases(ctx: &SweepContext<'_>) -> Result<u64> {
    // A missing configured root is unavailable, not proof of deletion.
    let mut stmt = ctx.conn.prepare(
        "SELECT DISTINCT raw_path FROM sessions WHERE source=?1 AND raw_path IS NOT NULL",
    )?;
    let paths = stmt
        .query_map([ID], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut unread = 0;
    for path in paths {
        let path = PathBuf::from(path);
        if !storage::in_scope(&path, ctx.paths) {
            continue;
        }
        let retire = || -> Result<()> {
            if storage::confirmed_missing(ctx.roots, &path)? {
                crate::ingest::check_capture_cancelled()?;
                let tx = crate::store::immediate_transaction(ctx.conn)?;
                let candidates = normalize::recorded(&tx, &path)?;
                let gone = storage::Scanned {
                    live: vec![],
                    dead: vec![],
                };
                normalize::retire_absent(&tx, &path, &candidates, &gone)?;
                tx.commit()?;
            }
            Ok(())
        };
        if let Err(error) = retire() {
            crate::ingest::check_capture_cancelled()?;
            eprintln!("Aside {} retirement: {error:#}", path.display());
            unread += 1;
        }
    }
    Ok(unread)
}
