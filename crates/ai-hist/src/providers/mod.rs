//! Internal admission seam for provider-owned acquisition. No runtime loading.
use crate::discover::WatchRoot;
use crate::hydrate::HydrateSessionOptions;
use crate::sources::catalog::{Discovery, LocalSource};
use crate::{MessageIdOrigin, NormalizedUsage, ProviderRoots, UsageAccounting, UsageError};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};

include!("generated_modules.rs");
mod acquisition;
pub(crate) mod file_history;
mod pi_usage;
pub(crate) mod shared_evidence;
mod sqlite;
mod sweep;
#[cfg(test)]
pub(crate) use acquisition::file_snapshot;
pub(crate) use acquisition::{
    sqlite_snapshot, validate_provider_path, AcquiredSession, AcquisitionContext,
};
pub(crate) use sweep::{qualify_source_fingerprint, sweep_generation};

/// Pi and Qwen distinguish an absent counter from an explicitly invalid null.
fn counter(v: &Value, key: &'static str) -> std::result::Result<Option<u64>, UsageError> {
    let Some(value) = v.get(key) else {
        return Ok(None);
    };
    value
        .as_u64()
        .map(Some)
        .ok_or_else(|| UsageError::NonIntegerCounter {
            field: key,
            value: value.to_string(),
        })
}

/// Provider code owns capability declarations beside the implementation.
#[derive(Clone, Copy)]
pub(crate) struct ProviderMetadata {
    pub markers: bool,
    pub message_ids: MessageIdOrigin,
    pub usage: Option<UsageRegistration>,
}
#[derive(Clone, Copy)]
pub(crate) struct UsageRegistration {
    pub accounting: UsageAccounting,
    pub normalize: fn(&Value) -> std::result::Result<Option<NormalizedUsage>, UsageError>,
    pub splits_requests: bool,
}

/// Snapshot readers return coverage counts. Catalog parsers also record
/// individual sessions rederived from byte zero in the live coverage tracker.
#[derive(Clone, Copy)]
pub(super) enum Sweep {
    Snapshot(fn(SweepContext<'_>) -> Result<SweepResult>),
    Parser(fn(SweepContext<'_>, &mut super::SweepCoverage) -> Result<usize>),
    Phased(
        fn(&mut super::SweepPhases<'_, '_>, Option<&super::path_scope::PathScope>) -> Result<()>,
    ),
}

/// All registered sweeps share one dispatch and checkpoint contract.
#[derive(Clone, Copy)]
pub(crate) struct ProviderAdapter {
    /// Must change when normalization changes on unchanged provider bytes.
    pub generation: &'static str,
    /// Captures immutable payload and its stamp together, after root validation.
    pub acquire:
        fn(&HydrateSessionOptions, &Path, &AcquisitionContext<'_>) -> Result<AcquiredSession>,
    /// Resolved exactly once when ProviderRoots is constructed.
    pub resolve_roots: fn(&Path, bool) -> ResolvedProviderRoots,
    /// Full or source-scoped sync. Writes only through the existing store APIs.
    pub(super) sweep: Sweep,
    /// Watch roots using the same root resolver as discovery/acquisition.
    pub watch_roots: fn(&ProviderRoots) -> Vec<WatchRoot>,
}

impl ProviderAdapter {
    pub(crate) fn uses_catalog_parser(&self) -> bool {
        !matches!(self.sweep, Sweep::Snapshot(_))
    }

    /// Catalog parsers keep their native snapshots, frozen root fields and
    /// repair policy. Only adapter-owned snapshots use acquire.
    const fn with_parser(sweep: Sweep, watch_roots: fn(&ProviderRoots) -> Vec<WatchRoot>) -> Self {
        Self {
            generation: "",
            acquire: |_, _, _| anyhow::bail!("session uses its catalog parser"),
            resolve_roots: |_, _| ResolvedProviderRoots::default(),
            sweep,
            watch_roots,
        }
    }
}

/// Paths and identity provenance frozen together by one resolver invocation.
#[derive(Default)]
pub(crate) struct ResolvedProviderRoots {
    pub paths: Vec<PathBuf>,
    pub default_root: Option<PathBuf>,
    /// Invalid configuration is frozen with the paths and reported by acquisition.
    pub error: Option<String>,
}
impl From<Vec<PathBuf>> for ResolvedProviderRoots {
    fn from(paths: Vec<PathBuf>) -> Self {
        Self {
            paths,
            ..Self::default()
        }
    }
}
pub(crate) type ProviderRootMaps = (
    std::collections::BTreeMap<String, Vec<PathBuf>>,
    std::collections::BTreeMap<String, PathBuf>,
    std::collections::BTreeMap<String, String>,
);

pub(crate) struct SweepContext<'a> {
    pub conn: &'a Connection,
    pub state: &'a mut Map<String, Value>,
    pub roots: &'a ProviderRoots,
    /// Optional changed paths; None requests the complete source.
    pub paths: Option<&'a crate::ingest::path_scope::PathScope>,
    pub repairs: &'a crate::ingest::SweepRepairs,
}
#[derive(Default)]
pub(crate) struct SweepResult {
    pub inserted: usize,
    /// Partial per-file failure forbids caching a complete-source fingerprint.
    pub unread: u64,
}

struct Registration {
    id: &'static str,
    metadata: ProviderMetadata,
    adapter: Option<ProviderAdapter>,
}
include!("generated_registry.rs");

pub(crate) fn metadata(id: &str) -> Option<&'static ProviderMetadata> {
    Some(&REGISTRATIONS.iter().find(|r| r.id == id)?.metadata)
}
pub(crate) fn sweep_adapter(id: &str) -> Option<&'static ProviderAdapter> {
    REGISTRATIONS.iter().find(|r| r.id == id)?.adapter.as_ref()
}
/// Snapshot adapters also own root resolution and normalization generations.
pub(crate) fn adapter(id: &str) -> Option<&'static ProviderAdapter> {
    sweep_adapter(id).filter(|a| !a.uses_catalog_parser())
}
pub(crate) fn adapters() -> impl Iterator<Item = (&'static str, &'static ProviderAdapter)> {
    REGISTRATIONS
        .iter()
        .filter_map(|r| Some((r.id, r.adapter.as_ref()?)))
        .filter(|(_, a)| !a.uses_catalog_parser())
}

pub(crate) fn repairable_event_sources() -> rusqlite::types::Value {
    repairable_json(false)
}

pub(crate) fn replayable_history_sources() -> rusqlite::types::Value {
    repairable_json(true)
}

fn repairable_json(history: bool) -> rusqlite::types::Value {
    let ids: Vec<_> = REGISTRATIONS
        .iter()
        .map(|r| r.id)
        .filter(|id| can_repair_source(id, history))
        .collect();
    rusqlite::types::Value::Text(serde_json::to_string(&ids).unwrap_or_else(|_| "[]".into()))
}

/// The destination marker can only guard rows a sweep can put back. Muse
/// rereads whole transcript trees for short events, including subagents.
/// Only the store readers can also replay native history and markers.
pub(crate) fn can_repair_source(source: &str, history: bool) -> bool {
    const EVENTS: &[&str] = &["claude", "codex", "opencode", "muse", "devin"];
    const HISTORY: &[&str] = &["devin", "opencode"];
    if adapter(source).is_none() {
        return (if history { HISTORY } else { EVENTS }).contains(&source);
    }
    if !history {
        return true;
    }
    let kinds = crate::declared_evidence_kinds(source);
    kinds.contains(&crate::EvidenceKind::History)
        || kinds.contains(&crate::EvidenceKind::SessionMarker)
}

const USAGE_COUNT: usize = {
    let mut count = 0;
    let mut i = 0;
    while i < REGISTRATIONS.len() {
        if REGISTRATIONS[i].metadata.usage.is_some() {
            count += 1;
        }
        i += 1;
    }
    count
};
const USAGE_IDS: [&str; USAGE_COUNT] = {
    let mut ids = [""; USAGE_COUNT];
    let mut i = 0;
    let mut next = 0;
    while i < REGISTRATIONS.len() {
        if REGISTRATIONS[i].metadata.usage.is_some() {
            ids[next] = REGISTRATIONS[i].id;
            next += 1;
        }
        i += 1;
    }
    ids
};
pub(crate) const NORMALIZABLE_SOURCES: &[&str] = &USAGE_IDS;

/// Resolve an explicit override only while constructing ProviderRoots.
pub(crate) fn resolve_root(home: &Path, use_env: bool, env: &str, relative: &str) -> PathBuf {
    resolve_root_value(
        home,
        use_env.then(|| std::env::var_os(env)).flatten(),
        relative,
    )
}
fn resolve_root_value(home: &Path, value: Option<std::ffi::OsString>, relative: &str) -> PathBuf {
    value
        .filter(|v| !v.to_string_lossy().trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(relative))
}
pub(crate) fn resolve_roots(home: &Path, use_env: bool) -> ProviderRootMaps {
    let mut paths = std::collections::BTreeMap::new();
    let mut defaults = std::collections::BTreeMap::new();
    let mut errors = std::collections::BTreeMap::new();
    for (id, adapter) in adapters() {
        let resolved = (adapter.resolve_roots)(home, use_env);
        if let Some(error) = resolved.error {
            errors.insert(id.to_owned(), error);
        }
        if let Some(default) = resolved.default_root {
            defaults.insert(id.to_owned(), default);
        }
        paths.insert(id.to_owned(), resolved.paths);
    }
    (paths, defaults, errors)
}

fn discovery_watch_roots(local: &LocalSource, roots: &ProviderRoots) -> Vec<WatchRoot> {
    let Discovery::Provider(build) = local.discovery;
    crate::discover::watch_roots(
        &[build()],
        &crate::discover::ProviderRoots {
            home: &roots.home,
            claude: &roots.claude,
            codex: &roots.codex,
            grok: &roots.grok,
            muse: &roots.muse,
            devin: &roots.devin,
            opencode_db: &roots.opencode_db,
            opencode_db_pinned: roots.opencode_db_pinned,
        },
    )
}

/// A provider-only normalization upgrade resets the hydration byte cursor as
/// well as invalidating its content stamp, without a global parser bump.
pub(crate) fn generation_changed(source: &str, previous: Option<&str>) -> bool {
    adapter(source).is_some_and(|a| {
        previous.is_some_and(|stamp| !stamp.starts_with(&format!("{}:", a.generation)))
    })
}

#[test]
fn catalog_parser_sweeps_watch_the_frozen_roots_and_sidecars() {
    use super::source_watch_roots;
    let r = ProviderRoots::from_home("home".into(), "db".into())
        .with_codex_sqlite_home("sqlite".into());
    let watches = |id| source_watch_roots(id, &r);
    let log = WatchRoot::file(r.grok.join("logs/unified.jsonl"));
    let sessions = WatchRoot::tree(r.grok.join("sessions"));
    let exports = WatchRoot::directory(r.devin.join("transcripts"));
    assert_eq!(
        watches("codex"),
        [
            WatchRoot::tree(r.codex.join("archived_sessions")),
            WatchRoot::file(r.codex.join("history.jsonl")),
            WatchRoot::file(r.codex.join("session_index.jsonl")),
            WatchRoot::tree(r.codex.join("sessions")),
            WatchRoot::directory_of("sqlite", crate::discover::WatchEntries::CodexStores),
        ]
    );
    assert_eq!(watches("grok"), [log, sessions]);
    assert_eq!(watches("muse"), [WatchRoot::tree(&r.muse)]);
    assert_eq!(watches("devin"), [WatchRoot::directory(&r.devin), exports]);
}
