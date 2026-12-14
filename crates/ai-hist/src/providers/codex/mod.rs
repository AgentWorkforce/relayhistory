//! Existing codex registration; parser behavior is unchanged.
use super::{ProviderAdapter, Sweep};
use crate::discover::CodexProvider;
use crate::hydrate;
use crate::ingest::{codex_thread_names, sync_codex_with_repairs_and_coverage};
use crate::sources::catalog::*;
pub(crate) mod sqlite;

pub(crate) const LOCAL_SOURCE: LocalSource = LocalSource {
    id: "codex",
    discovery: Discovery::Provider(|| Box::new(CodexProvider::default())),
    hydration: Hydration::Parser(hydrate::ingest_selected_codex),
    transcript_roots: |roots| {
        let mut paths = vec![
            roots.codex.join("sessions"),
            roots.codex.join("archived_sessions"),
        ];
        for store in ["state_5.sqlite", "thread_history_1.sqlite"] {
            for suffix in ["", "-wal", "-shm", "-journal"] {
                paths.push(roots.codex_sqlite_root().join(format!("{store}{suffix}")));
            }
        }
        paths
    },
    // Every Codex subagent rollout opens with its own thread id, and its
    // `session_meta` names the subagent type.
    relationships: Relationships {
        stable_child_identity: "always",
        records_agent_type: true,
        records_spawn_time: true,
        records_evidence_locator: true,
    },
    resume: Some(Resume {
        command: |sid| format!("codex resume {sid}"),
        in_project: false,
    }),
    fixtures: Fixtures::Dir("codex"),
};

pub(crate) fn watch_roots(
    codex: &std::path::Path,
    sqlite: &std::path::Path,
) -> Vec<crate::discover::WatchRoot> {
    use crate::discover::{WatchEntries, WatchRoot};
    vec![
        WatchRoot::tree(codex.join("sessions")),
        WatchRoot::tree(codex.join("archived_sessions")),
        WatchRoot::directory_of(sqlite, WatchEntries::CodexStores),
    ]
}

pub(crate) const METADATA: super::ProviderMetadata = super::ProviderMetadata {
    markers: true,
    message_ids: crate::MessageIdOrigin::Synthesized,
    usage: Some(super::UsageRegistration {
        accounting: crate::UsageAccounting::CumulativeDelta,
        normalize: |value| crate::usage::normalize_legacy_usage("codex", value),
        splits_requests: false,
    }),
};
pub(crate) const ADAPTER: Option<ProviderAdapter> = Some(ProviderAdapter::with_parser(
    Sweep::Parser(|ctx, coverage| {
        sync_codex_with_repairs_and_coverage(
            ctx.conn,
            ctx.state,
            ctx.roots,
            ctx.repairs,
            coverage,
            ctx.paths,
        )
    }),
    |roots| {
        use crate::discover::WatchRoot;
        let mut watches = watch_roots(&roots.codex, roots.codex_sqlite_root());
        watches.push(WatchRoot::file(roots.codex.join("history.jsonl")));
        // A rename moves only the thread-name index.
        watches.push(WatchRoot::file(codex_thread_names::session_index_path(
            &roots.codex,
        )));
        watches
    },
));
