//! Existing claude registration; parser behavior is unchanged.
use super::{ProviderAdapter, Sweep};
use crate::discover::ClaudeProvider;
use crate::hydrate;
use crate::ingest::{
    capture_progress, check_capture_cancelled, evidence_probe, parse_claude_line, path_scope,
    sync_claude_session_metadata_with_repairs_and_coverage, sync_jsonl_incremental,
};
use crate::sources::catalog::*;

pub(crate) const LOCAL_SOURCE: LocalSource = LocalSource {
    id: "claude",
    discovery: Discovery::Provider(|| Box::new(ClaudeProvider)),
    hydration: Hydration::Parser(hydrate::ingest_selected_claude),
    transcript_roots: |roots| vec![roots.claude.join("projects")],
    // Claude subagent transcripts carry the parent's `sessionId`; only
    // provider versions that also emit a per-child `agentId` give the
    // child a stable identity.
    relationships: Relationships {
        stable_child_identity: "sometimes",
        records_agent_type: true,
        records_spawn_time: true,
        records_evidence_locator: true,
    },
    resume: Some(Resume {
        command: |sid| format!("claude --resume {sid}"),
        in_project: true,
    }),
    fixtures: Fixtures::Dir("claude"),
};

pub(crate) const METADATA: super::ProviderMetadata = super::ProviderMetadata {
    markers: true,
    message_ids: crate::MessageIdOrigin::Provider,
    usage: Some(super::UsageRegistration {
        accounting: crate::UsageAccounting::PerMessage,
        normalize: |value| crate::usage::normalize_legacy_usage("claude", value),
        splits_requests: true,
    }),
};
pub(crate) const ADAPTER: Option<ProviderAdapter> = Some(ProviderAdapter::with_parser(
    Sweep::Phased(|ctx, paths| {
        let history_path = ctx.roots.claude.join("history.jsonl");
        // One file. A transcript tick does not open it; the backstop does.
        if path_scope::file_in_scope(paths, &history_path) {
            capture_progress("claude-history", 0, None);
            check_capture_cancelled()?;
            let checkpoints = &mut *ctx.checkpoints;
            let history = sync_jsonl_incremental(
                ctx.conn,
                ctx.state,
                "claude",
                &history_path,
                parse_claude_line,
                &mut |in_progress| checkpoints.save(in_progress),
            );
            ctx.counted("claude", history);
        }
        capture_progress("claude", 0, None);
        check_capture_cancelled()?;
        // A full walk reads the unchanged-file evidence keys once. A
        // path-scoped tick keeps the point probe. Drop disarms the walk,
        // including when it unwinds.
        let projects = ctx.roots.claude.join("projects");
        let _guard =
            evidence_probe::Guard::arm_when_full(ctx.conn, paths, std::slice::from_ref(&projects));
        let metadata = sync_claude_session_metadata_with_repairs_and_coverage(
            ctx.conn,
            ctx.state,
            &projects,
            ctx.repairs,
            ctx.coverage,
            paths,
        );
        if ctx.report.capture("claude-metadata", metadata).is_some() {
            ctx.checkpoints.save(ctx.state);
        }
        Ok(())
    }),
    |roots| {
        let mut watches = super::discovery_watch_roots(&LOCAL_SOURCE, roots);
        watches.push(crate::discover::WatchRoot::file(
            roots.claude.join("history.jsonl"),
        ));
        watches
    },
));
