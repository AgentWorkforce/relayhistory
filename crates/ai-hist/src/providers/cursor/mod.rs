//! Existing cursor registration. Chats with no transcript are also read from
//! Cursor's own chat store (`ingest::cursor_store`).
use super::{ProviderAdapter, Sweep};
use crate::discover::CursorProvider;
use crate::hydrate;
use crate::ingest::{cursor_store, sync_cursor_in};
use crate::sources::catalog::*;

pub(crate) const LOCAL_SOURCE: LocalSource = LocalSource {
    id: "cursor",
    discovery: Discovery::Provider(|| Box::new(CursorProvider)),
    hydration: Hydration::Parser(hydrate::ingest_selected_cursor),
    transcript_roots: |roots| {
        vec![
            roots.home.join(".cursor/projects"),
            roots.home.join(crate::ingest::cursor_store::CHATS_DIR),
        ]
    },
    // A subagent transcript is filed at `<parent>/subagents/<child>.jsonl`,
    // which names both ends; nothing in it records the agent type or spawn.
    relationships: Relationships {
        stable_child_identity: "always",
        records_agent_type: false,
        records_spawn_time: false,
        records_evidence_locator: true,
    },
    resume: Some(Resume {
        command: |sid| format!("cursor-agent --resume={sid}"),
        in_project: true,
    }),
    fixtures: Fixtures::Dir("cursor"),
};

pub(crate) const METADATA: super::ProviderMetadata = super::ProviderMetadata {
    markers: false,
    message_ids: crate::MessageIdOrigin::Mixed,
    usage: None,
};
pub(crate) const ADAPTER: Option<ProviderAdapter> = Some(ProviderAdapter::with_parser(
    Sweep::Parser(|ctx, coverage| {
        let home = &ctx.roots.home;
        let projects = home.join(".cursor/projects");
        // A transcript takes precedence over a chat store, and both take
        // precedence over a composer in the editor database.
        let transcripts = sync_cursor_in(ctx.conn, ctx.state, &projects, coverage, ctx.paths)?;
        let stores =
            cursor_store::sync_chat_stores_in(ctx.conn, ctx.state, home, coverage, ctx.paths)?;
        let composers = cursor_store::editor::sync_editor_composers_in(
            ctx.conn, ctx.state, home, coverage, ctx.paths,
        )?;
        Ok(transcripts + stores + composers)
    }),
    |roots| super::discovery_watch_roots(&LOCAL_SOURCE, roots),
));
