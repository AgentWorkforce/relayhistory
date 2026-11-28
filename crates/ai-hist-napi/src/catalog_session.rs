//! Native catalog row exposed to JavaScript.

use napi_derive::napi;

/// Durable lifecycle state the harness keeps about a thread. Every field is
/// optional: absent means unknown, never `false`.
#[napi(object)]
pub struct SessionLifecycle {
    pub archived: Option<bool>,
    /// Unix milliseconds.
    pub archived_at_ms: Option<i64>,
    pub pinned: Option<bool>,
    pub hidden: Option<bool>,
    /// The session that spawned this one, as a catalog `sessionId`.
    pub parent_session_id: Option<String>,
    /// The session this one was forked from, as a catalog `sessionId`.
    pub forked_from_session_id: Option<String>,
    pub shared: Option<bool>,
    /// The harness records the title as set by the person, not generated.
    pub renamed: Option<bool>,
    pub compaction_count: Option<u32>,
    pub reasoning_effort: Option<String>,
}

impl From<ai_hist::SessionLifecycle> for SessionLifecycle {
    fn from(lifecycle: ai_hist::SessionLifecycle) -> Self {
        Self {
            archived: lifecycle.archived,
            archived_at_ms: lifecycle.archived_at_ms,
            pinned: lifecycle.pinned,
            hidden: lifecycle.hidden,
            parent_session_id: lifecycle.parent_session_id,
            forked_from_session_id: lifecycle.forked_from_session_id,
            shared: lifecycle.shared,
            renamed: lifecycle.renamed,
            compaction_count: lifecycle.compaction_count,
            reasoning_effort: lifecycle.reasoning_effort,
        }
    }
}

#[napi(object)]
pub struct CatalogSession {
    pub source: String,
    pub session_id: String,
    pub cwd: Option<String>,
    pub git_branch: Option<String>,
    pub first_activity_ms: Option<i64>,
    pub last_activity_ms: Option<i64>,
    pub first_prompt: Option<String>,
    pub last_assistant_text: Option<String>,
    /// The name the harness gave the session (Claude's title, Codex's thread
    /// name).
    pub title: Option<String>,
    /// Provider-native kind, such as Grok's `subagent`.
    pub session_kind: Option<String>,
    /// The name other sessions address this one by (Claude's `agent-name`,
    /// e.g. an Agent Relay worker's name).
    pub agent_name: Option<String>,
    /// Durable lifecycle state the harness keeps about the thread.
    pub lifecycle: SessionLifecycle,
    pub models: Vec<String>,
    pub originator: Option<String>,
    pub agent_version: Option<String>,
    pub repo_url: Option<String>,
    pub initial_commit: Option<String>,
    pub workspace_roots: Vec<String>,
    pub raw_path: Option<String>,
    pub source_stamp: Option<String>,
    pub discovery_state: String,
    /// Canonical project identity: `host/owner/repo`, or the working
    /// directory when no git remote resolves.
    pub project_key: Option<String>,
    /// `remote`, `path`, or `inherited`.
    pub project_key_method: Option<String>,
    pub locations: Vec<String>,
    pub from_cache: bool,
}

impl From<ai_hist::ShallowSession> for CatalogSession {
    fn from(session: ai_hist::ShallowSession) -> Self {
        Self {
            source: session.source,
            session_id: session.session_id,
            cwd: session.cwd,
            git_branch: session.git_branch,
            first_activity_ms: session.first_activity_ms,
            last_activity_ms: session.last_activity_ms,
            first_prompt: session.first_prompt,
            last_assistant_text: session.last_assistant_text,
            title: session.title,
            session_kind: session.session_kind,
            agent_name: session.agent_name,
            lifecycle: session.lifecycle.into(),
            models: session.models,
            originator: session.originator,
            agent_version: session.agent_version,
            repo_url: session.repo_url,
            initial_commit: session.initial_commit,
            workspace_roots: session.workspace_roots,
            raw_path: session.raw_path,
            source_stamp: session.source_stamp,
            discovery_state: session.discovery_state,
            project_key: session.project_key,
            project_key_method: session.project_key_method,
            locations: session.locations,
            from_cache: session.from_cache,
        }
    }
}
