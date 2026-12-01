//! Clap argument definitions and read-only command classification.

use super::*;

#[derive(Args, Debug, Clone, Copy, Default)]
#[group(id = "session_scope", multiple = false)]
pub(crate) struct SessionScopeArgs {
    /// Request/select sessions with a local presence (default).
    #[arg(long, group = "session_scope")]
    pub(crate) local: bool,
    /// Request/select sessions with a remote provider presence.
    #[arg(long, group = "session_scope")]
    pub(crate) remote: bool,
    /// Request/select the deduplicated union of local and remote presences.
    #[arg(long, group = "session_scope")]
    pub(crate) all: bool,
}

impl SessionScopeArgs {
    pub(crate) fn resolve(self) -> SessionScope {
        if self.remote {
            SessionScope::Remote
        } else if self.all {
            SessionScope::All
        } else {
            SessionScope::Local
        }
    }
}

#[derive(Parser)]
#[command(
    name = "ai-hist",
    bin_name = "ai-hist",
    version,
    about = "Sync, search, tag, and relay AI coding agent history",
    after_help = "Local indexing stores transcripts in SQLite, including Antigravity messages and native step payloads. Agent Relay Desktop manages uploads in Settings → General → Upload policy. Shared sessions are visible to your workspace. Sessions you put on Agent Relay are always shared, even in Only sessions I choose mode. Hide session stops sharing and keeps any Cloud copy. Turning off Upload session prompts for Cloud deletion where policy allows."
)]
pub(crate) struct Cli {
    /// Explicit remote source connector (repeatable). Defaults to provider CLIs only.
    #[arg(
        long = "source-connector",
        global = true,
        conflicts_with = "no_source_connectors"
    )]
    pub(crate) source_connectors: Vec<String>,
    /// Disable all remote source connectors, including provider CLIs.
    #[arg(long, global = true)]
    pub(crate) no_source_connectors: bool,
    #[arg(long)]
    pub(crate) db: Option<PathBuf>,
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Search prompts and sessions.
    Search {
        #[command(flatten)]
        scope: SessionScopeArgs,
        query: Vec<String>,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        /// `all` (prompts and every session event), `user` (prompts and
        /// user events), `assistant` (assistant events) or `prompt` (prompts
        /// only). The same values the SDK and MCP `search` accept.
        #[arg(long, default_value = "all")]
        role: String,
        #[arg(long)]
        agent: bool,
        #[arg(long)]
        human: bool,
        /// Only entries at or after this epoch-millisecond timestamp.
        #[arg(long)]
        since_ms: Option<i64>,
        /// Only entries at or before this epoch-millisecond timestamp.
        #[arg(long)]
        until_ms: Option<i64>,
        /// Continue after a previous page's last row: its `timestamp_ms`.
        /// Requires --after-id.
        #[arg(long, requires = "after_id")]
        after_ms: Option<i64>,
        /// Continue after a previous page's last row: its `id`. Requires
        /// --after-ms.
        #[arg(long, requires = "after_ms")]
        after_id: Option<i64>,
        /// The last row's `match_source` (`history` or `session_event`); omit
        /// for `history`. Requires --after-id.
        #[arg(long, requires = "after_id")]
        after_match_source: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: i64,
        /// Pass the query through as a raw FTS5 MATCH expression. Operators such as
        /// `-`, `*`, `AND`, `OR`, and `NOT` are interpreted; quote literal terms yourself.
        #[arg(long)]
        fts: bool,
        #[arg(long)]
        json: bool,
    },
    /// Show recent history entries.
    Recent {
        #[command(flatten)]
        scope: SessionScopeArgs,
        #[arg(default_value_t = 20)]
        n: i64,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        /// Only entries at or after this epoch-millisecond timestamp.
        #[arg(long)]
        since_ms: Option<i64>,
        /// Only entries at or before this epoch-millisecond timestamp.
        #[arg(long)]
        until_ms: Option<i64>,
        /// Continue after a previous page's last row: its `timestamp_ms`.
        /// Requires --after-id.
        #[arg(long, requires = "after_id")]
        after_ms: Option<i64>,
        /// Continue after a previous page's last row: its `id`. Requires
        /// --after-ms.
        #[arg(long, requires = "after_ms")]
        after_id: Option<i64>,
        #[arg(long)]
        json: bool,
    },
    /// Show all entries for a session.
    Session {
        session_id: String,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long)]
        full: bool,
        #[arg(long)]
        json: bool,
    },
    /// Replay one session's normalized events: messages, thinking, tool calls, and file edits.
    Events {
        session_id: String,
        #[arg(long)]
        source: Option<String>,
        /// Truncate event text to this many characters in the readable view (0 = no limit).
        #[arg(long, default_value_t = 240)]
        width: usize,
        /// Emit JSON lines: {"type":"event"|"tool_call"|"file_edit", ...} per row.
        #[arg(long)]
        json: bool,
    },
    /// Show one history entry by id.
    Show {
        id: i64,
        #[arg(long)]
        json: bool,
    },
    /// Show neighboring entries around an id.
    Context {
        id: i64,
        #[arg(long, default_value_t = 5)]
        window: i64,
    },
    /// Show history statistics.
    Stats {
        #[command(flatten)]
        scope: SessionScopeArgs,
        #[arg(long)]
        tag: Option<String>,
        /// Group `top_projects` by the raw working directory instead of the
        /// canonical project key. The default merges two checkouts of one
        /// repository; this restores the pre-#175 per-directory grouping.
        #[arg(long)]
        by_cwd: bool,
        #[arg(long)]
        json: bool,
    },
    /// Add a tag to a session.
    Tag {
        session_id: String,
        tag_name: String,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        color: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Remove a tag from a session.
    Untag {
        session_id: String,
        tag_name: String,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// List tags, optionally with tagged sessions.
    Tags {
        #[arg(long)]
        tag: Option<String>,
        #[arg(long)]
        sessions: bool,
        #[arg(long)]
        json: bool,
    },
    /// Print a resume command for the best matching session.
    Resume {
        #[command(flatten)]
        scope: SessionScopeArgs,
        #[arg(required = true)]
        query: Vec<String>,
        /// Pass the query through as a raw FTS5 MATCH expression. Operators such as
        /// `-`, `*`, `AND`, `OR`, and `NOT` are interpreted; quote literal terms yourself.
        #[arg(long)]
        fts: bool,
        #[arg(long)]
        json: bool,
    },
    /// Import history from an opencode SQLite database.
    SyncOpencode {
        #[arg(long)]
        opencode_db: Option<PathBuf>,
    },
    /// Ingest agent history into local SQLite using the requested configured connectors.
    Sync {
        #[command(flatten)]
        scope: SessionScopeArgs,
    },
    /// Repeatedly sync agent history using the requested configured connectors.
    ///
    /// Wakes on filesystem events under the providers' session roots, with a
    /// slow poll as a backstop. Falls back to pure polling at `--interval`
    /// when no root can be watched.
    Watch {
        #[command(flatten)]
        scope: SessionScopeArgs,
        /// Seconds between polls. Used as the only cadence when filesystem
        /// events are unavailable or disabled.
        #[arg(long, default_value_t = 60)]
        interval: u64,
        /// Poll only. Use on filesystems where change notifications are
        /// unreliable (network mounts, some container filesystems).
        #[arg(long)]
        no_fsevents: bool,
        /// Milliseconds of filesystem events to collapse into one sweep.
        #[arg(long, default_value_t = ai_hist::watch::DEFAULT_DEBOUNCE_MS)]
        debounce_ms: u64,
        /// Wait out the debounce window before every event-driven sweep,
        /// instead of sweeping a change that finds the loop quiet at once.
        /// Fewer sweeps under bursty writes, at the cost of latency.
        #[arg(long)]
        no_leading_edge: bool,
    },
    /// Ingest one agent session from a lifecycle hook payload on stdin.
    ///
    /// Reads the harness's hook JSON (`session_id`, `transcript_path`, …) and
    /// hydrates exactly that transcript. Always exits 0: a hook that fails
    /// would fail the tool call the agent is in the middle of.
    Ingest {
        /// Harness whose hook payload is on stdin. Only `claude` today.
        #[arg(long, value_name = "HARNESS")]
        hook: String,
        /// Say nothing at all, on any stream. Wins over --json.
        #[arg(long)]
        quiet: bool,
        /// Print the ingest report as JSON on stdout. Ignored under --quiet.
        #[arg(long)]
        json: bool,
    },
    /// Diagnose database health: size, WAL, free space, and who holds the write lock.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// Reclaim space the database holds but no longer uses. Deletes no rows:
    /// merges the full-text indexes, VACUUMs, and truncates the WAL. Refuses
    /// while a sync is running or when the volume cannot hold the rewrite.
    Compact {
        #[arg(long)]
        json: bool,
    },
    /// Preview retention policy; --apply saves it and runs one bounded batch.
    Retention {
        #[arg(long)]
        days: Option<u32>,
        #[arg(long)]
        apply: bool,
        #[arg(long, requires = "apply")]
        allow_unuploaded: bool,
        #[arg(long, default_value_t = 128, value_parser = clap::value_parser!(u32).range(1..=1024))]
        max_rows: u32,
        #[arg(long)]
        json: bool,
    },
    /// Build a compact context pack from matching history.
    Pack {
        #[command(flatten)]
        scope: SessionScopeArgs,
        #[arg(required = true)]
        query: Vec<String>,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long, default_value_t = 10)]
        limit: i64,
        #[arg(long, default_value_t = 0)]
        tokens: usize,
        #[arg(long)]
        fts: bool,
        #[arg(long)]
        json: bool,
    },
    /// Export local history.
    Export {
        output: Option<PathBuf>,
        #[arg(long, default_value = "jsonl")]
        format: String,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        since: Option<String>,
        #[arg(long)]
        jsonl: bool,
    },
    /// Import exported history.
    Import {
        file: Option<PathBuf>,
        #[arg(long)]
        dry_run: bool,
        /// Continuously sync local agent history, equivalent to `watch`.
        #[arg(long)]
        watch: bool,
        #[arg(long, default_value_t = 60)]
        interval: u64,
    },
    /// Install local integrations such as git hooks.
    Setup {
        #[command(subcommand)]
        action: SetupAction,
    },
    /// Link sessions to external artifacts such as git commits.
    Link {
        #[command(subcommand)]
        action: LinkAction,
    },
    /// Coding-agent session catalog — cache-only listing and shallow discovery.
    Sessions {
        #[command(subcommand)]
        action: SessionsAction,
    },
}

#[derive(Subcommand)]
pub(crate) enum SessionsAction {
    /// List the session catalog from the database only.
    ///
    /// Never opens a provider transcript and never scans history, events, or
    /// tool calls: one indexed query over `sessions`. Run `sessions discover`
    /// first to populate a fresh database.
    List {
        #[command(flatten)]
        scope: SessionScopeArgs,
        /// Restrict to a source (repeatable). Defaults to every discoverable source.
        #[arg(long)]
        source: Vec<String>,
        /// Restrict to one canonical project key, as `project_key` reports it:
        /// `host/owner/repo` (for example `github.com/AgentWorkforce/relayhistory`),
        /// or the working directory for a checkout with no git remote. Exact
        /// match — this is the key, not a path or a search term.
        #[arg(long)]
        project: Option<String>,
        /// Maximum rows (default 50). Must not be negative.
        #[arg(long)]
        limit: Option<i64>,
        /// Coarse cutoff: only sessions older than this epoch-ms. Cannot
        /// separate sessions that share a millisecond — pass the previous
        /// page's `next_cursor` fields to walk pages exactly.
        #[arg(long)]
        before_ms: Option<i64>,
        /// Precise continuation: `source` of the previous page's last row.
        /// Requires --after-session-id.
        #[arg(long, requires = "after_session_id")]
        after_source: Option<String>,
        /// Precise continuation: `session_id` of the previous page's last row.
        /// Requires --after-source.
        #[arg(long, requires = "after_source")]
        after_session_id: Option<String>,
        /// Precise continuation: `last_activity_ms` of the previous page's last
        /// row. Omit (with --after-source/--after-session-id given) to continue
        /// through the rows whose recency is unknown.
        ///
        /// Requires --after-source (which in turn requires --after-session-id):
        /// a timestamp alone is not a cursor, and silently ignoring it would
        /// restart the walk at page one instead of continuing it.
        #[arg(long, requires = "after_source")]
        after_ms: Option<i64>,
        /// Emit `{"contract_version":N,"sessions":[...],"next_cursor":…}` as one
        /// JSON object.
        #[arg(long)]
        json: bool,
    },
    /// Page through one session's markers from the database only.
    ///
    /// Markers are the provider records the event model cannot carry:
    /// compaction and summary boundaries, provider `system` rows, non-text
    /// content blocks, agent lifecycle events. Same `(ts_ms IS NULL, ts_ms,
    /// id)` keyset as tool calls and file edits; undated markers page last.
    Markers {
        /// Coding-agent source (claude, codex, cursor, grok, muse, opencode, devin).
        source: String,
        /// Native session identifier within that source.
        session_id: String,
        /// Maximum rows per page (default 200, at most 1000).
        #[arg(long)]
        limit: Option<i64>,
        /// Precise continuation: `id` of the previous page's last row.
        #[arg(long)]
        after_id: Option<i64>,
        /// Precise continuation: `ts_ms` of the previous page's last row. Omit
        /// (with --after-id given) to continue through the undated tail.
        #[arg(long, requires = "after_id")]
        after_ms: Option<i64>,
        /// Emit `{"contract_version":N,"source":…,"session_id":…,"markers":[...],"next_cursor":…}`
        /// as one JSON object.
        #[arg(long)]
        json: bool,
    },
    /// Provider-reported token usage rollup for one session, from the
    /// database only. Usage is what the provider recorded, never estimated,
    /// and cost is never computed: `reported_cost_usd` appears only when the
    /// source data carried one.
    Usage {
        /// Coding-agent source (claude, codex, cursor, grok, muse, opencode, devin).
        source: String,
        /// Native session identifier within that source.
        session_id: String,
        /// Emit `{"contract_version":N,"source":…,"session_id":…,"summary":{…}|null}`
        /// as one JSON object. The summary keeps the crate's camelCase wire form.
        #[arg(long)]
        json: bool,
    },
    /// Discover sessions from the requested provider locations with bounded reads.
    ///
    /// Enumerates every provider, orders candidates globally by recency, reads
    /// only what the catalog needs, and upserts rows as it goes. Sources whose
    /// bytes have not changed since the last run are served from the catalog.
    /// The summary `scope` echoes the request; `locations_run` reports the
    /// connector locations that executed. `--remote` requires at least one
    /// configured remote connector (see docs/source-plugins.md); `--all`
    /// runs local adapters plus every configured connector.
    Discover {
        #[command(flatten)]
        scope: SessionScopeArgs,
        /// Restrict to a source (repeatable). Defaults to every discoverable source.
        #[arg(long)]
        source: Vec<String>,
        /// Global cap across all providers, applied by recency. Unlimited when omitted.
        #[arg(long)]
        limit: Option<usize>,
        /// Emit JSONL progressively: one `session`/`diagnostic` object per line,
        /// then a final `summary`.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum SetupAction {
    /// Install a no-network post-commit hook that records session→commit links.
    Git {
        #[arg(long, default_value = ".")]
        repo: PathBuf,
        #[arg(long)]
        uninstall: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum LinkAction {
    /// Link the best matching session to a git commit and optional git note.
    Commit {
        #[arg(long, default_value = ".")]
        repo: PathBuf,
        #[arg(long, default_value = "HEAD")]
        commit: String,
        #[arg(long, default_value = "git_note")]
        match_method: String,
        #[arg(long)]
        no_note: bool,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        quiet: bool,
    },
}

/// Whether a command only reads the shared database.
///
/// Conservative by construction: anything not listed here gets a writable
/// handle, so a miscategorised command fails safe (an unnecessary write lock)
/// rather than unsafe (a write attempt on a read-only connection). `export`
/// qualifies because it only writes to a separate destination file.
pub(crate) fn is_read_only(command: &Command) -> bool {
    matches!(
        command,
        Command::Search { .. }
            | Command::Recent { .. }
            | Command::Session { .. }
            | Command::Events { .. }
            | Command::Show { .. }
            | Command::Context { .. }
            | Command::Stats { .. }
            | Command::Tags { .. }
            | Command::Resume { .. }
            | Command::Export { .. }
            | Command::Pack { .. }
            | Command::Doctor { .. }
            // `coverage` queries the server and never reads the local database at all.
            // Listing it here keeps it off the write lock, so running it does not contend
            // with the 60s `sync` service.
            // `sessions list` is cache-only by construction: one indexed query
            // over `sessions` and no provider I/O at all. `sessions discover`
            // upserts, so it is deliberately absent.
            | Command::Sessions {
                action: SessionsAction::List { .. }
                    | SessionsAction::Markers { .. }
                    | SessionsAction::Usage { .. }
            }
    )
}
