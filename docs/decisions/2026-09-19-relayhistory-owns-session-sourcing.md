# relayhistory owns session sourcing; burn consumes evidence through a Rust SDK

- **Status:** Accepted
- **Date:** 2026-09-19
- **Issue:** [#161](https://github.com/AgentWorkforce/relayhistory/issues/161)
- **Epic:** [#160](https://github.com/AgentWorkforce/relayhistory/issues/160)
  (burn side: [AgentWorkforce/burn#553](https://github.com/AgentWorkforce/burn/issues/553))
- **Supersedes:** nothing. First ADR in this repository.

## Context

Two repositories parse the same harness logs today, with no shared code.

| Harness     | relayhistory (`crates/ai-hist`)                 | burn (`crates/relayburn-sdk/src/reader/`)                                                     |
| ----------- | ----------------------------------------------- | --------------------------------------------------------------------------------------------- |
| Claude Code | `ingest_claude_transcript_as` (`src/ingest.rs`) | `reader/claude.rs` + `claude/{incremental,parent_chain,relationships,tool_results,subagents}` |
| Codex       | `ingest_codex_rollout` (`src/ingest.rs`)        | `reader/codex.rs` + `codex/incremental.rs`                                                    |
| OpenCode    | `sync_opencode_session` (`src/store.rs`)        | `reader/opencode.rs`                                                                          |
| Cursor      | `ingest_cursor_transcript` (`src/ingest.rs`)    | not supported                                                                                 |
| Grok        | `ingest_grok_session` (`src/ingest.rs`)         | not supported                                                                                 |
| Muse Code   | `ingest_muse_session` (`src/ingest.rs`)         | not supported                                                                                 |
| Devin       | `sync_devin_db` (`src/ingest/devin.rs`)         | not supported                                                                                 |

burn has no dependency on relayhistory. relayhistory already defers cost to
burn by name (the upload plugin's `convergence.rs` — "Input excludes
cache reads; cost is owned by burn", and a reserved `lens: "burn"`). The result
is that every harness change is paid for twice and the two parsers disagree:
burn merges Claude's per-block `usage` copies at parse time, while relayhistory
copies `message.usage` onto every block (`src/ingest.rs`) and de-duplicates them
later in plugin-private code (the upload plugin's `outbox.rs`, "Claude
copies message.usage onto every content block").

## Decision

1. **relayhistory is the single owner of acquiring, parsing and storing session
   evidence** for every harness — Claude Code, Codex, Cursor, Grok, OpenCode,
   Devin, and any future collector. "Evidence" is everything the log
   contains that any downstream consumer needs: messages, content blocks, usage,
   model, stop reason, request ids, tool calls, tool results (with sizes, errors
   and truncation), file edits, compaction and summary markers, control and meta
   rows, relationships (delegation, fork, resume, continuation), and session
   metadata (cwd, git, versions).

2. **burn is a consumer.** burn keeps pricing (`analyze/pricing.rs`,
   `models.dev.json`), cost, activity classification, inference grouping, span
   trees, hotspot/overhead/compare analytics, its ledger and fingerprints, and
   its enrichment/pending stamps. burn drops harness readers, session-root
   walking, per-file cursors, fs-event watching, and gap detection over raw logs.

3. **The SDK is one published Rust crate, `ai-hist`.**
   [#162](https://github.com/AgentWorkforce/relayhistory/issues/162) merged
   `ai-hist-core` into `crates/ai-hist` (shipped in
   [PR #185](https://github.com/AgentWorkforce/relayhistory/pull/185)), so the
   current layout is one crate: parsers in `src/ingest.rs` and `src/ingest/`,
   shallow discovery in `src/discover.rs`, schema and queries in `src/store.rs`,
   and the public entry point in `src/session_store.rs`. `SessionStore` is the
   primary store-operation entry point
   ([#178](https://github.com/AgentWorkforce/relayhistory/issues/178)); the
   evidence and record types an embedder reads back — `EvidenceKind`,
   `EvidenceRecord`, `HistoryEntry`, `SessionEvent`, `SessionToolCall`,
   `SessionFileEdit`, `SessionScope`, `SessionLocation` — are re-exported
   alongside it from `src/lib.rs`. Everything that takes a raw
   `rusqlite::Connection` is behind the `unstable-internal` feature.
   **Cargo semver is the Rust contract** — there is no separate Rust
   contract-version constant, and a `cargo public-api` snapshot in CI guards the
   surface. The TypeScript `ai-hist` SDK remains for JS consumers; burn is
   Rust-first and its Node package is napi over Rust.

4. **Store shape:** burn reads relayhistory's SQLite database (`ai-history.db`)
   _through_ `SessionStore` — read plus change feed — and keeps its own durable
   state in its own ledger. burn never writes `ai-history.db` itself. Because
   `ai-hist` is an in-process crate, a burn process that calls `sync`, `hydrate`
   or `watch` **is** a SQLite-writing process; what the design guarantees is one
   writer _implementation_ (one schema, one lock discipline, one busy handler),
   not one writer process. See
   [Store shape](#store-shape-one-writer-implementation-not-one-writer-process).

5. **"Complete" is defined by the capture matrix below**, which is the
   acceptance checklist for the group-1 parity issues and is kept in sync with
   [`docs/session-catalog.md`](../session-catalog.md) and
   [`docs/sourcing-contract.md`](../sourcing-contract.md).

## Alternatives rejected

**Library-only — burn calls relayhistory's parsers but keeps its own ingest loop
and store.** Two stores, two cursors, two watchers, and every incremental-read
bug fixed twice. Rejected as the end state. Acceptable only as a transitional
step if the group-2 facade cannot land in one release.

**burn consumes the TypeScript SDK or an NDJSON export.** Forces a Node
dependency into a Rust hot path and loses the in-process incremental API.
Rejected.

**A shared parser crate extracted from burn into a third repository.** burn's
parser drops record types relayhistory needs (prompts, thinking text, file
edits), and relayhistory already owns the storage, identity, relationship and
delivery layers that a parser-only crate would still need a home for. Rejected.

**Two published crates (`ai-hist-core` + `ai-hist-engine`).** Every consumer
already depended on both — `crates/ai-hist-cli`, `crates/ai-hist-napi`,
`plugins/provider-sources/rust`, the upload plugin — and the layering
was not real: "core" contained `parse_claude`, `parse_codex`,
`parse_cursor_text` and the OpenCode sync, while the main Claude and Codex
parsers lived in "engine". It was not storage versus parsing; it was two halves
of one library. Rejected in favour of one crate with feature gates
(`delivery`, `opencode-backup`, `git-hooks`, `unstable-internal`), shipped in
[#162](https://github.com/AgentWorkforce/relayhistory/issues/162).

## Capture matrix

Derived from the code on the date of this ADR, not from the issue text. Each
cell was checked against the parser (`crates/ai-hist/src/ingest.rs`,
`src/ingest/hydrate.rs`, `src/discover.rs`) and the schema
(`crates/ai-hist/src/store.rs`).

Legend:

- **✓** — captured from the provider, stored in the ledger, and readable back.
- **◐** — partial: captured but lossy, or stored but not exposed as typed
  evidence, or available only from the shallow catalog read.
- **✗** — not captured. The provider record is read and discarded, or never
  read.
- **—** — not applicable, and therefore not a backlog item: the provider emits
  nothing to capture, or the record type does not apply to that source at all.

**Update (2026-10-09):** the `relay` (Relaycast-backed prompts) and
`trajectory` (derived `.trajectories` records) columns were removed with the
sources themselves; relayhistory no longer ingests either, and a writable open
deletes what an earlier release stored for them.

**Update (2026-10-15):** every **codex** cell covers rollouts in both encodings
Codex stores: plain `rollout-*.jsonl` and the zstd-compressed
`rollout-*.jsonl.zst` it writes for a finished session. A rollout is captured
under its `.jsonl` locator either way and keeps that identity when Codex
compresses it ([session catalog](../session-catalog.md)).

Codex also captures paginated thread history from its SQLite stores. With a nonempty
`CODEX_SQLITE_HOME`, those stores live separately from the rollout tree under
`CODEX_HOME`. Both layouts use the Codex thread ID.

**Update (2026-10-29):** complete Claude, Codex, Cursor, Grok, Muse and OpenCode reads capture same-timestamp event order and can enrich legacy unknown ranks. Incremental suffix reads do not infer the unseen prefix. Known remotely backed ranks remain protected; see the [ordering decision](2026-10-29-durable-source-event-order.md).

| Record type                                                        | claude | codex | cursor | grok | muse | opencode | devin | Owner / closes                                                                                                                                                                                                                                                                |
| ------------------------------------------------------------------ | ------ | ----- | ------ | ---- | ---- | -------- | ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Prompt / `history` row                                             | ✓      | ✓     | ✓      | ◐    | ✓    | ✓        | ✓     | grok timestamps: [#167](https://github.com/AgentWorkforce/relayhistory/issues/167)                                                                                                                                                                                            |
| `session_events` — `text`                                          | ✓      | ✓¹    | ✓      | ✓    | ✓    | ✓        | ✓     | [#166](https://github.com/AgentWorkforce/relayhistory/issues/166) / [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168) / [#177](https://github.com/AgentWorkforce/relayhistory/issues/177) |
| `session_events` — `thinking`                                      | ✓      | ✓     | —      | ✓    | ◐    | ✓        | ✓     | [#166](https://github.com/AgentWorkforce/relayhistory/issues/166) / [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                     |
| `session_events` — `tool_use`                                      | ✓      | ✓     | ✓      | ✓    | ✓    | ✓        | ✓     | [#166](https://github.com/AgentWorkforce/relayhistory/issues/166) / [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                     |
| `session_events` — `tool_result`                                   | ✓      | ✓     | —      | ✓    | ✓    | ✓        | ✓     | [#166](https://github.com/AgentWorkforce/relayhistory/issues/166) / [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                     |
| Embedded image copies (`raw_kind = input_image`, self-contained Markdown text; up to 1 MiB) | — | ✓ | — | — | — | — | — | Codex response-item image bytes; local paths and remote URLs are never followed |
| Model, per event                                                   | ✓      | ✓     | —      | ✓    | ✓    | ✓        | ✓     | [#166](https://github.com/AgentWorkforce/relayhistory/issues/166) / [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                     |
| Token usage                                                        | ✓      | ◐     | —      | ✓    | ✓    | ✓        | ◐     | [#172](https://github.com/AgentWorkforce/relayhistory/issues/172) (supersedes #99) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168) / grok: [#212](https://github.com/AgentWorkforce/relayhistory/issues/212)                                              |
| Token usage — each streamed record verbatim                        | ✓      | —     | —      | —    | —    | —        | —     | `session_events.record_token_json`; other sources store usage once per record                                                                                                                                                                                                 | 
| Message origin (who sent a user message)                           | ✓      | —     | —      | —    | —    | —        | —     | `session_events.origin_kind`: Claude `origin.kind` verbatim (`human`, `peer`, `task-notification`, ...); an empty kind is stored as null, like no origin; other sources record none                                                                                                                                            | 
| `request_id`                                                       | ✓      | —     | —      | —    | ✓    | —        | ✓     | [#164](https://github.com/AgentWorkforce/relayhistory/issues/164)                                                                                                                                                                                                             |
| `stop_reason`                                                      | ✓      | —     | —      | —    | ✓    | ✓        | ✓     | [#164](https://github.com/AgentWorkforce/relayhistory/issues/164) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                                                                                         |
| Codex `turn_id`                                                    | —      | ◐     | —      | —    | —    | —        | —     | [#164](https://github.com/AgentWorkforce/relayhistory/issues/164)                                                                                                                                                                                                             |
| Sidechain / meta flags                                             | ✓      | ✗     | —      | —    | —    | —        | —     | [#164](https://github.com/AgentWorkforce/relayhistory/issues/164)                                                                                                                                                                                                             |
| Tool calls (`tool_calls`)                                          | ✓      | ✓     | ✓      | ✓    | ✓    | ✓        | ✓     | [#166](https://github.com/AgentWorkforce/relayhistory/issues/166) / [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                     |
| Native Codex `CommandExecution` command, output, and exit status | — | ✓ | — | — | — | — | — | `item_completed` supplies a completed shell result even when the model called a JavaScript orchestration tool. These records feed session PR evidence. |
| Tool-result fidelity (identity, bytes, truncation, hash, ordering) | ✓      | ✓     | —      | ✓    | ✓    | ✗        | ✓     | [#171](https://github.com/AgentWorkforce/relayhistory/issues/171)                                                                                                                                                                                                             |
| File edits (`file_edits`)                                          | ✓      | ✓     | ✓      | ✓    | ✓    | ✓        | ✓     | [#166](https://github.com/AgentWorkforce/relayhistory/issues/166) / [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                     |
| Compaction / summary markers                                       | ✗      | ◐     | ✗      | ✓    | ✗    | ✓        | ✓     | [#165](https://github.com/AgentWorkforce/relayhistory/issues/165) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                                                                                         |
| Control / lifecycle rows                                           | ✓      | ✓     | ✗      | ◐    | ✓    | ✓        | ◐     | [#165](https://github.com/AgentWorkforce/relayhistory/issues/165), [#180](https://github.com/AgentWorkforce/relayhistory/issues/180)                                                                                                                                          |
| Relationship — delegated                                           | ◐      | ✓     | ✓      | ◐    | ✓    | ✓        | —     | [#170](https://github.com/AgentWorkforce/relayhistory/issues/170) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                                                                                         |
| Relationship — fork / resume / continuation                        | ✗      | ✓     | ✗      | ✗    | ✗    | ✗        | —     | [#170](https://github.com/AgentWorkforce/relayhistory/issues/170)                                                                                                                                                                                                             |
| Session metadata (cwd, branch, versions)                           | ◐      | ✓     | ◐      | ◐    | ◐    | ◐        | ◐     | [#164](https://github.com/AgentWorkforce/relayhistory/issues/164), [#177](https://github.com/AgentWorkforce/relayhistory/issues/177)                                                                                                                                          |
| Provider-native session kind (`sessions.session_kind`)             | —      | —     | —      | ✓    | —    | —        | —     | Grok `summary.json` records `session_kind: "subagent"` even without a parent id; root listings use this observed fact. |
| Session title (`sessions.title`)                                  | ✓      | ✓     | ◐      | ✓    | ✗    | ✓        | ✓     | grok: observed CLI `summary.json` `generated_title`, then `session_summary`, then legacy/export `title`; cursor: the composer `name` for a conversation read from the editor's `state.vscdb`, none for a transcript or chat store; muse keeps the name in its own app store, which is not read |
| Agent name (`sessions.agent_name`)                                | ✓      | —     | —      | ✗    | —    | —        | ✗     | claude: the latest `agent-name` record (the name Agent Relay and other sessions address it by), kept apart from `title`; the shallow scan sees the transcript head and tail, the full ingest every rename. grok and devin parse an agent name but do not catalog it yet. Like `title`, omitted from content-off reads |
| Lifecycle facts (`sessions.lifecycle_json`)                        | ◐      | ◐     | ◐      | ◐    | ✗    | ◐        | ✗     | durable thread state read from the harness's own store, never inferred: claude — archived / parent / effort from the Claude desktop app's session files (Claude Code records no archive state); codex — archived, pinned, spawning thread, effort from `state_5.sqlite` `threads`; cursor — `composerHeaders.isArchived`; grok — `signals.json` `compactionCount`, `summary.json` `reasoning_effort`; opencode — archived, parent, fork origin, shared from `session_v2`. muse and devin hold none (devin's `hidden` sessions are not indexed at all). Adapter providers and every field's origin are listed under [Lifecycle facts](../session-catalog.md#lifecycle-facts). Absent means unknown, never false |
| Canonical `project_key` (when identity is resolvable)              | ◐      | ◐     | ◐      | ◐    | ◐    | ◐        | ◐     | [#175](https://github.com/AgentWorkforce/relayhistory/issues/175)                                                                                                                                                                                                             |
| Declared hydration `capability`                                    | ✓      | ✓     | ✓      | ✓    | ✓    | ✓        | ✓     | [#169](https://github.com/AgentWorkforce/relayhistory/issues/169)                                                                                                                                                                                                             |

¹ Codex text includes CLI `event_msg/agent_message` and desktop
`response_item/message` with assistant `output_text` blocks. Adjacent equal-text
opposite representations are stored once; standalone and repeated replies remain
readable. Parser upgrades re-read unchanged captures once and preserve existing
event-message identities. Assistant `message_id` values remain line-derived;
payload IDs are retained separately as `provider_message_id`.
The SQLite layout fills gaps when a rollout is missing or truncated: it records
native item IDs, turn IDs, compaction and turn-error markers, and one cumulative
`threads.tokens_used` snapshot. Per-message usage remains unavailable there.

### Why each non-`✓` cell reads the way it does

**Prompt / `history` row.** Every source populates `history`. Grok is `◐`
because a prompt's timestamp is the record's own clock only when the chat line
carries one; otherwise `resolve_grok_ts` takes the turn start from
`updates.jsonl`, then the previous record's time, then the session's creation
time, so some prompt timestamps inside a grok session are inferred.

**Event rows, model, tool calls, file edits — grok.**
`ingest_grok_session` reads the whole session directory: prose, thinking,
tool calls and their results become `session_events` and `tool_calls` (results
joined by call id), file-editing tools become `file_edits`, an assistant
record's `model` is stored on its events, compaction checkpoints become
`compaction_boundary` markers, and a `subagents/` entry that names a child
session becomes a `delegated` edge (`◐`: an entry with no session id stays
unlinked evidence). Control rows are `◐`: the system preamble and Grok-injected
turns are kept as `system` and `synthetic_turn` markers, but no other lifecycle
record is. OpenCode's cells are
`✓`: one normalizer (`src/ingest/opencode.rs`) writes every assistant message
as evidence from all three of its storage layouts: the JSON tree, the SQLite
`session` / `message` / `part` tables, and OpenCode 2's `session_v2` /
`session_message` tables.

**Cursor, since [#166](https://github.com/AgentWorkforce/relayhistory/issues/166).**
`ingest_cursor_transcript` replaced the prompt-only `ingest_cursor_line`, so
`text`, `tool_use`, `tool_calls` and `file_edits` are `✓`. The four cells that
read `—` are the provider's own silence, not a backlog item: no reported Cursor
build writes a `tool_result` block ("not one line of tool output is
persisted"), a `thinking` block, a `message.model` or a `message.usage`. The
parser reads all four when a record carries them, and the fixture that proves
it is named `extended-unverified.jsonl` precisely because no source shows
Cursor writing them. `docs/session-catalog.md` cites the evidence per field and
carries the `jq` checklist a maintainer with Cursor installed should run; a cell
here moves if that checklist comes back different. Delegation stays `—` for a
different reason — a `Task` block is captured as an ordinary `tool_calls` row,
so the spawn is visible, but it names no child transcript, so there is nothing
to write a relationship to.

**Cursor chats with no transcript.** Cursor keeps every agent chat in its own
store, `~/.cursor/chats/<workspace>/<id>/store.db`, and not every chat also
gets an `agent-transcripts` file. A chat with no transcript is read from that
store (`src/ingest/cursor_store/`): its messages are rendered as the records
the transcript would hold and go through `ingest_cursor_transcript`, so
the cells above are the same for it, except that the store keeps what the
transcript drops — `tool_result` blocks, `tool_use` ids and `reasoning` — and
those are captured too. A chat that has a transcript is read only from the
transcript.

**Cursor editor conversations.** The Cursor app keeps every Agent
conversation ("composer") in its global `state.vscdb`, and often writes no
transcript for it. A composer with neither a transcript nor a chat store is
read from that database (`src/ingest/cursor_store/editor/`), rendered the same way
and through the same parser, so the cells above hold for it as for the chat
store. Its bubbles also carry their own creation time and the composer its
name and workspace folder, so those conversations are timed per message,
titled (`sessions.title`) and placed in their folder.

**Muse Code.** `ingest_muse_session` (`src/ingest.rs`, record interpretation
in `src/ingest/muse.rs`) reads `session.jsonl`, an event-sourced log whose
every record carries its own `recorded_at` in microseconds, so no timestamp is
inferred. `thinking` is `◐` because Muse usually keeps reasoning only as
`encrypted_content`; that becomes an `encrypted_reasoning` marker, never
thinking text. Token usage is one `model_completed` object per model step,
stored once on the assistant row that step committed (`per-request`). Tool
steps log it before their calls and prose steps after their reply, so the
pairing works in both directions within a run; a step that committed nothing
is reported as `MUSE_USAGE_UNATTACHED`, not attached to a neighbour. `request_id` is Muse's `response_id` and
`stop_reason` its `finish_reason`. A tool call's status comes from the
separate `tool_batch.effect.terminal` record, joined by call id, and a
`bash` call that completed with a non-zero `exit_code` is an error. Session
metadata is `◐`: `workspace_root`, model and CLI version, but Muse records no
branch. Delegation is `✓`: each `subagent/<id>/session.jsonl` beside a
session is indexed under the id its own metadata names and linked as
`delegated` (`evidence_kind = "muse_subagent_log"`), typed from the parent's
`task_stream_linked` record, at any nesting depth. The fixtures include a transcript the real CLI
wrote (`tests/fixtures/muse/cli-capture`).

**Token usage.** Claude is `◐`: `ingest_claude_transcript_as` serializes
`message.usage` once and passes the same `token_json` to every block of the
message, so one model request is written N times, once per content block.
Nothing in the crate corrects it — de-duplication lives in plugin-private code
(the upload plugin's `outbox.rs`). Codex is `◐` for a different
reason: `token_count` events carry _cumulative_ totals, and the parser derives a
delta against the previous snapshot and attaches it to one assistant event,
holding a `pending_delta` when no event is available yet. Both are usable, both
are source-specific, and neither is a normalized per-request usage record.
Grok is `✓`: `<GROK_HOME>/logs/unified.jsonl` is read from a byte cursor and
stored as one `per-request` record per inference on the session it names. A
Grok Build usage row is `msg` `shell.turn.inference_done`, with session id
`sid` (the session directory name and `summary.json` `info.id`) and counters
`ctx.prompt_tokens`, `ctx.cached_prompt_tokens`, `ctx.completion_tokens` and
`ctx.reasoning_tokens`, stored as `inputTokens`, `cachedReadTokens`,
`outputTokens` and `reasoningTokens`. Coverage is decided per turn: a turn the
log reaches has its `turn_completed.usage` kept as `turn_usage`, which is not
normalized, and a turn it does not reach keeps its own breakdown, so the two
are never added and neither is dropped. A build that writes only the
context-window snapshot still has no usage to capture. See
`docs/session-catalog.md` ("grok").

_Since [#172](https://github.com/AgentWorkforce/relayhistory/issues/172) and
[#211](https://github.com/AgentWorkforce/relayhistory/issues/211), Claude is
`✓`: the `session_requests` view counts a request once however many blocks
carry its usage, streamed copies whose output side grows are settled onto one
blob at parse time, and `<synthetic>` notices are stored as `local_notice`
markers rather than as requests. See `docs/usage-accounting.md`._

_Codex's raw counters are captured: every `token_count` outside a fork's
replayed parent history is stored in read order as a `usage_snapshot` marker
carrying the provider's non-null `info` (an `info: null` snapshot stores no
payload), bounded per the marker contract (counters are never truncated) and
typed on `Marker::usage_snapshot`, and the turn it fell inside — a turn with
no assistant message included. The replayed lines are the parent's evidence,
indexed under the parent; the child's `fork_replay_boundary` marker keeps
the last replayed snapshot, the child's inherited baseline, as
`inherited_snapshot`. Codex stays `◐` because the per-request deltas are
still attached to assistant events, so a turn with none reports no request.
See `docs/usage-accounting.md`._

Devin is `◐` on the same row: `message_nodes.chat_message.metadata.num_tokens`
is written to `token_json` verbatim, but it is a single figure with no
input/output split, and the session-level counters in `sessions.metadata` ride
along in a `session_meta` marker rather than as typed usage.

**Devin's control rows.** A `role: "system"` message node becomes a `system`
marker, a `user` node flagged `is_user_input: false` becomes a
`synthetic_turn` marker, and node `metadata.summarized_from` becomes a
`compaction_boundary` marker — which is why the row reads `◐` rather than `✓`:
the classified lifecycle records are preserved, but the store's remaining
control surface (`app_state`, `shell_last_seen_index`, `prompt_history`,
`cogs_json`) is deliberately not read.

**Request and turn metadata.** Claude events retain the envelope's
`requestId` (or `request_id`), `isSidechain` and `isMeta`, together with the
message's `stop_reason`, when supplied. OpenCode reads the last
`step-finish` part or falls back to the message's `finish`. Codex captures
`turn_id` from its turn context. A Codex turn can span multiple requests.

**Tool-result fidelity.** The public `ToolResult` carries the recorded
`tool_use_id` for joining a result to its call. It also exposes optional
call and event indexes, payload byte count, truncation flag, hash, result
status and error signal. Availability depends on what the provider records.
See [tool results in the sourcing contract](../sourcing-contract.md#5-tool-results--toolresulteventrecord).

**Compaction, summary and control rows.** The Claude block loop ends in
`_ => {}`, so any block type that is not `text`, `thinking`, `tool_use` or
`tool_result` is dropped. Claude `type: "summary"` records carry no `sessionId`
and are skipped before the block loop is reached. The Codex arms end in
`_ => {}` twice, so `task_started`, `turn_context` (beyond the model) and the
rest of the lifecycle vanish. `is_claude_control_prompt` removes slash-command
wrappers from `history` and leaves no record that the command was issued. There
is no `session_markers` table.

_Since [#165](https://github.com/AgentWorkforce/relayhistory/issues/165) and
[#180](https://github.com/AgentWorkforce/relayhistory/issues/180):_
`session_markers` holds the lifecycle records, and every user-role row that is
not a prompt — slash-command triads, task notifications, hook output, bash
pass-through, `<system-reminder>` blocks, `isMeta` bookkeeping, bare `/resume`
markers, Codex context wrappers — is stored with `session_events.control_kind`
and kept out of `history`, `first_prompt` and prompt attribution by that one
classification (`src/ingest/control.rs`, which replaced the prefix list). A
slash-command triad is grouped into one `slash_command` marker carrying the
parsed command and the three rows' uids. Cursor and grok write no control
rows of these shapes, so their cells stay as they were. OpenCode's one
non-prompt user row is a `text` part flagged `synthetic: true`, stored with
`control_kind = "synthetic"`.

**Relationships.** Only two relationship values are ever written:
`delegated` and `materialized_local` (the latter is the remote↔local identity
correlation, claude only). Claude's `delegated` is `◐` because a subagent
sidecar carries the _parent's_ `sessionId` on every record — the child is only
independently addressable when the provider emits a per-child `agentId`;
otherwise `relationship_capture` records it as `identity_status = 'unlinked'`
with a null child id. A linked child's edge names the session whose tool call
started it (a nested subagent's parent is the subagent that spawned it), and
its evidence is read by id through `SessionStore::session`. `relationship_capabilities().stable_child_identity` is
`always` for codex, cursor, grok-bot, opencode and muse, `sometimes` for claude and grok, and
`never` for devin. Cursor's `delegated` edge comes from where the child's
transcript is filed (`agent-transcripts/<parent>/subagents/<child>.jsonl`,
`evidence_kind = "cursor_subagent_dir"`): its `Task` calls name no child. Codex fork is `✓`:
the `fork` edge is recorded from the fields Codex actually writes on
`session_meta` — `forked_from_id` for a human fork, and
`source.subagent.thread_spawn.parent_thread_id` for a subagent spawn — with the
field name as `evidence_ref`, and a forked rollout's replay of its parent's
history is gated: the span from the parent's replayed `session_meta` to the
child's first own turn (ordered by UUIDv7 turn id, else `started_at`) writes
one `fork_replay_boundary` marker instead of re-indexing the parent's prompts,
events and token baseline under the child
([#210](https://github.com/AgentWorkforce/relayhistory/issues/210)). Codex
0.133–0.148 (`history_mode: "paginated"`) copy that history straight after the
child's own `session_meta`, without the parent's; in a rollout that declares
that `history_mode` the span opens at line 1 when a record before the child's first own turn is one only a copy can hold
(a turn ordered before the fork, a `token_count`, a `compacted` record), closes
at the first UUIDv7 turn at or after the fork, and its marker's `subkind` is
`copied_history`. The `✓` is for spans the evidence can bound: in a span opened
at the parent's `session_meta`, a replayed legacy turn with no UUIDv7 id and no
`started_at` (or a `started_at` in the fork's own second) is undecided, and an
undecided span falls back to indexing the rest of the replay under the child,
as before the gate. A plain
`codex resume` writes no identity to record, so there is nothing further to
capture.

**Session metadata.** The `sessions` table has `originator`, `agent_version`,
`repo_url`, `initial_commit`, `workspace_roots_json` and `models_json`.
`upsert_session` — the parser-side write — sets none of them; they are written
by the shallow discovery upsert. **That is not a second call the consumer has
to make**: `sync_basic` ends by running
`discover::discover_sessions_with_providers` over every shallow provider
(`crates/ai-hist/src/ingest.rs`), so one `sync` populates them, which is what
`docs/architecture.md` means by "sync ends by running shallow discovery". A
single `SessionStore::sync` against a fresh database leaves a Codex row with
`cwd`, `git_branch`, `agent_version`, `repo_url`, `initial_commit` and
`workspace_roots_json` all set and `discovery_state = 'full'` — verified
empirically, not inferred.

The cells therefore track what the _provider_ exposes, not which internal pass
writes it: codex is the one complete row (`session_meta` gives originator,
`cli_version`, git remote, initial commit and workspace roots); claude gets the
record `entrypoint` as originator, the record `version` and cwd/branch; cursor gets a cwd decoded from the directory
name; grok and opencode get cwd and (for grok) branch; devin gets
`working_directory`, `workspace_dirs` and `model`, and the CLI version only
inside an `agent_manifest` marker when a transcript export exists. See the
per-provider matrix in
[`docs/session-catalog.md`](../session-catalog.md#per-provider-capability-matrix),
which this table must stay consistent with.

**Canonical `project_key`.** The store resolves a project key from the
repository remote when available. It can also inherit a parent's repository
identity through a session relationship. A working-directory fallback
identifies a local path. The catalog stores the method beside the key and
leaves the key absent when it cannot establish one.

**Declared hydration `capability`.** Every hydration result reports its
effective evidence coverage. `full` means coverage includes every kind in
`FULL_SESSION_KINDS`, `partial` means it includes some evidence and misses
at least one required kind, and `shallow_only` means coverage is empty.
The catalog's `discovery_state` separately tracks indexing through the
recorded source stamp. See the [sourcing contract](../sourcing-contract.md#8-per-source-capability-declaration).

## Store shape: one writer implementation, not one writer process

burn reads `ai-history.db` through `SessionStore` and keeps its own durable
state — the ledger, its fingerprints and its enrichment stamps — in its own
files. **burn never writes a row of `ai-history.db` itself, and never issues
SQL against it.**

That is a statement about the _implementation_, not about the process table.
`ai-hist` is an in-process Rust crate: when burn calls `SessionStore::sync`,
`hydrate` or `watch`, the write happens in burn's own OS process, against a
read-write connection burn's handle owns. The facade makes this explicit rather
than hiding it — `SessionStore::open` calls `open_db` (read-write, creating the
schema) only when `StoreOptions.read_only` is false, and `sync` on a
`read_only` handle returns an error instead of silently upgrading
(`crates/ai-hist/src/session_store.rs`). A consumer that wants fresh evidence
in-process therefore _is_ a second SQLite-writing process alongside the
`ai-hist` CLI and the napi addon. A consumer that only reads can and should open
with `read_only: true`; burn's steady state is reads, and it should sync only
when it is the component responsible for freshness.

What the design does guarantee is a single writer **implementation**. Every
mutation — whoever's process it runs in — goes through the crate's own code
paths and therefore through:

- the `SyncRunLock` advisory file lock, taken for the whole run
  (`try_acquire_sync_lock` / `sync_exclusive` in `crates/ai-hist/src/ingest.rs`,
  over `crates/ai-hist/src/file_lock.rs`);
- the per-session hydration locks
  (`acquire_remote_hydration_lock` in `crates/ai-hist/src/ingest/hydrate.rs`);
- the WAL busy handler installed on every connection the crate opens
  (`configure_busy_retry` in `crates/ai-hist/src/store.rs`);
- one schema, one set of migrations, and the `.sync-state.json` cursor file with
  its merge and crash-recovery rules.

No consumer defines its own schema, its own cursor, or its own lock discipline.
That is the property the ADR is buying, and it is worth stating plainly because
it is weaker than "one writer process".

### Relationship to #47

[#47](https://github.com/AgentWorkforce/relayhistory/issues/47) proposes routing
every SQLite writer through append-only spools, because SQLite's WAL permits one
writer and the write lock belongs to a _process_: a producer that is suspended
or wedged mid-transaction blocks every other writer indefinitely, and no timeout
or backoff survives that.

Adopting burn as a consumer that can call `sync` **adds a process to that set**.
It does not make #47 unnecessary. The honest position is:

- The risk is **mitigated**, not eliminated, by the crate-owned machinery above:
  one lock discipline, one busy handler with bounded jittered retry, and a sync
  lock that is released on `Drop`.
- The mitigation is weakest exactly where #47 says it is — against a _stopped_
  process, which never runs its `Drop` and never answers a busy handler.
- **#47's spool architecture remains the escalation path** if contention is
  observed once burn is a caller. The trigger to escalate is operational, not
  theoretical: sync runs failing on `SQLITE_BUSY` after the retry budget, or a
  `SyncRunLock` held by a process in state `T`.
- A consumer that never calls `sync` (`read_only: true`) genuinely adds no
  writer, and is the preferred integration where freshness is somebody else's
  job.

This ADR neither depends on #47 landing first nor resolves it; the MCP server
and `agent-relay` broker writers it names are out of scope here.

**Update (2026-09-28):** #47 is answered by
[SQLite writers stay direct; no append-only spool layer](2026-09-28-sqlite-writers-stay-direct-no-append-only-spools.md).
The broker `syncAndPush` loop and the MCP sql.js writer it named no longer
exist; the escalation triggers above are restated there.

## Consequences

- Any new harness is added in this repository and nowhere else. See
  [`docs/session-catalog.md` → Adding a provider](../session-catalog.md#adding-a-provider).
- The seventeen group-1 issues have a single acceptance artefact: a `✗` or `◐`
  cell above must become `✓` and the matrix must be edited in the same PR that
  closes the issue. A parity PR that does not touch this table is incomplete.
  A `—` cell is **not** a backlog item — it means the provider emits nothing to
  capture, or the row does not apply to that record type at all. Turning a `—` into a `✓` is out of scope by
  construction; if a provider starts emitting the field, change the cell to `✗`
  first and open an issue for it.
- burn's cutover
  ([#183](https://github.com/AgentWorkforce/relayhistory/issues/183)) is gated on
  the matrix having no `✗` in the record types burn's `DerivedRecords` trait
  consumes — see [`docs/sourcing-contract.md`](../sourcing-contract.md).
- relayhistory will never own pricing, cost, token estimation, activity
  classification, or similarity-based session linking. Those stay in burn.

## References

- [`docs/sourcing-contract.md`](../sourcing-contract.md) — the record types the
  SDK must expose, mapped onto burn's reader types.
- [`docs/session-catalog.md`](../session-catalog.md) — shallow discovery and the
  per-provider capability matrix this table must agree with.
- [`docs/architecture.md`](../architecture.md) — the production call graph.
- burn's consumer contract: `DerivedRecords` in
  `crates/relayburn-sdk/src/ingest/ingest.rs`; record types in
  `crates/relayburn-sdk/src/reader/types.rs`.

## Hosted Amp projection

| Provider | Evidence | Coverage / limitations |
| --- | --- | --- |
| amp (hosted TypeScript projection) | Messages and raw evidence | `ai-hist/amp-source` retains native protocol message IDs/revisions, timestamped user/assistant text, raw message JSON, typed tool calls with native IDs/names/inputs, and normalized tool results with call IDs/statuses/outputs/errors, including mixed messages. Each native message keeps an `amp:<session>:<message>` convergence envelope; mixed user prose and tool results also emit a searchable `amp-tool-results:<session>:<message>` tool envelope with the same native ID/revision, preserving exact human prompt text. Other messages emit one envelope. Positional and generic IDs are rejected. A current CLI export established the field mapping. Unknown unions remain markers; user envelopes containing only tool results become tool records. No local Rust source, built-in discovery, pricing or token estimates. Cloud owns transport, selection, credential custody, injection and acknowledged upload state. |

## Devin Cloud connector capture

| Provider | Evidence | Coverage / limitations |
| --- | --- | --- |
| devin-cloud | Shallow organization session listing | A host-resolved `RemoteCredential` and Devin CLI file auth use the same v3 listing, session ID, locator, stamp and preview mapping. The explicit path validates its bearer, path-safe organization ID and HTTPS or loopback URL before network access, without reading CLI files or environment credentials. Listing does not hydrate messages or send to sessions. Targeted acquisition remains a separate call; no usage, tool or file-edit evidence is inferred from listing metadata. |

<!-- BEGIN GENERATED PROVIDER CAPTURE -->
## Added provider capture matrix

Generated from provider-owned acquisition records; these cells describe fixture-proven capture.

| Provider | Evidence | Coverage / limitations |
| --- | --- | --- |
| grok | Sessions and usage | Transcripts and updates capture tools, file changes and delegation. The unified log supplies per-inference usage for covered sessions and deduplicates repeated rows. |
| muse | Runs and delegation | Resumed runs retain tool outcomes and per-step usage. Nested subagent logs link to their parents without creating standalone catalog entries. |
| devin | SQLite sessions | Visible sessions retain messages, tool states and summary markers. Hidden sessions and malformed messages are skipped. Usage accounting is unavailable. |
| pi | Messages and identity | v3 full persisted tree, native custom session and entry IDs, user/assistant/thinking/tool content, parentId and observed timestamps; v1/v2 rejected with diagnostic; duplicate native IDs at distinct live paths rejected. |
| pi | Tools and usage | Actual toolCallId joins and isError outcomes; assistant per-message usage with reported cost; standalone usage and summary usage retained in markers only, excluded from request totals; no inferred file edits. |
| pi | Control and lineage | Compaction, branch summaries, labels, metadata and parentSession retained as markers; no active-context projection, inferred relationship, resume command or live execution. |
| hermes | Messages and tools | SQLite schemas 31 and 32 native rows, tool IDs/results and reasoning; profile identity namespaced. Complete native rereads fill unknown event order without changing known remote order. |
| hermes | Usage and relationships | Session totals are not request usage. Parent native identity retained as metadata; no delegation or native resume advertised. Legacy JSONL unsupported. |
| omp | Messages and identity | Title-slot v3 native session/entry IDs and complete persisted history; ambiguous legacy direct headers rejected to prevent double admission with Pi. |
| omp | Tools and usage | Actual toolCallId joins, isError results and observed partial assistant usage; image references retained as opaque markers without reading blobs; no inferred edits or usage. |
| omp | Control and lifecycle | Title overlay and raw header/control metadata; complete rewrite retirement and partial tail preservation. No active-context projection, resume or inferred delegation. |
| antigravity | Messages and identity | Official SDK native harness JSONL steps with recorded timestamps and user/assistant text, safe user-envelope projection (including multi-line `<ADDITIONAL_METADATA>` blocks and trailing system blocks), conversation titles read from sibling `conversation_summaries.db` when present, frozen App/CLI/IDE brain roots and native conversation IDs. Full transcript preferred; message IDs derived from step positions. |
| antigravity | Control and limits | Every native step retained as a marker, including tool arguments/results, reasoning, opaque media and compact truncation. Subagents are delegated children: each `.system_generated/subagents/<child>.json` the parent writes links it to the child conversation its `conversationId` names (agent type, role and spawn-step time kept; an entry without a usable id is skipped). No tool-call joins, measured usage, model, cwd, native resume or live execution inferred. SDK-native fixtures establish parsing; actual App/CLI writer captures remain unverified. New same-timestamp message suffixes behind truncated/nonterminal steps are deferred until complete; native step-index order is preserved without changing recorded timestamps. |
| copilot | Messages and identity | Journal version 1 session.start header identity, native event UUIDs, user/assistant text, reasoningText, per-message model, provider messageId and requestId, turnId, cwd and branch from the header context, copilotVersion, every model the journal names; an event's parent is its nearest parentId ancestor stored as an event (markers between them are skipped); user messages explicitly tagged by data.source as agent- or skill-delivered are synthetic, not prompts or user turns; source-less queued hook follow-ups remain provider user messages; other journal versions rejected with diagnostic; duplicate native IDs at distinct live paths rejected and a journal declaring a new identity retires the old one. GitHub Copilot desktop 1.4.2 (SDK runtime 1.0.106) and VS Code Copilot harness sessions use the same native journal and share discovery, hydration and full sync; separate recorded desktop and VS Code fixtures verify mixed-host thread identities, tool outcomes and appended-message isolation, and a private desktop verification retained every native message ID across 15 local sessions; legacy Local workspaceStorage chatSessions mutation logs are not captured. |
| copilot | Tools and usage | Assistant toolRequests and tool.execution_complete join by native toolCallId, scoped as <parentToolCallId>/<toolCallId> under a delegating call because subagents number calls independently; success/error outcomes; assistant.message outputTokens kept verbatim as per-message usage (output only); session.shutdown modelMetrics and session.usage_checkpoint kept raw in markers as session-wide cumulative totals, excluded from request usage; no inferred file edits. |
| copilot | Control and lineage | Turn boundaries, model changes, resume, permissions, system messages, subagent lifecycle and unknown event types retained as markers with their raw parentId; subagent messages flagged sidechain by parentToolCallId and never the session preview; no child session, relationship, resume command or live execution. |
| qwen-code | Messages and identity | Ordinary native JSONL UUID parent-chain replay, native fragment aggregation, recorded timestamps/cwd/model, runtime-root and project namespaces; native tool-call/result IDs and typed arguments/results; raw branch/control/reasoning parts retained as markers. |
| qwen-code | Usage and limits | Stored assistant usage metadata per message with inclusive cache subtraction; upstream reasoning/cache-write reporting provenance is unavailable. QWEN_RUNTIME_DIR overrides QWEN_HOME; explicit roots represent runtime configuration. No live resume or managed-session transactional replay; reasoning remains raw marker evidence and managed envelopes fail explicitly. |
| kimi | Messages and tools | Current Kimi Code 2.2 native wire 1.5 canonical message events, native tool IDs/results and separate subagent wires. Streaming/context duplicates are markers rather than duplicate human turns. Millisecond timestamps, state v2 title/cwd and root/session/agent identity preserved. |
| kimi | Control and limits | Bounded raw wire markers retain controls, observed usage, reasoning and media references. No derived costs, inferred token totals, pricing, file edits, parent relationships or native resume. Legacy Python context/wire/checkpoints are unsupported; KIMI_SHARE_DIR is a legacy migration setting, current root override is KIMI_CODE_HOME. |
| cline | Messages and identity | Cline core v1 sessionId and per-message stable id, user/assistant text and thinking, assistant modelInfo and ts; user timestamps are derived from the nearest following assistant or snapshot updated_at. CLI/SDK data/sessions only; legacy VS Code tasks excluded. |
| cline | Tools and usage | tool_use.id joins tool_result.tool_use_id; is_error retained. Terminal assistant metrics are retained as bounded raw markers; request-normalized usage is unavailable because the writer can stamp aggregate run fallback. Unknown blocks remain bounded markers. No native relationship, edit or resume capability inferred. |
| codebuddy | Messages and identity | Native linear project JSONL user/assistant text, native item IDs and integer millisecond clocks, project/root-namespaced session identities, recorded cwd. CODEBUDDY_CONFIG_DIR overrides the config root; global input history and active-session metadata are excluded. |
| codebuddy | Tools and usage | Native function call/result callId joins, full inline toolResult.content including spills, raw markers and per-upstream-message rawUsage counters counted once. Embedded output paths are never read. Sidecar-only outputs, unrecognized control facts fail closed; no delegation or resume execution inferred. |
| codebuddy | Native replay | Published native recorder and fresh high-level historical restore/replay oracle prove branch tombstone, pending rewind and compaction ancestry; retained pre-compaction messages stay searchable, controls and summaries remain markers. Native reasoning nodes stay opaque; adjacent native message fragments are preserved. Native title facts use custom/AI/topic precedence. Runtime-only lane moves without durable facts cannot be inferred. |
| cortex | Messages and identity | Cortex Code CLI 1.2.18 local conversation snapshots and JSONL sidecars; persisted native session/message IDs, recorded timestamps when present, working directory, title, model and text. Missing native timestamps use a marked inference. |
| cortex | Tools and control | Nested tool-use and tool-result records joined by persisted tool_use_id and status; unsupported blocks remain markers. Per-message billable usage, file edits and child relationships are not claimed. |
| deepagents | Messages and tools | Pinned DeepAgents Code SQLite MsgPack root checkpoints v2 and v4 plus ordered messages writes; text-only message projection with native IDs and tool call/result IDs. Prompt history retains stable event UIDs, preserving repeated equal-time text through export/intake. |
| deepagents | Usage and relationships | No measured usage, file edits, child namespace relationships, offloaded history, or native resume claimed. |
| droid | Messages and identity | Native v2 session_start, message IDs/parent links, timestamps and tool outcomes verified against owned authenticated Droid 1.6.0 initial and resumed writer captures. Public SessionStore imports after each turn retain previous IDs and remain idempotent on repeat capture. Explicit llm_only/user_only and hook context stays metadata. Legacy/project roots, coherent sidecars, unsupported versions and duplicate identities are covered. |
| droid | Tools and metadata | Authenticated Droid 1.6.0 Read success/error and a second same-session Read verify native tool_use IDs joining tool_result tool_use_id and explicit is_error fidelity. Native marker links, envelope provenance and bounded tool/block metadata are retained, including non-text shapes covered synthetically; mixed human text stays distinct from tool output. Session settings and cumulative counters stay metadata; no inferred per-message usage, credits-to-token conversion, file edits or relationships. |
| droid | Lifecycle | Passive bounded head/tail discovery, selected hydration, full and scoped watch sweeps, resumed appends, deferred partial final records, full rewrites and sidecar-only updates; per-file read failures preserve the previous snapshot without blocking healthy sessions. Full transcript snapshots are limited to 128 MiB and settings to 1 MiB, with diagnostics and no retirement on failure. No agent launch or network request during acquisition. |
| goose | Messages and tools | Schema-17 SQLite text blocks and native tool request/response IDs; WAL-visible coherent snapshot. |
| goose | Usage and relationships | Session totals are not per-request usage; parent ID remains metadata; no file edits, delegation, or native resume advertised. |
| junie | Messages and tool blocks | Junie CLI 3110.7 native event journal: UserPromptEvent request IDs, A2UX Markdown/Result step IDs, latest native ToolBlockUpdatedEvent step status and output; raw journal rows retained as markers. |
| junie | Limits | No billable usage, file edits, native resume control or child relationship claimed. SubagentSpawnedEvent is a marker only; no native child session ID or child transcript was captured. Derived Markdown transcripts are not authoritative extra messages. |
| kilo | Messages and tools | Kilo CLI 7.8.15 SQLite session/message/part writer and independent export; user/assistant text, completed tool call/result, WAL-visible coherent snapshot. Multi-part prompts follow recorded native event order through rewrites. |
| kilo | Usage and relationships | Session totals are context counters, not billable request usage; parent IDs and richer parts remain bounded metadata; no native resume or legacy extension coverage advertised. |
| mistral-vibe | Messages and identity | Vibe 3.0.1 Unified store v1/minor 9 public projection entries, native entry IDs and millisecond timestamps, source and root-scoped session identity, title and cwd. Current stores only; legacy 2.x JSONL import is not covered. |
| mistral-vibe | Control and tools | Public tool effect entries provide one stable effect ID for tool-use/result join and explicit settled status. Other non-message entries are bounded markers. No per-request usage is claimed from session or context totals; native resume remains unavailable. |
| qoder | Messages and identity | Global CLI 1.1.x projects JSONL, observed sessionId and UUID/parentUuid, timestamps, cwd, model and user/assistant text; same native ID at distinct paths is rejected with a collision diagnostic. |
| qoder | Tools and control | Persisted tool_use and tool_result IDs joined; active-leaf and last-prompt retained as markers. Recorded same-millisecond order survives export/intake and matching local hydration; a contradictory native reorder still reports a conflict. Usage objects supplied to writer are discarded, so per-request usage stays unknown. No file edits or relationships inferred. Qoder CN and IDE schemas are excluded. |
| vtcode | Messages and identity | Workspace-scoped canonical events preserve native turn/item IDs and exact user-origin prompts; multi-workspace identities are namespaced to prevent same-ID collapse. |
| vtcode | Tools and usage | Native tool_call_id and call_id join; turn.completed usage recorded once on the final assistant item, thread aggregate remains a marker; no model or file-edit inference. |
| vtcode | Control and lifecycle | Compaction, completion and unrecognized records remain markers; no native resume or delegation claim. Partial tails defer replacement and complete rewrites retire removed records. |
| grok-bot | Messages and identity | Base32 transcript keys, native agent and entry IDs, normalized roster titles during shallow discovery and full capture, local avatar shape/color and inline raster profiles through `SessionStore::session_profile`, complete and truncated tails across account slots; bounded local window accumulates across captures. |
| grok-bot | Control and lineage | Widget responses, voice turns, approvals, attachments and app events retained; Cursor cloud-agent IDs recorded as observed delegation without a local child transcript. |
| grok-bot | Usage and acquisition | No local model, token or cost usage; passive local blobs only, with no host backfill, network calls or credential reads. |
| openclaw | Messages and tools | One session per OpenClaw session key for agent databases (every window: resets, isolated cron and heartbeat runs; cron run keys fold into their job); one per transcript for the pre-2026.8 JSONL store. Agent schema 19-31 transcript rows (JSON, or zstd from schema 23) and verified cold archives (file or SQLite, from schema 21), plus the JSONL store (`sessions/*.jsonl` with its `sessions.json` index), full entry tree with native entry IDs, user/assistant/thinking/tool content, toolCallId joins and isError outcomes; session key, agent ID and channel retained as metadata; heartbeat and wake prompts are controls. A session the agent database holds is read from it, never also from JSONL. |
| openclaw | Usage and relationships | Assistant per-message usage with reported cost, one request per provider responseId; delivery mirrors, transcript-only rows and CLI-harness rows carry no request usage. Session windows, previous session and parent/spawn keys retained as metadata; no relationship, resume or live execution advertised. Reset/delete archives, compaction checkpoints and the doctor's import archive are not read; a deleted session retires. |
| capy | Hosted transcript | Capy keeps no transcript files on this computer. Cloud uploads a bound thread to hosted History as source capy, with the jam id as the session id. Local discovery returns nothing. |
| capy | What this source is not | A jam id and a relay agent name (capy- plus the first 8 characters) are not sources. Passing either as the source returns invalid source. Read the hosted session with source capy, or message the relay agent. |
<!-- END GENERATED PROVIDER CAPTURE -->

### Embedded Codex image evidence

An image attached to a prompt is session evidence even when the prompt has no
text. Capture only raster bytes embedded by the harness, capped at 1 MiB per
image, as self-contained Markdown blocks sharing the native message identity.
Images remain outside prompt-history text and usage-attribution keys.

Following local file paths or downloading remote URLs was rejected: later sync
cannot establish that those bytes are the bytes the model originally received,
and a transcript must not authorize filesystem or network reads. Dropping all
images was rejected because it loses the evidence needed to understand an
image-only turn. Unsupported or oversized references become explicit unavailable
blocks. Copies increase database and upload size; replay therefore needs bounded
pages that preserve whole supported images. This policy validates raster headers
and size, not image semantics or visual redaction.

## Incremental acquisition scheduling (2026-10-24)

The capture matrix above remains the evidence contract. Embedders can now retain
exact watcher paths through `SyncOptions::paths` and reconcile provider-owned
watch roots with a resumable `Reconciliation` round. Primary Claude/Codex JSONL
uses durable byte cursors without global stamp-map work; sidecar and provider DB
inputs retain their existing acquisition boundaries. This does not broaden
selected-only consent or replace the full destination-repair audit. See
[sourcing SDK scheduling](../sourcing-sdk.md#incremental-embedder-scheduling)
for the per-input limitations and continuity recovery cadence.
