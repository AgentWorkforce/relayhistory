# relayhistory owns session sourcing; burn consumes evidence through a Rust SDK

- **Status:** Accepted
- **Date:** 2026-09-19
- **Issue:** [#161](https://github.com/AgentWorkforce/relayhistory/issues/161)
- **Epic:** [#160](https://github.com/AgentWorkforce/relayhistory/issues/160)
  (burn side: [AgentWorkforce/burn#553](https://github.com/AgentWorkforce/burn/issues/553))
- **Supersedes:** nothing. First ADR in this repository.

This record preserves the original ownership decision. Burn now consumes
`ai-hist`. The [sourcing contract](../sourcing-contract.md) describes current
SDK behavior. The [capture matrix](#capture-matrix) is a maintained appendix.

## Context at the time of the decision

RelayHistory and Burn independently parsed Claude Code, Codex and OpenCode.
Changes required two implementations, and they disagreed on details such as
when to deduplicate Claude usage copied across content blocks.

## Decision

1. **RelayHistory owns acquisition, parsing and storage for every harness.**
   It captures messages, content blocks, usage, model and request metadata,
   tool calls and results, file edits, markers, control records, relationships
   and session metadata. It owns source discovery, watch roots and checkpoints.

2. **Burn consumes evidence through `SessionStore`.** Burn owns pricing,
   cost, activity classification, inference grouping, span trees, analytics
   and its own ledger, fingerprints and enrichment stamps.

3. **The Rust SDK is one published crate, `ai-hist`.** Embedders use
   `SessionStore` and typed evidence. Raw SQLite connections stay behind
   `unstable-internal`. Cargo semver and the public API snapshot govern
   compatibility. JavaScript consumers use the TypeScript SDK.

4. **All writers use the same implementation.** A consumer that needs fresh
   evidence can call the crate in process. The crate owns the SQLite schema,
   transactions, locking, migrations and recovery.

## Alternatives rejected

- **Share parsers alone.** Separate ingest loops would still duplicate
  cursor management, file watching, recovery and storage bugs.
- **Consume the TypeScript SDK or NDJSON from Burn.** Neither provides the
  in-process incremental Rust API Burn needs.
- **Extract a third parser repository.** A parser-only crate would still need
  the identity, relationship and storage layers already in RelayHistory.
- **Publish separate core and engine crates.** Both contained parsers and
  consumers depended on both. They were [merged into `ai-hist`](https://github.com/AgentWorkforce/relayhistory/pull/185).

## Store shape: one writer implementation, not one writer process

Burn keeps its own ledger and accesses `ai-history.db` only through
`SessionStore`. A read-only handle adds no writer and rejects `sync`.
A host responsible for freshness can run `sync`, `hydrate` or `watch` in
its process. Multiple processes can therefore write through the same crate.

The crate owns the schema and migrations, whole-run `SyncRunLock`,
per-session hydration locks, WAL busy handler and `.sync-state.json`
merge and crash recovery. Consumers must preserve those boundaries.

### Relationship to #47

A stopped writer can hold a SQLite lock beyond the retry budget. The
[follow-up decision](2026-09-28-sqlite-writers-stay-direct-no-append-only-spools.md)
retains direct writers and records the conditions for revisiting spools.

## Consequences

- Add harness acquisition in RelayHistory. Keep pricing, cost, token estimation,
  activity classification and similarity-based linking in Burn.
- Document capture changes with the fixtures that demonstrate them. See
  [adding a provider](../session-catalog.md#adding-a-provider) and the
  [provider descriptors](../../providers/history-sources/). Update generated
  cells through the descriptor and `node scripts/generate-history-providers.mjs`.

## Capture matrix

This appendix documents provider evidence separately from the decision.
For current field semantics see the [sourcing contract](../sourcing-contract.md)
and [session catalog](../session-catalog.md). See also the
[generated matrix for additional providers](#added-provider-capture-matrix).

Legend:

- **✓** — captured from the provider, stored in the ledger, and readable back.
- **◐** — partial: captured but lossy, or stored but not exposed as typed
  evidence, or available only from the shallow catalog read.
- **✗** — not captured. The provider record is read and discarded, or never
  read.
- **—** — not applicable, and therefore not a backlog item: the provider emits
  nothing to capture, or the record type does not apply to that source at all.

Each Codex cell covers rollouts in both encodings
Codex stores: plain `rollout-*.jsonl` and the zstd-compressed
`rollout-*.jsonl.zst` it writes for a finished session. A rollout is captured
under its `.jsonl` locator either way and keeps that identity when Codex
compresses it ([session catalog](../session-catalog.md)).

Codex also captures paginated thread history from its SQLite stores. With a nonempty
`CODEX_SQLITE_HOME`, those stores live separately from the rollout tree under
`CODEX_HOME`. Both layouts use the Codex thread ID. A verified item append preserves existing
event row IDs when the rollout has no competing evidence. Possible overlaps
are reconciled across both sources, as described in the [session catalog](../session-catalog.md).

Large primary Claude Code transcripts (over 8 MiB) normally checkpoint the metadata
fold and record walk in batches during first acquisition. Ordinary and exact-path
sync validate the scanned prefix on growth and commit each record position with
its evidence. Exact capture stays shallow until completion. Retention invalidates
provisional positions. Compaction preserves omitted turns, while replay of a
changed native record retires its superseded project prompt and preserves flat
log observations.

When a session already has remote events, first exact-path capture may use
the regular reader. It processes the selected session in one transaction,
so cancellation leaves no record-batch progress to resume.

Local order repair and journal cleanup run in batches.
Reconciliation against retained order constraints can require the atomic
planner. See the cancellation and rewrite fixtures in `ingest/claude_progress`.

Complete Claude, Codex, Cursor, Grok, Muse and OpenCode reads capture same-timestamp event order and can enrich legacy unknown ranks. Incremental suffix reads do not infer the unseen prefix. Known remotely backed ranks remain protected; see the [ordering decision](2026-10-29-durable-source-event-order.md).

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
| Compaction / summary markers                                       | ✓      | ◐     | ✗      | ✓    | ✗    | ✓        | ✓     | [#165](https://github.com/AgentWorkforce/relayhistory/issues/165) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                                                                                         |
| Control / lifecycle rows                                           | ✓      | ✓     | ✗      | ◐    | ✓    | ✓        | ◐     | [#165](https://github.com/AgentWorkforce/relayhistory/issues/165), [#180](https://github.com/AgentWorkforce/relayhistory/issues/180)                                                                                                                                          |
| Relationship — delegated                                           | ◐      | ✓     | ✓      | ◐    | ✓    | ✓        | —     | [#170](https://github.com/AgentWorkforce/relayhistory/issues/170) / [#168](https://github.com/AgentWorkforce/relayhistory/issues/168)                                                                                                                                         |
| Relationship — fork / resume / continuation                        | ✓      | ✓     | ✗      | ✗    | ✗    | ✗        | —     | [#170](https://github.com/AgentWorkforce/relayhistory/issues/170)                                                                                                                                                                                                             |
| Session metadata (cwd, branch, versions)                           | ◐      | ✓     | ◐      | ◐    | ◐    | ◐        | ◐     | [#164](https://github.com/AgentWorkforce/relayhistory/issues/164), [#177](https://github.com/AgentWorkforce/relayhistory/issues/177)                                                                                                                                          |
| Provider-native session kind (`sessions.session_kind`)             | —      | —     | —      | ✓    | —    | —        | —     | Grok `summary.json` records `session_kind: "subagent"` even without a parent id; root listings use this observed fact. |
| Session title (`sessions.title`)                                  | ✓      | ✓     | ◐      | ✓    | ✗    | ✓        | ✓     | grok: observed CLI `summary.json` `generated_title`, then `session_summary`, then legacy/export `title`; cursor: the composer `name` for a conversation read from the editor's `state.vscdb`, none for a transcript or chat store; muse keeps the name in its own app store, which is not read |
| Agent name (`sessions.agent_name`)                                | ✓      | —     | —      | ✗    | —    | —        | ✗     | claude: the latest `agent-name` record (the name Agent Relay and other sessions address it by), kept apart from `title`; the shallow scan sees the transcript head and tail, the full ingest every rename. grok and devin parse an agent name but do not catalog it yet. Like `title`, omitted from content-off reads |
| Lifecycle facts (`sessions.lifecycle_json`)                        | ◐      | ◐     | ◐      | ◐    | ✗    | ◐        | ✗     | durable thread state read from the harness's own store, never inferred: claude — archived / parent / effort from the Claude desktop app's session files (Claude Code records no archive state); codex — archived, pinned, spawning thread, effort from `state_5.sqlite` `threads`; cursor — `composerHeaders.isArchived`; grok — `signals.json` `compactionCount`, `summary.json` `reasoning_effort`; opencode — archived, parent, fork origin, shared from `session_v2`. muse and devin hold none (devin's `hidden` sessions are not indexed at all). Adapter providers and every field's origin are listed under [Lifecycle facts](../session-catalog.md#lifecycle-facts). Absent means unknown, never false |
| Sanitized Git remote (`sessions.repo_url`) | ◐ | ◐ | — | — | — | — | — | RelayHistory captures checkout origin and prefers Codex’s recorded remote. A valid key can exist without a storable URL. See [session catalog](../session-catalog.md). |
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

### Reading the matrix

**Usage.** Claude can repeat `message.usage` across blocks. The crate
deduplicates these copies and the `session_requests` view counts the request
once. Consumers should sum eligible `SessionEvidence::requests`, never raw
block counters. Codex derives deltas from cumulative counters and retains
`usage_snapshot` markers even for turns without assistant messages.
See [usage accounting](../usage-accounting.md).

**Markers and controls.** `session_markers` stores compaction boundaries,
summaries and lifecycle evidence. `session_events.control_kind` distinguishes
user-role control records from human prompts so wrappers stay out of prompt
history and attribution. See the [marker contract](../sourcing-contract.md#3-markers--compactionevent-and-control-rows).

**Relationships.** The five values are `delegated`, `materialized_local`,
`continuation`, `fork` and `resume`. Record only what provider evidence supports.
Cursor's subagent path names both ends. Claude sidecars without a child
identity can yield an unlinked edge. See [session topology](../architecture.md#session-topology)
and [continuity](../architecture.md#continuity).

**Coverage.** A catalog row's `discovery_state` tracks indexing. The
[hydration capability](../sourcing-contract.md#8-per-source-capability-declaration)
reports the evidence actually available, which can still be partial after indexing.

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
| claude | Requests and subagents | Transcripts retain usage on each record, request and message IDs, tool outcomes and compaction markers. Subagent sidecars link children to their parent when an agent ID is available. Catalog fixtures cover sanitized Git origins, linked worktrees and checkout changes. |
| claude | Desktop Chat discovery (optional Rust provider) | Explicitly shared Claude-origin Desktop caches supply active conversation/native-session mappings only, scoped to the authenticated organization and verified against a unique remote Chat binding. Archived, temporary, deleted and uncached chats are unavailable. At most 100 recent cached rows are validated; duplicate or deleted rows do not spend the host result limit. Already-listed chats merge verified Chat activity into one discovery candidate, so a stale Code listing cannot hide newer Chat activity. Equal-time mapping conflicts and cross-conversation native-ID collisions, including excluded rows, are quarantined without blocking healthy chats. Known archived/temporary IDs and every competing native ID refuse hydration. Known temporary per-chat metadata failures withhold the affected Chat fallback metadata while preserving genuine authenticated Code rows and healthy validated chats with a bounded partial-discovery warning and no retries; authentication, binding and unknown failures remain fatal. Limited discovery refills vacated slots from the remaining Code cursor within one shared page budget, without revalidating cached Chats or reintroducing withheld IDs. Known temporary HTTP, DNS or typed network failures during optional refill stop pagination without discarding healthy results already discovered; initial Code-list failures remain fatal. If temporary failures leave no healthy candidates after bounded refill, discovery fails and publishes no validated projection. Concurrent enumerations on a shared provider serialize projection invalidation and publication. No ambient cookies or cached transcript merge. |
| claude | Native Chat container history (optional Rust provider) | Only a first-page teleport 404 permits authenticated native-event fallback. Complete bounded pagination, sequence continuity from one, exact duplicate handling and unambiguous container identity are required. Native message IDs, timestamps and parser-supported prompt/event/tool/edit content are preserved. Coverage is partial for pre-container or legacy history, other branches, uncached conversations and relationships; a full observation cannot downgrade. Missing prefixes, gaps, conflicting duplicates, invalid termination and the 100-page or 16 MiB response bound report EVIDENCE_PARTIAL. |
| codex | Rollouts and usage | Active, archived and compressed rollouts retain messages, tool calls, thread relationships and cumulative token counts. A complete rollout takes precedence over SQLite for the same thread. Catalog fixtures cover recorded remote precedence, key-only remotes and stale checkout directories. |
| codex | Rollout | Existing rollout fixtures retain primary parsing and snapshots. |
| codex | SQLite thread history | The SQLite pair can live under CODEX_SQLITE_HOME while rollouts remain under CODEX_HOME. Synthetic cases cover pruned, primary, truncated, legacy, child, and archived threads; native items, tools, edits, markers, and cumulative token total. |
| cursor | Transcripts and chat stores | Transcripts capture prompts, assistant messages and tool calls. Subagent paths identify parent sessions. Chat stores supply conversations without transcripts. Usage accounting is unavailable. |
| grok | Sessions and usage | Transcripts and updates capture tools, file changes and delegation. The unified log supplies per-inference usage for covered sessions and deduplicates repeated rows. |
| opencode | SQLite and legacy JSON | Both layouts retain messages, tool outcomes and parent session IDs. SQLite assistant messages include model and token data when present. |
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
| droid | Lifecycle | Passive bounded head/tail discovery, selected hydration, full and scoped watch sweeps, resumed appends, deferred partial final records, full rewrites and sidecar-only updates; per-file read failures preserve the previous snapshot without blocking healthy sessions. Full transcript snapshots are limited to 128 MiB and settings to 1 MiB, with diagnostics and no retirement on failure. Synthetic Factory API fixtures cover oversized canonical body projection, stable native IDs and delivery of later turns. No agent launch or network request during acquisition. |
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
| grok-bot | Control and lineage | Widget responses, voice turns, approvals, attachments and app events retained; trimmed windows recorded as `truncated_tail` markers, with a `lost_tail` marker where the app cut entries no capture held; Cursor cloud-agent IDs recorded as observed delegation without a local child transcript. |
| grok-bot | Usage and acquisition | No local model, token or cost usage; passive local blobs only, with no host backfill, network calls or credential reads. |
| openclaw | Messages and tools | One session per OpenClaw session key for agent databases (every window: resets, isolated cron and heartbeat runs; cron run keys fold into their job); one per transcript for the pre-2026.8 JSONL store. Agent schema 19-31 transcript rows (JSON, or zstd from schema 23) and verified cold archives (file or SQLite, from schema 21), plus the JSONL store (`sessions/*.jsonl` with its `sessions.json` index), full entry tree with native entry IDs, user/assistant/thinking/tool content, toolCallId joins and isError outcomes; session key, agent ID and channel retained as metadata; heartbeat and wake prompts are controls. A session the agent database holds is read from it, never also from JSONL. |
| openclaw | Usage and relationships | Assistant per-message usage with reported cost, one request per provider responseId; delivery mirrors, transcript-only rows and CLI-harness rows carry no request usage. Session windows, previous session and parent/spawn keys retained as metadata; no relationship, resume or live execution advertised. Reset/delete archives, compaction checkpoints and the doctor's import archive are not read; a deleted session retires. |
| capy | Hosted transcript | Capy keeps no transcript files on this computer. Cloud uploads a bound thread to hosted History as source capy, with the jam id as the session id. Local discovery returns nothing. |
| capy | What this source is not | A jam id and a relay agent name (capy- plus the first 8 characters) are not sources. Passing either as the source returns invalid source. Read the hosted session with source capy, or message the relay agent. |
| claude-cowork | Local Cowork chats | Off by default. Set AI_HIST_CLAUDE_COWORK=1 for environment discovery or configure explicit provider roots. Manifest title and times join main-thread text, inline tool names, IDs and results, and image markers by cliSessionId. Control text is excluded from prompts. No tool arguments, private thinking, account metadata, cwd, image bytes, sidechains, audit logs, plugin trees, usage or delegation. |
| aside | Local Aside tasks | Off by default. Set AI_HIST_ASIDE=1 for environment discovery or configure explicit provider roots. Environment discovery follows an absolute ASIDE_HOME. Per-account bayside.sqlite read from one coherent WAL snapshot: user inputs, assistant text and thinking, tool calls and results by native call ID, per-message usage with reported cost, and every other event as a bounded marker. Tasks whose latest event is a delete tombstone and child streams without messages are skipped or retired. No settings, credentials, vault, accounts, image bytes, browser state or legacy v1 messages.jsonl. |
<!-- END GENERATED PROVIDER CAPTURE -->

## Embedded Codex image evidence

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


### Claude Desktop cloud chat evidence

The optional Rust host supplies explicitly shared Claude Desktop app-data roots.
The cache supplies conversation/native-session discovery for the authenticated
organization, never transcript content or a history cutoff. The provider API
confirms the session ID and unique Chat binding. Only a first-page teleport 404
permits native `/events` fallback. Native acquisition validates all pages,
provider termination evidence, contiguous sequences from one, exact duplicates,
and unambiguous container identity. Invalid ranges return `EVIDENCE_PARTIAL`.

| Claude Desktop Chat evidence | Coverage | Evidence and limits |
| --- | --- | --- |
| Conversation/native mapping | ◐ | Active cached conversation rows in the authenticated organization, verified remotely; uncached, archived and deleted rows are unavailable. |
| Native container history | ◐ | Authenticated native payloads preserve message IDs, timestamps, parent and tool links. Sequence continuity proves this returned container range, not whole Chat ancestry. |
| Pre-container, legacy and other branches | — | No authorized complete Chat REST history source was verified. The current Code OAuth grant returns 403. No cookie fallback or cached/native content merge. |
| Evidence kinds | ◐ | Existing normalized output includes complete parser-supported container kinds including empty sets, without relationship coverage, exposing partial capability to consumers. |
| macOS acquisition | ◐ | Authenticated native snapshot contains74 events; normalized output preserves all10 visible text turns in order, five history prompts,36 session events and the marked injection/acknowledgement. Native sequence/block indices break equal-timestamp ties; public reads retain timestamp-primary ordering. Previous cache-merge passes are not completeness evidence. |
| Windows acquisition | ◐ | Hellerud native API snapshot contains95 events; all6 visible text turns match in order, including original prompt and marked injection/ACK verified on screen. The production reader/range modules pass16 native Windows tests. Installed Desktop upload remains pending. |

The cache reader follows active LevelDB manifests and tombstones without opening
or locking the engine or changing provider files. Stored bytes, expanded blocks,
reconstructed keys, record counts and V8 reference expansion have bounded budgets.
Synthetic tests cover WAL/CRC, stale tables, tombstones, variable-width database
IDs, V8 framing/reference limits, pagination, gaps, duplicates and identity.
Manual profile tests require explicit credential and app-data roots; CI never
reads ambient profiles. Full teleport acquisition retains its existing contract
and does not depend on cache availability.
