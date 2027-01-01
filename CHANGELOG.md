# Changelog

User-facing release notes for RelayHistory. Every public package — the `ai-hist` npm package and CLI, `ai-hist-native` and its platform packages, `ai-hist-mcp`, the optional history plugins, and the `ai-hist` crate on crates.io — is released in lockstep at one version, tagged `sdk-ts-v<version>`.

This project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a breaking change is a minor release.

## [Unreleased - Minor]

### Added

- The Rust provider-sources API exposes typed, currently validated Claude Desktop Chat mappings independently of idle age for explicit display and selection. It grants no registration, delivery or upload authority.

### Fixed

- Temporary Claude Chat metadata failures withhold affected fallback metadata while preserving genuine Code sessions and other validated chats, with a partial-discovery warning and no implicit retries. Authentication and Chat binding failures still reject the pass.
- Concurrent discovery on a shared Claude provider no longer lets an older successful pass restore a Chat projection after a newer failed pass.

### Rust API

- `history_provider_sources::remote::claude_web_provider` constructs the typed Claude provider; after successful enumeration, `ClaudeWebProvider::validated_chats` exposes the same pass’s validated mappings through `ValidatedClaudeChat::session_id` and `organization_id`. The `ai-hist` engine API and database schema are unchanged.

## [0.67.0] - 2026-12-29

### Added

- The Rust `history-provider-sources` host API can explicitly include shared Claude Desktop conversation caches, scoped to the signed-in organization and checked against the native cloud session binding. The cache supplies discovery metadata only. Archived and temporary chat exclusions survive cache reconciliation even when their native session ID is absent. Authenticated native event snapshots cover the verified container, with partial coverage for unproved relationships and pre-container Chat history.

- Aside desktop task history is a new opt-in source, `aside`. It is off by default because these tasks record browsing on signed-in sites: set `AI_HIST_ASIDE=1` or configure an explicit provider root. Each local account's `~/.aside/u/<n>/bayside.sqlite` (or `$ASIDE_HOME/u/<n>/bayside.sqlite` when an absolute `ASIDE_HOME` is set; task IDs stay the same as for that database reached through an explicit root) is read from one coherent WAL snapshot: prompts, answers, thinking, tool calls and results, and per-message usage. Deleted tasks are skipped and retired. Settings, credentials, the vault and image bytes are never read.

- The object-store plugin supports sealed `backfill` epochs and `resumed` epochs in manifest v1. Live clients continue from their own source offset. The Rust reader also validates `adopted` epochs from cold exports. Writer takeover remains outside the plugin.

- Grok Bot sessions record a `lost_tail` marker when the app's bounded local window moved past entries the store never captured, with the reason, the time captured through and the cut boundary, so readers can show where history is missing.

### Changed

- `ai-hist-native` no longer ships all eight platform binaries in its root package; each install gets only the binary from its own `ai-hist-native-<platform>` package, saving about 45 MB of download and 110 MB on disk.

### Fixed

- Claude Desktop chats already returned by the Code session list now refresh from their verified Chat activity instead of retaining a stale listing stamp.

- Conflicting Claude Desktop cache mappings at the same timestamp now report `EVIDENCE_PARTIAL` instead of selecting a native Chat session by cache-read order. Native IDs shared by different conversations are quarantined even when one mapping is archived or temporary, while healthy chats remain available. Newer mappings and exclusions retain their precedence.

- `claude-web` reads the native event stream when a Claude Chat session has no teleport transcript, preserving native message identities, envelope timestamps and validated sequence order. Missing prefixes, gaps, conflicting duplicates, invalid pagination and attempts to replace a previously full observation with a narrower container return `EVIDENCE_PARTIAL`.

- `SessionStore::forget_evidence` no longer deletes the only local copy of older Grok Bot entries. A Grok Bot session is now skipped, and counted in `skipped_unrecoverable`, once the app has dropped any entry stored for it from its bounded local tail; `include_unrecoverable` still forgets it. Previously such a session was forgotten by default and hydrating it restored only the entries still in the tail.

- Interrupted first imports of large Claude Code transcripts now resume from committed batches during ordinary and exact-path sync. An actively growing file can wait for the next pass while sibling transcripts finish.

### Rust API

- The object-store plugin's `ObjectKey` supports standard string parsing through `FromStr`, with the same validation as `TryFrom<&str>`.
- `history-provider-sources::remote::provider_with_claude_app_data` and `ClaudeWebProvider::with_app_data` explicitly compose shared Desktop content roots separately from provider credentials. The `ai-hist` engine API is unchanged.
- The engine and optional Rust provider plugin use rusqlite 0.41.1 consistently, including fallible unsigned conversions and mutable callback registration. Scoped continuity lookups remain indexed and temporary busy budgets restore the production retry handler. Consumers using the unstable SQLite access API must use the matching dependency version.
- Added `Source::Aside` for filtering and reading persisted Aside desktop task history.

## [0.66.2] - 2026-12-17

### Changed

- Claude sync checks file metadata in parallel for large projects and avoids scanning the event archive when a short transcript fits in one transaction.

## [0.66.1] - 2026-12-17

### Changed

- Importing a single Claude transcript now checks only the relevant observation stamps and project identities, reducing delays during uploads and retention pruning.
- Claude sync spends less time checking unchanged transcripts and sessions that share a project directory.

## [0.66.0] - 2026-12-16

### Added

- Claude and Codex session listings now include a sanitized Git repository URL when available. Codex prefers the remote recorded by the provider even if the local checkout has moved.

- Search supports `snippetOnly` in the TypeScript SDK, `snippet_only` in MCP `search_history`, and `--snippet-only` in the CLI to omit full prompt bodies while preserving match-centered snippets and event references.

### Changed

- Codex SQLite fallback preserves event row IDs on verified appends without competing rollout evidence and avoids rereading unchanged child rollouts on filesystems with reliable change times.
- CLI help and getting-started documentation now disclose local Antigravity transcript marker limits and Agent Relay Desktop team upload, hide, and delete controls.
- Factory session history now bounds oversized canonical messages and tool results (>16 KB fields inside >1 MB records) to deterministic byte-length and SHA-256 omission summaries while preserving native record identities and raw capture.
- Moved `@modelcontextprotocol/sdk` and `zod` from mandatory `ai-hist` dependencies into `ai-hist-mcp` (and removed them from `ai-hist` peer dependencies to avoid `npm ERESOLVE` conflicts in non-MCP projects), cutting `ai-hist` production lockfile dependencies from 94 to 1. Direct imports of `ai-hist/mcp-server` without those packages now return actionable install instructions.

### Fixed

- Explicit Devin Cloud listing, acquisition and send errors hide the host-supplied API base URL, including sensitive path segments echoed by a failed request.
- OpenCode session usage normalization now deduplicates per-message token payloads across multi-event assistant turns instead of overcounting repeated event rows, while preserving raw per-event `usage_json`.
- `maxTotalContentChars` is now enforced as a hard response budget across SDK array search, SDK paged search, and MCP `search_history`, including single oversized matches (truncating match text to stay within budget with `contentTruncated: true`).
- The session catalog now reports the Claude client that opened a fork when its copied history fills the start of the transcript. Previously indexed forks are checked again on discovery.
- Unknown stored `discovery_state` values now normalize consistently to `"shallow"` in both Rust (`ai-hist`) and TypeScript (`sdk-ts`).

### Rust API

- `CatalogSession.repo_url` omits credentials, URI queries and fragments. `project_identity::identity_for` applies the same rules to catalog keys and escapes literal SCP path delimiters. A remote can yield a key even when no URL can be stored. Public signatures are unchanged.
- Added `Source::ClaudeCowork` for local Claude Desktop Cowork chats (`claude-cowork`).

- `history_provider_sources::remote::provider_with` constructs a `devin-cloud` provider from a host-resolved `RemoteCredential`. It uses the same shallow listing and identity mapping as file auth, while validating credentials without CLI file or environment lookup.

## [0.65.0] - 2026-11-30

### Breaking Changes

- Session evidence contract 5 adds full-session evidence, prompt identities and recorded event ordering.
- The native contract is now 31 and the session catalog contract 8: catalog rows carry `lifecycle`. The TypeScript SDK and the `ai-hist-native` addon must be upgraded together.

### Added

- Catalog sessions carry `lifecycle`: the durable state a harness keeps about a thread (archived and when, pinned, hidden, parent session, fork origin, shared, renamed, compaction count, reasoning effort), read from the harness's own store by `sync` for Codex, OpenCode, Claude Code sessions run by the Claude desktop app, Cursor, Grok, Antigravity, Kilo, Goose, Kimi, Droid, OMP, Qwen Code, Grok Bot and Mistral Vibe. A fact no store records is absent, never `false`. `docs/session-catalog.md` lists where each is read from. Sessions already catalogued gain their facts on the next `sync`.
- `getSessionEvidence` reads a complete stored session snapshot with evidence-kind selection, optional transcript omission, provider identities and usage.
- The CLI and SDK expose retention policy previews, explicitly applied bounded pruning with upload protection, and database compaction for reclaiming free space.

### Changed

- Antigravity sessions now use their native conversation ID directly instead of a `root:<sha256>:` prefix, matching live discovery and other UUID-based providers; existing pre-v5 `root:<sha256>:<id>` local rows are retired automatically during discovery and sync (`antigravity_transcript_v5`).
- Claude session hydration skips an archive-wide event scan when capturing a new transcript or reading a saved session in one transaction.
- Export schema version 3 carries stable prompt-event identity and source-order evidence; new readers continue accepting older snapshots.
- On macOS, `watch` notices new transcripts sooner by watching recently active session directories with kqueue, and skips FSEvents' duplicate notice for a file kqueue just reported when the file is unchanged, while FSEvents still covers everything else.

### Fixed

- Updated dependencies used for MCP requests, compressed session rollouts, and TLS verification in cloud provider sources.

- Partial Claude scans preserve pending transcript retries when the source root is unavailable.
- Remote evidence rejects oversized integers instead of rounding them into floating-point values.
- Applied retention changes report the saved policy.
- Native prompt change feeds retain session-scoped deletion identities after upgrades.
- Large Claude imports and rereads release the database writer between chunks; overlapping Claude writes may return `SQLITE_BUSY`.
- User-turn pagination keeps timestamp and event ID anchored to the same row, including mixed recorded-order and legacy events.
- SDK, CLI and MCP event reads preserve provider-native record types, API message IDs and request spans.
- Retained matching remote evidence survives retirement of its direct local source, without allowing conflicting snapshots to replace local evidence.
- Repeated DeepAgents prompts with equal text and timestamps retain separate history rows through export and remote intake, using stable native event identity.
- Capture operations restore their output policy on return and unwind, and concurrent quiet calls no longer silence progress in other threads.
- Codex resume commands in the TypeScript SDK no longer depend on the recorded project directory, matching Rust CLI behavior.
- Same-timestamp event order survives export, source intake and hydration; conflicting retained order is rejected without partial writes.
- Antigravity user prompts now unwrap `<USER_REQUEST>` even when `<ADDITIONAL_METADATA>` includes extra lines after the timestamp (such as `@[ITEM]` mention context or uploaded image lists), instead of leaking the raw XML envelope.
- Antigravity sessions now read their conversation title from the sibling `conversation_summaries.db` database during both shallow discovery and full hydration, and watch/fingerprint it so title updates are picked up.

### Rust API

- Added optional `HistoryEntry::event_uid` and `Prompt::event_uid`; callers constructing `HistoryEntry` literals must supply the field (`None` for anonymous prompt logs).
- Added nullable `Block::source_order`; session evidence contract 5 orders events by recorded source position and resolves existing event cursors through stable row identity.
- Added `SessionLifecycle`, `CatalogSession::lifecycle` and `ShallowSession::lifecycle`; callers constructing `ShallowSession` literals without `..Default::default()` must supply the field. `EvidenceRow::Session` now boxes its `ShallowSession`, like `EvidenceRow::SessionEvent`; serde output is unchanged.
- Added `ProviderRoots::with_codex_sqlite_home` for callers that supply a mapped Codex SQLite directory separately from the rollout root.

## [0.63.1] - 2026-11-27

### Fixed

- Codex discovery and capture honor `CODEX_SQLITE_HOME` for database-only threads when the SQLite stores live outside `CODEX_HOME`. Rollouts and archived sessions still use `CODEX_HOME`.

## [0.63.0] - 2026-11-26

### Breaking Changes

- The native contract is now 30: the TypeScript SDK and the `ai-hist-native` addon must be upgraded together, and an older addon is rejected.
- The MCP `search_history` tool returns an envelope `{matches, nextCursor, truncated, totalContentCharsUsed}` instead of a bare array of matches.

### Added

- Search matches carry a match-centered `snippet` (with `contentTruncated` and `snippetStartOffset`), echo grouping (`groupId`, `groupSize`, `echoCount`, `groupTruncated`, `isPrimary`), `origin`, `controlKind`, `eventUid` and an `eventRef`; `prompt` still holds the full text. Search accepts `sessionId`, `kinds`, `origin`, `maxContentChars` and `maxTotalContentChars` filters and budgets.
- The MCP `search_history` tool rejects unknown arguments instead of silently dropping them.
- Object-storage session manifests can carry repository evidence (`session.repo`: canonical remote and root commit, never credentials), so sessions keep one repository identity across renames, transfers and remote URL changes.

### Changed

- Search pages return group primaries only: assistant and tool rows that repeat a prompt verbatim (or are linked to it) collapse into that prompt as counted echoes. Two identical-wording user prompts at different timestamps both stay primaries.

### Fixed

- `origin: 'unknown'` search now returns ordinary assistant and tool rows (a NULL `control_kind` no longer drops them), and every origin filter returns only rows whose reported origin matches it.
- Grouped search pages no longer end early when echoes collapse or an echo's prompt sits past the first fetch bound: the search reads on until the page is complete, and a prompt's `echoCount` is the same whatever the page size; `groupTruncated` marks potentially incomplete group counts (not page completeness), so follow `nextCursor` when present even if no returned group is flagged.
- An echo now counts under the prompt it is linked to by id, or for a text-only echo the closest preceding identical prompt, instead of the newest matching prompt.
- Snippets center on the match and report `snippetStartOffset` in original codepoints even when lowercasing expands a character (for example `İ`).
- SDK `search()` returns all matches up to `limit` unless `maxTotalContentChars` is explicitly given; only `searchPage()` and MCP `search_history` apply the 20000 default budget.
- Snippets prefer a whole-token match from any query term over an earlier substring, prefix terms center at a token start, and tool payloads that serialize a prompt with escaped quotes still collapse as echoes of it; session-less rows no longer group with unrelated rows.
- Grouped search pages that hit the per-branch fetch growth cap trim results to the frontier covered by every capped branch instead of advancing `nextCursor` past unfetched matches, and hitting the empty-page continuation cap returns the pending `nextCursor` instead of ending pagination early.

## [0.62.0] - 2026-11-23

### Added

- Cursor editor (desktop app) Agent conversations that have no `agent-transcripts` transcript and no `cursor-agent` chat store are now cataloged and indexed from the editor's own database, `globalStorage/state.vscdb` in Cursor's user directory (`~/Library/Application Support/Cursor/User` on macOS, `~/.config/Cursor/User` on Linux, `%APPDATA%\Cursor\User` on Windows), under the `cursor` source with the composer id as the session id. Until now these conversations were never imported. Prompts, replies, thinking, tool calls with their ids, tool results, file edits, per-message times, the conversation's title and its workspace folder are captured; the database is opened read-only and only conversations whose rows changed are re-read.

### Fixed

- Antigravity subagents are no longer listed as separate root sessions. The subagents a conversation spawns, recorded in its `.system_generated/subagents/<child>.json`, are now stored as `delegated` children of that conversation, with their agent type, role and spawn time.
- Antigravity session titles no longer show the raw `<USER_REQUEST>` envelope when Antigravity appends further blocks, such as `<USER_SETTINGS_CHANGE>`, after the request's metadata.
- Amp thread discovery requests one lookahead row so bounded clients can report when more than 100 threads exist.

## [0.61.0] - 2026-11-19

### Added

- Cursor chats that have no `agent-transcripts` transcript are now cataloged and indexed from Cursor's own chat store, `~/.cursor/chats/<workspace>/<id>/store.db`, under the `cursor` source with the chat's id. Until now such a chat was invisible. Prompts, replies, reasoning, tool calls with their ids, tool results and file edits are captured. A chat that has a transcript is still read only from the transcript, so nothing is cataloged twice.

## [0.60.0] - 2026-11-16

### Added

- Claude messages keep who sent them: `session_events.origin_kind` stores each record's `origin.kind` verbatim (`human`, `peer`, `task-notification`, ...), and the change feed exports it with the row, so an uploaded session can tell human-typed messages from agent-to-agent traffic. Rows indexed before the column stay null and are not re-exported for it.

### Fixed

- Claude records written without a `timestamp`, such as `api-request-blob` request copies, are no longer stored at 1970-01-01. They take the time of the preceding record in their session. With no earlier time to inherit, they keep a marker with no time, and the pass reports them as `EVIDENCE_PARTIAL`. Claude and Codex `history.jsonl` lines without a usable time are skipped instead of stored at 0.
- Codex, Devin and Grok evidence with a missing or unparseable time is no longer stored at 1970-01-01. A Codex rollout line without one takes the time of the line before it, including across resumed passes; a Devin message with no time takes the session's or the preceding message's; a Grok unified-log usage row with no time and no session time waits unattached. With nothing to inherit, the evidence keeps a marker with no time and the pass reports `EVIDENCE_PARTIAL`. Session activity times, and markers, that are not known are stored as null, and a 0 stored earlier gives way to the first real time.

### Rust API

- Breaking: `SessionEvent` has a new public field, `origin_kind: Option<String>`; a struct literal must now set it (`origin_kind: None` where there is no origin).

## [0.59.0] - 2026-11-11

### Added

- A session can carry the name its agent was registered under (for example an Agent Relay worker's spawn name), so the change feed reports it as the session's `agent_name` and agent-name search can find it. A name the provider recorded itself is never replaced.

### Rust API

- Added `SessionStore::set_registered_agent_name(source, session_id, name)`. It returns whether the effective `agent_name` changed; a real change is stamped at a new revision and re-exported by the change feed. `None` clears only a name this method set. Errors: `InvalidArgument` (empty, over 128 characters, or a control character), `SessionNotFound`, and `UnsupportedOperation` on a read-only store.

## [0.58.0] - 2026-11-09

### Added

- Factory Droid local sessions are discovered and indexed automatically from native JSONL transcripts and settings sidecars, preserving messages, tool outcomes and resumed-session changes.
- `ai-hist/factory-source` projects Factory API messages into readable evidence and canonical delivery records with the same native block identities as local Droid capture, preserving raw messages and explicit tool outcomes.

### Fixed

- Reconciliation retries a failing acquisition batch one path at a time and queues a path that fails alone for retry, so one unreadable transcript no longer blocks every path after it or keeps the pass from draining.
- Resumed and forked Claude transcripts, which open with a copy of the origin session's records, are captured under the session they are named after, with a `fork` edge to the origin, instead of failing with conflicting `sessionId` values.

### Rust API

- Added `Source::Droid` with `factory` as an input alias; serialized source identity is `droid`.

## [0.57.1] - 2026-11-07

### Fixed

- Hermes history discovery and capture accept SQLite schema 32 while retaining schema 31 support, including archived messages and native tool-call identities.

## [0.57.0] - 2026-11-06

### Added

- Amp cloud transcript projection is available through `ai-hist/amp-source`, retaining native message identity, revisions, raw evidence, and typed tool calls for hosted uploaders and supporting a preinstalled CLI on persistent process hosts.
- `history-provider-sources` is published to crates.io at the release version, so Rust hosts can depend on the remote source connectors by version instead of a git pin; it requires `ai-hist` at the same exact version.

### Changed

- Codex SQLite sync reconciles large conversations with fewer repeated searches.

### Fixed

- Codex SQLite sync preserves distinct messages with identical text and restores missing evidence when an overlap marker outlives its referenced rollout event.
- Amp remote injection sends private text over stdin and treats process or stdin failures as unconfirmed submissions, preventing false acceptance and unsafe retries.
- Amp tool results retain searchable output, call identity, status and errors in hosted history as tool evidence after privacy scrubbing, keeping mixed human prompts separate from tool output.

### Rust API

- `SessionStore::retention_changes_since` returns a bounded journal of session identities affected by local retention, including both endpoints of removed relationships, so consumers can refresh membership and delegation views incrementally. Gaps and expired cursors require a full refresh.

## [0.56.0] - 2026-11-02

### Added

- Claude sessions carry the client that started them as `originator`, from the transcript's `entrypoint`: `cli` for the terminal, `claude-desktop` for the Claude app, `sdk-ts` for an SDK run. Existing sessions are re-read once to pick it up.
- Local readers accept History source `capy`. Capy has no transcript files on disk, so discovery returns nothing; a bound thread's transcript is what Cloud uploads to hosted History, with the jam id as the session id. A jam id or a relay agent name is not a source.

### Rust API

- Added `Source::Capy`. It names the hosted History source Cloud uploads for a bound Capy thread. This computer has no Capy transcript files, so discovery returns nothing.

## [0.55.0] - 2026-10-31

### Fixed

- The facade's hydration is quiet like its sync
- Report a rejected Codex SQLite pair from the locator refresh
- Carry provider skip diagnostics on the sync report

## [0.54.1] - 2026-10-30

### Added

- `@relayhistory/provider-sources` gains a `cursor-cloud` connector: `--remote` / `--all` discovery lists Cursor Cloud Agents through `GET /v1/agents`, and targeted hydration returns each agent's prompts and assistant replies (from `GET /v0/agents/{id}/conversation`, timed by its v1 runs) as `cursor` evidence under the agent's `bc-…` id. It needs a Cursor API key in `RELAYHISTORY_CURSOR_API_KEY`, `CURSOR_API_KEY` or `~/.config/relayhistory/cursor-api-key`.

### Changed

- New sessions become visible sooner because live watch capture checkpoints its WAL after the active burst instead of on the commit thread.

### Fixed

- Cursor subagent sessions are discovered and searchable: transcripts under `agent-transcripts/<parent>/subagents/` are indexed as their own sessions, by full sweeps and change-triggered scans, and linked to the session that spawned them.
- A Codex SQLite store that a quiet `sync`, `watch` or `hydrate` could not read is reported on that call's result, so an embedding host sees why Codex history is missing; the CLI still prints the skip on stderr.

### Rust API

- Added `SyncDiagnostic` and `SyncReport::diagnostics`, `TickReport::diagnostics`: what providers skipped during the sweep, with a stable code (`SESSION_SOURCE_UNAVAILABLE`, `EVIDENCE_PARTIAL`), the source and the session it names. A hydration's skips arrive on `HydrateReport::diagnostics`.

## [0.53.1] - 2026-10-29

### Fixed

- Selected Codex SQLite sessions report an unavailable source when their backing stores disappear, and fallback diagnostics honor quiet mode.

## [0.53.0] - 2026-10-28

### Added

- OpenCode 2 sessions are discovered, synced and hydrated from its `session_v2` and `session_message` tables: every session with a `session_v2` row reads from there, V1 sessions OpenCode 2 has not migrated yet keep reading from the V1 tables. Migrated sessions re-sync once, and can carry less than their V1 originals (attachments and part kinds OpenCode 2 drops).
- Session manifests record raw-chunk scrub status and stored digests; readers quarantine unscrubbed sessions.
- The object-storage plugin can scrub PII and secrets, including PGP private keys, card numbers and phone numbers, from raw session chunks before upload (`scrub::scrub_chunk`, uploaded only through `scrub::seal::put_raw_chunk`), using the same rules as the hosted service.
- The object-storage plugin's `scrub::Dropped` implements `Display` and `std::error::Error`, so callers can propagate it with `?`.
- Claude sessions catalog their `agent-name` (the name Agent Relay and other sessions address them by) as `agent_name`, apart from the title, and session change records carry it so destinations can look sessions up by agent name. The session catalog contract is now 7. Sessions already catalogued are not re-scanned to fill it: a session gets its agent name when it is first catalogued or when its transcript next changes.

### Changed

- A full `sync` that finds nothing new is much cheaper on large Codex stores.

### Rust API

- Added `ShallowSession::agent_name` and `CatalogSession::agent_name`.

## [0.52.0] - 2026-10-26

### Added

- Local history retention defaults to 30 days, supports configurable limits or forever, and evicts in maintenance batches while protecting unuploaded logs and preserving cloud copies.
- Added `SessionStore::retention_generation` and `retention::read_retention_generation` so retained catalogs can invalidate after committed local eviction without uploading deletion records.
- Added `SessionStore::session_profile`, `SessionProfile`, and `SessionAvatar` for locally observed Grok Bot names, avatar shapes, colors, and inline raster images without transcript hydration or network access.
- Added local `retention` policy read/write APIs and `SessionStore` maintenance and upload-acknowledgement methods; maintenance must be scheduled by the host.

### Changed

- A new session reaches the catalog sooner through `watch` and exact-path capture: one validated writer per capture and across watch ticks, no per-commit fsync for exact capture, and a 2 ms leading-edge settle instead of 10 ms.

### Fixed

- Grok Bot shows each bot's normalized profile name consistently across discovery and full capture, including cached chats and later renames. Invalid optional names preserve the last title; an explicitly blank name clears it.
- Grok Bot discovery reads each account roster once per pass and counts its I/O even when a bot is absent from the roster.

## [0.51.0] - 2026-10-26

### Added

- Kilo CLI history is discoverable and searchable from its native session database, preserving recorded messages, tool results and session rewrites.
- DeepAgents Code history is discoverable and searchable from native root checkpoints and message writes, including recorded tools, message revisions and compaction.
- Cline core history is discoverable and searchable from canonical message snapshots, preserving recorded messages, tool identities and rewritten conversations.
- Cortex Code history is discoverable and searchable from native snapshots and journals, preserving messages, tool results, rewrites and recorded event markers.
- Mistral Vibe 3 history is discoverable and searchable from its native session store, including journal appends, generation rewrites, messages and tool effects.
- goose history is discoverable and searchable from its native session database, preserving messages, tool results and native conversation rewrites.
- Qoder global CLI session history is discoverable and searchable from its native project transcripts, preserving recorded messages, tools, results, and resume appends.
- VT Code history is discoverable and searchable from canonical workspace journals under explicitly configured workspace roots, preserving recorded turns, tool identities, usage and control events.
- Junie CLI history is discoverable and searchable from native session journals, including recorded prompts, assistant text, tool output and event markers.
- The optional object-storage plugin (`plugins/object-store`) validates session `manifest.json` v1 and lets the desktop and server update it concurrently with compare-and-swap, without losing either side's changes.

### Changed

- The object-storage plugin rejects metadata values that start or end with a space (`Error::InvalidArgument`), because HTTP stores strip them.

### Fixed

- The object-storage plugin's filesystem store refuses keys that traverse a symbolic link under its root and never lists entries reached through one.
- Object-storage presigned URLs require a lifetime of at least one second.

- Reconciliation advances healthy roots past persistent enumeration errors while retaining failed locations for retry.
- Exact-path capture avoids materializing unused cached transcript metadata and locations.
- Unchanged Claude transcripts avoid duplicate file reads when record and metadata cursors have the same byte proof.

- Filesystem-event sync can retain exact dirty paths and reuse catalog deltas, avoiding directory enumeration, whole-catalog digest copies and a silent full-history count for an active transcript append.
- Cold reconciliation reuses current native transcript proofs without rehydrating unchanged archives.
- Safety polling can reuse native transcript proofs without creating hydration checkpoints or metadata-only revisions for unchanged history.
- Same-size transcript rewrites with a changed trusted filesystem timestamp replay their records even when bounded prefix hashes are unchanged.
- Exact-path acquisition refreshes admitted project identities without resolving unrelated catalog rows on every slice.
- Cold acquisition slices reuse validated writable connections instead of initializing the whole schema for every small file batch.
- Concurrent acquisition threads retain independent transcript caches, avoid duplicate discovery reads of captured files and release buffers and handles when each acquisition finishes.
- Reconciliation reports SQLite busy waits separately for work-based scheduling.
- Capture cancellation stops SQLite busy retries so maintenance releases its sync lease while another writer remains held.

### Rust API

- Added `Reconciliation::healthy_pass_exhausted` and `refresh_healthy_pass` for revisiting healthy roots without discarding unresolved enumeration failures.
- Added `SyncOptions::paths` for exact-path capture.
- Added `DiscoveryOptions::paths` for exact-path shallow discovery.
- Added resumable `SessionStore::reconcile` rounds with bounded directory-entry and path slices.
- Added `Reconciliation::discover_step` for bounded discovery without evidence acquisition.
- Added `Reconciliation::capture_paths` for explicit safety batches using retained native proofs without advancing directory iterators.
- Added `ReconciliationStep::sqlite_busy_wait` for measured SQLite busy-handler sleeps.
- Reconciliation retains existing atomic transcript and database acquisition boundaries.

- Added `Source::Kilo` for filtering and reading persisted Kilo CLI history.
- Added `Source::DeepAgents` for filtering and reading persisted DeepAgents Code history.
- Added `Source::Cline` for filtering and reading persisted Cline core history.
- Added `Source::Cortex` for filtering and reading persisted Cortex Code history.
- Added `Source::MistralVibe` for filtering and reading persisted Mistral Vibe history.
- Added `Source::Goose` for filtering and reading persisted goose history.
- Added `Source::Qoder` for filtering and reading persisted Qoder global CLI history.
- Added `Source::Vtcode` for filtering and reading persisted VT Code session history.
- Added `Source::Junie` for filtering and reading persisted Junie CLI history.

## [0.50.1] - 2026-10-21

### Added

- Windows arm64 (`aarch64-pc-windows-msvc`) is supported: `npm install` pulls the prebuilt `ai-hist-native-win32-arm64-msvc` addon, and `@relayhistory/provider-sources` ships a native `win32-arm64-msvc` helper.
- Qwen Code interactive session history is discoverable and searchable from native transcript files, preserving the active conversation branch, recorded messages and tool evidence.
- Kimi Code history is discoverable and searchable from current native session journals, including recorded messages, tools and separate subagent transcripts.
- Codebuddy Code history is discoverable and searchable from native project session files, including recorded messages and tool evidence.

### Removed

- The source-built Rust CLI no longer installs a background sync service: `ai-hist sync --install-service`, `--uninstall-service` and `--interval` (launchd on macOS, cron on Linux) are gone. Run `ai-hist watch`, or schedule `ai-hist sync` yourself. A service installed earlier keeps running until you remove it: `launchctl unload ~/Library/LaunchAgents/com.ai-hist.sync.plist` and delete that file on macOS, or delete the `# ai-hist sync (managed)` line from `crontab -e` on Linux.

### Fixed

- A desktop socket pointer file with more than one line (LF or CRLF) names the socket by its first line instead of never connecting.
- The relay roster, status, join and leave tools move on to the next desktop socket candidate when a Windows named pipe is busy, and report `socket_busy` (not "desktop isn't running") when none answers.
- Hermes hydration preserves remote-backed evidence when a local transcript changes, rejecting conflicting rewrites without replacing shared history.
- Source evidence intake rejects blank tool call identifiers while preserving recorded Hermes call and result identities.

### Rust API

- Added `Source::QwenCode` for filtering and reading persisted Qwen Code history.
- Added `Source::Kimi` for filtering and reading persisted Kimi Code history.
- Added `Source::Codebuddy` for filtering and reading persisted Codebuddy Code history.
- `ChangeOp::Upsert` now holds a `Box<EvidenceRow>` and `EvidenceRow::SessionEvent` a `Box<SessionEvent>`, shrinking every `Change`; match through the box (e.g. `ChangeOp::Upsert(row) => match row.as_ref() { .. }`) and wrap constructed values with `Box::new`. The serialized change feed is unchanged.

## [0.49.0] - 2026-10-21

### Changed

- OpenClaw history is one session per conversation key, as OpenClaw's own session list shows it: every reset, rollover and isolated cron or heartbeat run of a key is part of that session (`main:main`, `main:cron:<job>`) instead of one session per run, and heartbeat polls are not counted as prompts. Existing OpenClaw session IDs from agent databases change on the next sync.

## [0.48.0] - 2026-10-20

### Added

- Antigravity native transcript history is discoverable and searchable across App, CLI and IDE brain directories, with recorded user/assistant text and step markers; full transcripts take precedence over truncated compact files.
- Oh My Pi history is discoverable and searchable from its native title-slot session files, with recorded messages, tool calls and results, observed usage and control markers; shared Pi roots do not double-import these sessions.

### Fixed

- Grok Build sessions show the name recorded in `generated_title` or `session_summary`; previously cached sessions refresh their missing titles on the next discovery, sync or hydration.
### Removed

- Removed the zero-caller `discoverAndList` helper from the TypeScript SDK; callers run `discoverSessions` then `listSessionCatalogPage` directly.

### Rust API

- Added `Source::Antigravity` for filtering and reading persisted Antigravity transcripts.
- Added `Source::Omp` for filtering and reading persisted Oh My Pi session history.
- Removed `project_identity::origin_remote_url`; `project_identity(cwd).repo_url` carries the same value.

## [0.47.0] - 2026-10-18

### Added

- OpenClaw history from older installs is read too: agent databases written by OpenClaw 2026.8.1 through 2026.9.6 (schemas 19–23), and the pre-2026.8 JSONL session store (`agents/<id>/sessions/*.jsonl` with `sessions.json`); a session already imported into the agent database is read only from there.

## [0.46.0] - 2026-10-18

### Added

- OpenClaw session history is discoverable and searchable from every agent database under `$OPENCLAW_STATE_DIR` (default `~/.openclaw`, honoring `OPENCLAW_HOME` and `OPENCLAW_PROFILE`): messages, thinking, tool calls and results, per-message usage, cold-archived transcripts, and each session's key, agent and channel as metadata.

### Fixed

- Re-reading a long Pi or Copilot session no longer slows quadratically with its prompt count, and a prompt later marked as harness-written no longer keeps its history row.
- Devin remote capture skips provider-classified `code_review` and `code_review_and_analysis` sessions only when their origin is `automation`; person-started reviews and other work remain discoverable.

### Rust API

- Added `Source::OpenClaw` for filtering and reading persisted OpenClaw session history.

## [0.45.2] - 2026-10-17

### Fixed

- Grok Bot sessions no longer fail to open on one unmapped entry: entries without a usable id or time are skipped, unknown roles and message types become markers, messages to non-cloud-agent peers keep their text without a delegation edge, and an unreadable or newer roster leaves the transcript readable.

## [0.45.1] - 2026-10-16

### Fixed

- Codex SQLite recovery processes at most 50 recent threads per sweep, resumes the backlog newest-first, reports thread progress and lets uncatalogued sources run first instead of blocking later providers behind an unbounded pass.

### Rust API

- `SyncOptions::codex_sqlite_max_age_days` and its builder override the 30-day Codex SQLite recovery window; zero disables the cutoff and `AI_HIST_CODEX_SQLITE_MAX_AGE_DAYS` supplies the process default.

## [0.45.0] - 2026-10-16

### Added

- Grok Bot desktop transcript replicas are discoverable from the local Electron persistence store, including messages, widgets, voice turns, markers and cloud-agent delegation; repeated captures retain entries after the app's local window moves on.
- Codex threads whose rollout was pruned or truncated are recovered from local SQLite thread history, including assistant messages, tools, edits, relationships and a cumulative token snapshot.
- GitHub Copilot CLI session history is discoverable and searchable from `$COPILOT_HOME/session-state/<id>/events.jsonl` (default `~/.copilot`), with per-message models, reasoning, tool calls and results, verbatim per-message `outputTokens`, and every other journal event — including the cumulative `session.shutdown` usage totals — as session markers.
- `remote::send_remote_message_with` and `RemoteCredential` let a host send a remote-session message with its own resolved Devin credential instead of the connector's file/env lookup. The error-code contract is unchanged: an unusable credential fails `INVALID_ARGUMENT`, never `CONNECTOR_NOT_CONFIGURED`.

### Fixed

- Two simultaneous first hydrations of one local session both succeed; the slower one no longer fails `CONNECTOR_NOT_CONFIGURED` when the other records the session's local observation mid-lookup.
- Codex rollouts that Codex has compressed to `rollout-*.jsonl.zst` are discovered, synced, hydrated and fed to the change feed as evidence under their `.jsonl` locator; a rollout compressed after it was indexed keeps its session, locator and cursor and is not ingested again.
- The first sync of a new store records each Codex rollout's cursor, so the rollout's next append resumes instead of re-reading it from the start.
- A sync over many changed delegated Codex threads no longer re-reads every stored Codex evidence key once per thread; on a 3,858-rollout archive, a sweep after Codex compressed 3,238 of them drops from 430 s to 33 s of CPU.
- Codex forks and subagents keep their own turns: only a rollout whose `session_meta` declares `history_mode: "paginated"` is checked for parent history copied straight after the child's `session_meta`, so a subagent whose first turn carries no ordering evidence (Codex 0.90–0.99 write `turn_context` without a `turn_id`) is indexed under its own id rather than retired whole as copied history. The first `sync` (or `hydrate`) re-reads existing forks once and retires the stale `fork_replay_boundary` marker.

### Rust API

- Added `Source::GrokBot` for filtering and reading persisted Grok Bot desktop history.
- Added `Source::Copilot` for filtering and reading persisted GitHub Copilot CLI session history.

## [0.44.0] - 2026-10-14

### Added

- The `devin-cloud` connector gains a `send` operation: `remote::send_remote_message_at` posts `{"message": …}` to `POST /v3/organizations/{org}/sessions/{devin_id}/messages`, the v3 send route needing `ManageOrgSessions`. The helper exposes it as `{"operation":"send","args":{"connectorId","sessionId","message"}}`; failures keep their classification in `error.code` (`PERMISSION_DENIED`, `SESSION_NOT_FOUND`, `AUTHENTICATION_EXPIRED`, …) so a host can tell a hard refusal from a retryable one.
- Codex session transcripts retain copies of embedded PNG, JPEG, GIF and WebP attachments up to 1 MiB as self-contained image blocks, including image-only turns.

### Fixed

- Codex native shell executions now retain command and result evidence, so a session can be linked to the pull requests it pushed or updated, including when older transcripts are re-read.
- Re-reading an older Codex image recording retires its obsolete local unknown marker while preserving any remote copy.
- `@relayhistory/provider-sources` gains a `devin-cloud` connector: `--remote` / `--all` discovery lists an organization's Devin cloud sessions through `GET /v3/organizations/{org}/sessions`, and targeted hydration returns the full message history as `devin` evidence. Sign-in stays with the Devin CLI (`credentials.toml` `windsurf_api_key` + `config.json` `devin.org_id`); `RELAYHISTORY_DEVIN_API_KEY`, `RELAYHISTORY_DEVIN_ORG_ID`, `RELAYHISTORY_DEVIN_CREDENTIALS` and `RELAYHISTORY_DEVIN_CONFIG` override each piece.
- A Rust host composes an external source connector without the native addon: `SessionStore::apply_source_observations` lands a connector's enumerated rows, `source_observation` reads the observation and revision fence, and `apply_source_evidence` applies the acquired snapshot under the same transport-free intake the SDK's plugin loader uses.
- Discovery can keep a working directory under Desktop, Documents, or Downloads as its raw path instead of reading that folder. Source-plugin observations and `SessionStore::apply_source_observations` follow the same policy.

## [0.43.0] - 2026-10-13

### Added

- `@relayhistory/provider-sources` gains a `devin-cloud` connector: `--remote` / `--all` discovery lists an organization's Devin cloud sessions through `GET /v3/organizations/{org}/sessions`, and targeted hydration returns the full message history as `devin` evidence. Sign-in stays with the Devin CLI (`credentials.toml` `windsurf_api_key` + `config.json` `devin.org_id`); `RELAYHISTORY_DEVIN_API_KEY`, `RELAYHISTORY_DEVIN_ORG_ID`, `RELAYHISTORY_DEVIN_CREDENTIALS` and `RELAYHISTORY_DEVIN_CONFIG` override each piece.
- A Rust host composes an external source connector without the native addon: `SessionStore::apply_source_observations` lands a connector's enumerated rows, `source_observation` reads the observation and revision fence, and `apply_source_evidence` applies the acquired snapshot under the same transport-free intake the SDK's plugin loader uses.
- Discovery can keep a working directory under Desktop, Documents, or Downloads as its raw path instead of reading that folder. Source-plugin observations and `SessionStore::apply_source_observations` follow the same policy.

### Rust API

- Added `SessionStore::source_observation`, `SessionStore::apply_source_observations` and `SessionStore::apply_source_evidence`, with `SourceObservationBatch`, `SourceEvidenceSubmission`, `ObservationKey`, `SessionObservation`, `ObservationCheckpoint`, `ObservationState`, `NormalizedSourceEvidence`, `SourceObservation`, `DiscoverySummary` and `HydrateSessionResult`. A stale revision fence fails as `Error::SourceRevisionConflict` (`SOURCE_REVISION_CONFLICT`), matching the code the native intake reports.
- `DiscoveryOptions::skip_protected_folder_identity` skips filesystem project identity for Desktop, Documents, and Downloads. It defaults off. `SourceObservationBatch::skip_protected_folder_identity` carries the same policy into host-composed intake.
- Native contract 28 carries `skipProtectedFolderIdentity` on discovery and source-observation intake. An SDK paired with another contract fails at load.

### Fixed

- Grok Build per-inference usage in `logs/unified.jsonl` is read from `sid` and the `ctx` counters `prompt_tokens`, `cached_prompt_tokens`, `completion_tokens` and `reasoning_tokens`. A cursor saved before that shape is read once from the start; a row already stored stays one row.

## [0.42.1] - 2026-10-13

### Fixed

- A sweep hashes only the catalog rows the change feed stamped since the previous head.
- A full discovery pass reads each adapter's observed stamps once. A path-scoped pass, and a pass that stops before the last candidate, still ask per file. A row callback that writes on this connection drops that read.
- Codex 0.133–0.148 forks and subagents no longer index the parent history they copy without the parent's `session_meta`: the copied prompts, events and `token_count` snapshots are one `fork_replay_boundary` marker (`subkind` `copied_history`) and the child's usage starts from the inherited total; the first `sync` (or `hydrate`) re-reads existing forks once.
- A full `sync` that re-reads a local session from byte zero and retires rows a previous parser wrote no longer reports that session as missing evidence and re-sweeps on every later `sync`.

## [0.42.0] - 2026-10-12

### Added

- A watch can discover the sources whose files changed without syncing them.

### Fixed

- A sweep marks a session's presence once per write unit and reads its project key again after each chunk commit.
- A Hermes read treats a sidecar that disappears mid-check as absent.
- A cold sweep reads a transcript once and checks its commit digest from those bytes.
- A later page of user turns does not regroup the turns already returned.
- An export page uses a published delivery `maxRecords` when a receipt or `GET /v1/delivery/limits` body is given, and stays at 100 records and 1 MiB when it is not.
- A full sweep reads unchanged-file evidence once and answers each later probe from that read. A path-scoped tick still asks per file.

### Rust API

- Added `WatchTick`, `WatchOptions::kind`, `TickReport::kind`, and `SessionStore::watch_discover`.

## [0.41.0] - 2026-10-12

### Added

- Hermes schema-31 session history is discoverable and searchable across default and named profiles, including archived turns, tool calls and session markers.
- Pi v3 session history is discoverable and searchable, including branched conversations, tool calls, per-message usage and session markers.

### Changed

- A sweep writes a transcript's new session events into the search index once per write unit.
- Built-in history providers register their acquisition, source vocabulary, accounting and fixture coverage from provider-owned modules and descriptors, allowing new adapters to share the existing discovery, hydration and sync contracts.

### Fixed

- Native Windows and suffixed Hermes roots retain portable session identities, while explicit custom roots remain separately namespaced.
- Hermes retires confirmed deleted databases, retains native tool block IDs, bounds activity by session start, and clears stale directory project identities.
- Hermes discovery ranks current activity across profiles, excludes synthetic prompt previews, and reconciles deleted sessions and changed prompt projects while preserving remote evidence.
- Pi full sweeps retire confirmed deleted local transcripts, refresh retained prompt projects and previews, and shallow discovery records observed activity.
- Grok sessions marked as subagents no longer appear as root conversations when their parent is not recorded.
- A Codex re-read reports an event again only when its usage changed.
- Pi history isolates invalid files, skips unchanged transcripts, and preserves prompt projects, tool identities and readable previews through rewrites.
- Unchanged provider syncs restore lost evidence, missing adapter files and sidecar containment failures retain their typed error codes, and SDK hydration accepts native session markers.
- A Grok or Muse re-read reports a row again only when that row changed.
- A forced sweep keeps a session's catalog on the transcript it already recorded while that file exists.

### Rust API

- Added `Source::Hermes` for filtering and reading persisted Hermes session history.
- Added `ShallowSession::session_kind` and `CatalogSession::session_kind`, with catalog contract version 6, for provider-native session kinds.
- Native catalog rows expose `sessionKind` under native contract version 27.
- Added `Source::Pi` for filtering and reading persisted Pi session history.

## [0.40.1] - 2026-10-11

### Changed

- A filesystem watch tick reads only the transcripts under the paths that changed. A full sweep still runs at startup and on the backstop interval.

## [0.40.0] - 2026-10-11

### Breaking Changes

- The session catalog contract is now 5: every catalog row (`sessions list` / `discover` JSON, `CatalogSession`) carries `title`.

### Added

- Catalog rows carry `title`, the name the harness shows for the session: Claude's latest `custom-title` (else `ai-title`, else `agent-name`), Codex's `thread_name` from `session_index.jsonl`, OpenCode's session title (not its `New session - …` placeholder), and Devin's and Grok's session titles; a rename updates it.

### Changed

- The first sync after upgrading re-reads each Claude transcript's head and tail once, and each OpenCode session once, to fill in titles.

### Fixed

- Retiring a fed kind no longer makes every change-feed consumer replay the store: since nothing is renumbered, a watermark or named cursor over a kind set that leaves out a current kind keeps resuming across the new epoch, and surviving kinds whose export changed in the same upgrade are restamped for it; only consumers of every kind, whether they pass `kinds: None` or list them all, resync. A store that retires a kind under this release keeps those positions; one that 0.39.0 already reset has no record to resume from.
- `sync` re-reads an OpenCode session after one of its parts is edited, when the store reads parts by message id and the part's `session_id` is NULL.

### Rust API

- Added `SessionStore::resumes_from(Watermark, &ChangeQuery) -> Result<bool, Error>`, whether `changes_since` would resume that query from that watermark rather than fail with `WatermarkAheadOfStore`.
- `ShallowSession::title` and `CatalogSession::title` are new public fields; code that builds a `ShallowSession` with a struct literal must add `title` or use `..Default::default()`.

## [0.39.0] - 2026-10-10

### Breaking Changes

- Trajectories and Relaycast history are no longer sources: `relay` and `trajectory` are rejected by `--source`, source filters and `--source-connector relaycast`, and removed from the TypeScript `SOURCES`, `CHANGE_KINDS` and export kinds.
- The first writable open deletes stored trajectory and Relaycast data (never the upload `delivery_*` tables), emits delete tombstones and starts a new change-feed epoch, so consumers replay from the start; a read-only open treats an unmigrated database as stale.
- The `ai-hist learn` command (its only subcommand, `distill`, wrote into the trajectory store) is removed.

### Added

- `SyncOptions::sources` sweeps only the named sources; `TickReport::sources` reports what a watch tick swept.

### Changed

- `SessionStore::watch` file-event ticks sweep only the providers whose roots fired; startup, backstop and manual ticks stay full sweeps.
- Re-reading a Claude transcript is faster: one indexed lookup per record replaces eight delete and update statements.
- A sync that sweeps ends with `PRAGMA optimize`; the first sweep after upgrading analyzes once (seconds on a multi-gigabyte store).

### Removed

- `.trajectories` discovery, `TRAJECTORY_ROOT` and the built-in `relay` catalog adapter; `ai-hist import` skips entries under either source.

### Fixed

- A Codex `subagent` thread that names no parent (a standalone guardian or auto-review thread) is a catalogued, readable session; the first sync after upgrading catalogs threads an earlier build hid.
- `sync` re-reads only the OpenCode sessions that changed and skips unchanged OpenCode stores; the first sync after upgrading reads each store once more.
- An unforced `sync` skips again when nothing changed on hosts with an OpenCode or Devin SQLite store; the fingerprint no longer counts the `-shm` file.
- A sweep refreshes project identity only for sessions written since the last refresh, instead of re-walking every delegated child in each new process.
- Reading a session's parents and continuity data, and deleting a session, touch only that session's rows.

### Rust API

- Removed `Source::Relay`, `Source::Trajectory`, `ChangeKind::Trajectory` and `ProviderRoots::trajectory_roots`; a serialized `trajectory_roots` is ignored on deserialize.
- Added `SyncOptions::sources` (with a `sources()` setter) and `TickReport::sources`, both `Option<Vec<Source>>`.

## [0.38.0] - 2026-10-10

### Breaking Changes

- Change-feed rows (`StoredRow`) and `ai-hist export` payloads no longer carry `session_events.raw_facts_version`.

### Fixed

- Appending an exported column or bumping the raw-facts parser no longer re-delivers every session event: only rows whose values changed are restamped. Dropping, renaming or retyping a column still restamps its whole kind.
- Claude subagent requests and usage reach `SessionEvidence::requests` on the first sync or hydration that reads the sidecar, not minutes later; the first sync after upgrading backfills them.
- A Claude response whose only record is a signed, empty `thinking` block is a request with usage again; the first sync after upgrading re-reads the affected transcripts.

### Rust API

- `StoreOptions`, `DiscoveryOptions`, `SyncOptions`, `HydrateOptions` and `ForgetOptions` have chainable per-field setters, e.g. `StoreOptions::default().db_path(path).read_only(true)`.

## [0.37.0] - 2026-10-09

### Breaking Changes

- `SessionEvent` has a new public field, `record_token_json`; code building a `SessionEvent` with a struct literal must set it.
- `SESSION_EVIDENCE_CONTRACT_VERSION` is 4 in Rust and TypeScript: `control_kind` may be `synthetic` and session events carry `record_token_json`, so an SDK built against contract 3 rejects a contract 4 native addon.

### Added

- `SessionStore::session` reads a delegated child the catalog leaves out (a Claude subagent, a Codex child thread) by its own id, with `discovery_state` `Delegated`, so each `delegated_descendants` entry's messages, usage and tool calls are readable.
- OpenCode `reasoning` parts with text are thinking blocks; an encrypted-only one is an `encrypted_reasoning` marker.
- OpenCode synthetic user text (harness-written context such as an `@file` read) is a user text block with `control_kind = "synthetic"`, never a prompt.
- Codex sessions keep every `token_count` snapshot outside a fork's replayed parent history as a `usage_snapshot` marker, typed as `Marker::usage_snapshot`, with its `turn_id`, in read order and with counters never truncated; the TypeScript `SessionMarker.payload` is the expanded `info` object.
- Codex `turn_context` records outside a fork's replayed history that change the session's configuration are `turn_context` markers, so a turn's model, effort, cwd and approval/sandbox policy are the latest marker at or before its start, even for a turn with no assistant message.
- A fork's `fork_replay_boundary` marker carries the inherited snapshot as `inherited_snapshot`, and Codex `task_started` markers carry `root_turn_id` when Codex writes it.
- Session events carry a Claude record's own usage as `record_token_json` (`recordTokenJson` natively, `recordTokenUsage` in the TypeScript SDK).

### Changed

- `Message::raw_usage` is the usage of the message's own Claude record, so each streamed copy keeps its own snapshot; `Message::usage` and `SessionEvidence::requests` still read the request's settled usage.
- `SessionStore::session` with `include_text: false`, and the user-turn pages, no longer load stored text bodies, so a text-free read of a session with large tool results is cheap.
- `sync` re-indexes a full-text entry only when its text, role or project changes, so re-reading OpenCode or a transcript stops fragmenting the search index. Existing fragmentation stays until FTS5 merges it or `ai-hist compact` runs.
- Cold sync and hydration of marker-heavy transcripts are faster: each marker reuses its prepared insert statement.
- Re-reading a Claude subagent transcript is linear in its own records instead of scanning the parent's events, tool calls, edits and markers.

### Fixed

- A Claude transcript made only of `isSidechain` rows (inline Task traffic from older Claude Code) is catalogued as its own session, with its usage in `SessionEvidence::requests`; only an `agent-*.jsonl` file is read as a subagent sidecar.
- Claude sidechain user rows (a subagent's delegated prompts and tool results) are `is_sidechain` evidence and never prompts, user turns or `history`; a subagent's usage is charged to no prompt.
- A Claude signed `thinking` block with empty text stores no event row; its `thinking_signature` marker carries `request_id` and `provider_message_id`, so the record that opens a streamed response lands in its request.
- Claude `continuation` and `fork` edges carry the timestamp of the record that named them in `spawned_at_ms`, not the transcript's first record.
- A Claude subagent spawned from inside another subagent is delegated by that subagent, not the root session; `child_model` falls back to the model the subagent's own records used, and a spawn tool result carries the child's `agent_id`.
- Every OpenCode assistant message is a `Message` and a request in `SessionStore::session`, with `tokens` verbatim as `raw_usage`, including step-only and reasoning-only messages, in both the `opencode.db` and legacy `storage/` layouts.
- An OpenCode message's stop reason is its final `step-finish` reason, else the message's own `finish`; an empty or missing final reason no longer reports an earlier step's.
- Hydrating a session with related sessions after a parser upgrade re-reads its Codex child rollouts and Claude subagent sidecars from the start instead of resuming from older cursors.
- Existing stores gain all of the above on the first `sync` after upgrading, through one-time passes that re-read the Codex rollouts once and only the Claude transcripts each change affects; an embedder that only hydrates re-parses each session once.

### Rust API

- Added `Marker::usage_snapshot: Option<Box<UsageSnapshot>>` and the `#[non_exhaustive]` `UsageSnapshot` and `TokenUsage` types, each with `to_value()` and serde in the provider object's shape.
- Added `DiscoveryState::Delegated`, `ControlKind::Synthetic` and `SessionEvent::record_token_json: Option<String>`.
- `SESSION_EVIDENCE_CONTRACT_VERSION` is 4.

## [0.36.0] - 2026-10-07

### Breaking Changes

- A serialized `CatalogQuery` now carries `exclude_delegated`; a value saved without it no longer deserializes.

### Added

- `SessionStore::delegated_descendants` lists the subagents and child threads a set of sessions delegated work to, through every generation, whether or not the catalog holds them.
- `CatalogQuery::exclude_delegated` and `IdentityQuery::exclude_delegated()` leave subagents and child threads out of listings; `SessionStore::delegated_by` names a delegated session's parents.

### Rust API

- Added `SessionStore::delegated_descendants(&[SessionIdentity]) -> Result<Vec<SessionIdentity>, Error>`.
- Added `SessionStore::delegated_by(&SessionIdentity) -> Result<Vec<SessionIdentity>, Error>`, `CatalogQuery::exclude_delegated` and `IdentityQuery::exclude_delegated` (field and builder).

## [0.35.0] - 2026-10-07

### Breaking Changes

- A serialized `WatchedPath` now carries its entry filter as `entries`, and a value saved without it no longer deserializes; regenerate saved watch roots from `SourceCapabilities::watch_roots`.

### Added

- `WatchedPath::admits(name)` exposes the entry filter the store's own watcher applies to each watch path, so an embedder's watcher stays in step with it.
- `SessionStore::forget_evidence` drops the evidence of sessions an embedder no longer keeps while they stay catalogued and re-hydratable; `SessionStore::compact` then shrinks the database (a 4.1 GB store keeping 10 of 46,502 sessions drops to about 0.7 GB).
- `forget_evidence` keeps sessions that hydration could not restore (deleted or forked transcripts, sessions gone from their store, remote or plugin evidence) unless the caller opts in.

### Changed

- `discover` and sync sweeps re-run project-key inheritance only for sessions written since the last refresh, so a scoped discover on a 48k-session store takes ~30 ms instead of ~2.9 s after the first pass in a process.

### Fixed

- Hydrating an archived Codex session also reads the child threads it delegated to.
- Hydrating a Claude transcript from its start keeps the sessionless records before its first session-naming line (`file-history-snapshot`, summaries) as markers, as a sweep does.

### Rust API

- Added `WatchedPath::admits(&OsStr) -> bool`.
- Added `SessionStore::forget_evidence(ForgetScope, ForgetOptions) -> ForgetReport`; `ForgetScope::Sessions` names the sessions to forget and `ForgetScope::AllExcept` those to keep, and `ForgetOptions::include_unrecoverable` and `ForgetReport::skipped_unrecoverable` govern sessions hydration cannot restore.
- Added `SessionStore::compact(CompactOptions) -> CompactReport`, which runs under the `SyncRunLock`; `Error::InsufficientSpace` (`INSUFFICIENT_SPACE`) is its refusal when the volume cannot hold the rewrite.

## [0.34.3] - 2026-10-06

### Changed

- On Windows, the sync free-space check reads quota-aware free space with `GetDiskFreeSpaceExW` instead of spawning `df`, which Windows lacks.

### Fixed

- The sync free-space check measures a symlinked database (even one whose target does not exist yet) on its target's filesystem, and a bare database filename in the current directory.
- Sync checks free space on the sync-state directory as well as the database volume, so checkpoint writes on another volume are covered.

## [0.34.2] - 2026-10-05

### Fixed

- The first open after upgrading a large store no longer hangs on "Upgrading the ai-hist database"; the export-schema restamp is linear in table size (770k `session_events` rows in ~14 s instead of ~27 h).

## [0.34.1] - 2026-10-03

### Fixed

- Codex Desktop assistant replies stored only as response items now appear in session history; mirrored CLI and desktop copies are stored once, and existing captures are re-read once on upgrade to recover missing replies.

## [0.34.0] - 2026-10-03

### Added

- Devin CLI is a first-class source, `devin`, read from `$XDG_DATA_HOME/devin/cli` (default `~/.local/share/devin/cli`) by discovery, `sync`, hydration and live capture; hidden sessions are skipped.
- `ai-hist watch` sweeps a change after a 10 ms settle when the loop is quiet, cutting write-to-report latency (p50 259 -> 65 ms on a 300-session store); `--no-leading-edge` restores the trailing-only debounce.
- The SDK adds the typed `DeliveryConflictResponse` contract with canonical digest, strict HTTP 409 parsing and deterministic recovery-plan helpers.

### Changed

- `search` (CLI, SDK, MCP) returns a common term's newest matches without reading every match (~240 ms -> ~3 ms on a 500k-event store); results are unchanged.
- `resume` and `pack` use the same prompt search, and the SDK's `search`, `searchPage`, `recent`, `recentPage` and `getSession` read each session's locations once per result set.
- Sync reads only the appended turns of a growing Codex rollout instead of re-parsing the whole file.
- Forced sweep ticks are substantially cheaper on large stores: incremental `.sync-state.json` checkpoints (Unix), scoped destination checks and project-identity refresh, a single Grok session-tree walk, and `statfs`/`statvfs` instead of spawning `df`.
- A `SessionStore` handle reuses up to four idle read connections while the path names the same file; small reads such as `head_revision` and `changes_since` take microseconds instead of milliseconds.

### Fixed

- `ai-hist export --out` refuses the history database's `-wal`, `-shm` and `-journal` sidecars as well as the database itself (also for `file:` URI `--db`), which previously could corrupt a live store.
- `ai-hist resume <query>` resumes the newest match that names a session instead of reporting "No session found" when the newest match has no session id.
- Live capture sweeps writes made while another process holds the sync lock within about a second of its release, instead of up to 30-60 s later.
- Live capture runs one forced sweep per write instead of a redundant second sweep for writes reported in several callbacks.
- Live capture no longer forces sweeps for unrelated files beside the OpenCode database; only the configured and channel databases and their SQLite sidecars count.
- Durable receivers stuck on `409 delivery_conflict` after the `location` migration recover; change-feed schema reconciliation restamps only the affected evidence kinds, and the one-time upgrade replays existing kinds once. A stale explicit watermark is refused.
- An abandoned export snapshot is released when its TTL elapses, so long-lived SDK hosts no longer hold WAL checkpoints back.
- Export pages stop reading when full instead of decoding rows past the page boundary (3,000 one-record pages: 10.8 s -> 0.08 s).
- `SessionStore::session` reads requests and the usage summary in one pass (50k-event session ~1.9 s -> ~0.23 s), and `session_requests_page` is faster to walk.

### Rust API

- Added `WatchOptions::leading_edge` (default `true`), `WatchLoop::leading_edge`/`with_leading_edge` and `watch::LEADING_EDGE_SETTLE_MS`; older serialized `WatchOptions` load with it on.
- Added `WatchOptions::stop: Option<StopToken>`; `WatchStop::stop` or dropping the handle cancels the sweep in flight, and the tick reports the new `TickReport::cancelled`.
- Added `TickReport::elapsed_ms` and `TickReport::first_event_age_ms`.
- `WatchHandle::next` / `next_timeout` block on the report channel instead of polling every 50 ms.
- Added `Source::Devin` and `ProviderRoots::devin` (`from_env` honours `XDG_DATA_HOME`).
- Removed the `unstable-internal` `storage` module and its raw-SQL readers.

## [0.33.0] - 2026-10-02

### Changed

- `sync` and `watch` write each Claude transcript and Codex rollout in one transaction, so a failed transcript leaves no partial rows and a cold sync is much faster (37.3 s to 13.4 s on a 100 MB store).
- The change feed stamps a new `revision` only when an update changes a row, so re-reads and hydration no longer re-report identical rows to `changes_since`; `session_relationships.updated_ms` and `session_observations.updated_ms` now mean the time the row last changed.

### Fixed

- A sweep no longer stalls other writers for up to ~30 s while a read is active: it checkpoints the WAL `PASSIVE` and escalates to `TRUNCATE` only past 4 MiB with a short busy budget (`compact` still truncates).
- Reading a session's user turns no longer scans the session once per turn (`session_user_turns_page` and `SessionStore::session` on a 50,000-event session: ~100 s to ~35 ms).
- Continuity reconciliation no longer scans every event of a source per pending transcript on each sync; the next writable open builds the partial index `idx_session_events_claude_uid_unmatched`.
- `session_events` and `SessionStore::session` read events in index order instead of sorting them in a temporary b-tree.
- A `watch` tick or `SessionStore::sync` that wrote nothing skips digesting every catalog row to compute `changed`.

## [0.32.3] - 2026-09-30

### Breaking Changes

- SDK `search()` and MCP `search_history` now run the same search as `ai-hist search`: they match session events (assistant text, tool calls and results) as well as prompts, and return `SearchMatch` rows, a `HistoryEntry` plus `matchSource` (`history` | `session_event`), `role` and `kind`.
- `search` takes `role` (`all` by default, `user`, `assistant`, or `prompt` for the old prompts-only result) on the SDK, MCP and both CLIs' `--role`; `resume` and `pack` search with `prompt`.
- A prompt that a hydrated session also recorded as the same user turn matches once, as its `history` row, and a non-raw query no longer matches an event's indexed `role`, so searching for `assistant` or `user` does not return every event of that role.
- `search` and `recent` take inclusive `sinceMs`/`untilMs` and an `after` cursor `{ timestampMs, id, matchSource? }` on every surface (SDK, MCP `since_ms`/`until_ms`/`after`, TS CLI `--since-ms`/`--until-ms`/`--after`, native CLI `--after-ms`/`--after-id`/`--after-match-source`).
- Newest-first reads order by `(timestamp, id)`, so rows sharing a timestamp page without skips or repeats; `sinceMs > untilMs` or an unknown cursor `matchSource` is `INVALID_ARGUMENT`.
- Native contract 22 -> 26 (search matches and `role`, keyset pagination, change-feed ops `changes`/`commit_changes`, `onStoreMigration`/`migrateStore`); an SDK paired with an addon of another contract fails at load with `NATIVE_CONTRACT_MISMATCH`.

### Added

- SDK `searchPage()` and `recentPage()` return one page plus a `nextCursor` (`null` when nothing further exists).
- Muse Code (`muse`) is a first-class source: sessions under `$XDG_DATA_HOME/muse/sessions` are discovered, synced, hydrated and live-captured with prompts, prose, thinking, tool calls, file edits, token usage, models and lifecycle markers; subagents link to their parent as `delegated` children, and `ai-hist resume` prints `muse resume <id>`.
- Grok per-inference usage is read from `<GROK_HOME>/logs/unified.jsonl`, falling back to a turn's own usage where the log does not cover it, with `GROK_UNIFIED_LOG_UNREADABLE`, `GROK_USAGE_MIXED_SOURCES` and `GROK_USAGE_PARTIAL` caveats.
- Grok sessions recover their model from `_meta.modelId`, `modelUsage`, `summary.json` `current_model_id`/`model_id`, or the head of `events.jsonl` when `summary.json` is missing.
- The SDK reads the revision-stamped change feed with `getChangesPage()`, `changesSince()` and `commitChanges(consumer, position)`, filtered by `kinds` and session, and exports `CHANGE_KINDS` and the `ChangeKind`, `Watermark`, `FeedChange`, `ChangesPage` and `CommittedCursor` types.
- Evidence rows (`session_events`, `tool_calls`, `file_edits`, `session_markers`) record `location` (`local` / `remote` / `both`), and a local re-read no longer deletes remote-supplied evidence for the same session.
- A `HistorySource` plugin can declare `location: 'local'` with absolute `roots` to run beside the built-in parsers for `local` and `all` scope.
- MCP `list_relay_agents`, `relay_status`, `join_relay` and `leave_relay` list live Agent Relay participants and let the calling session join or leave over the local desktop socket, without any Relaycast token in ai-hist.
- The CLI reports a schema migration on stderr while it runs, `onStoreMigration()` delivers the same events to SDK callers, and `migrateStore()` runs the migration explicitly.

### Deprecated

- `beforeMs` / `before_ms` / `--before-ms` keep their exclusive semantics but are deprecated in favor of `untilMs` and `after`, since they skip rows tied on the boundary timestamp.

### Fixed

- Forked Codex rollouts no longer re-index the parent's replayed prompts, events and token totals under the child; the first `sync` repairs existing forks once.
- Grok messages that reuse an ACP `eventId` no longer overwrite each other; every Grok session is re-read once by `sync` and hydration.
- Syncs over unchanged files skip re-reading and re-querying them, cutting a post-append sync on a 100 MB store from 1.77 s to 0.39 s; the first writable open after upgrading builds the new `idx_session_events_project` index.
- `trajectory_fts` and the legacy `trajectories_ai/au/ad` triggers are dropped on writable open, fixing a change-feed migration that failed with `SQLITE_CORRUPT_VTAB` on older databases whose index had drifted.

### Rust API

- Added `Source::Muse` and `ProviderRoots::muse` (`from_env` honours `XDG_DATA_HOME`).

## [0.31.0] - 2026-09-29

### Added

- OpenCode discovery, `sync`, `sync-opencode`, hydration and live capture read every release-channel database (`opencode.db`, `opencode-stable.db`, `opencode-nightly.db`, ...), not only `opencode.db`; `OPENCODE_DB` and `sync-opencode --opencode-db` still name exactly one store.
- Grok per-turn usage (`turn_completed.usage`) is stored and normalized as `per-request` usage, and `session_requests` reports one request per Grok turn; indexed Grok sessions re-read once.
- Cursor, Grok and OpenCode `tool_result` events carry the same fidelity fields as Claude and Codex (`payload_bytes`, `payload_hash`, `result_status`, `error_signal`, ...), and `error_signal` gains `tool_status`; indexed Cursor and Grok sessions re-parse once.
- New `ai-hist compact [--json]` reclaims unused space in the history database without deleting rows, refusing while a sync runs or when the volume lacks room for the rewrite.
- `ai-hist doctor` reports `reclaimable` bytes (`reclaimable_bytes` under `--json`) and suggests `compact` when enough of the file is free pages.

### Fixed

- Codex forks (`forked_from_id`) and spawned subagents (`parent_thread_id`) are recorded as `fork` edges, and `guardian_review` subagent rollouts are hidden from the root catalog; indexed rollouts re-read once on the next `sync`.
- `ai-hist export` refuses to write over the database it is reading (including via `--db`, symlinks, hard links and `-wal`/`-shm`/`-journal` sidecars) and exits non-zero before touching anything.
- `ai-hist export` writes to a temporary file and renames it into place, so a failed export leaves an existing destination untouched.
- Claude discovery and `sync` no longer index the subagent workflow `journal.jsonl` as a transcript, and evidence earlier builds derived from it is retracted on the next sync.
- Claude requests written as streamed snapshots report their final usage instead of being refused as `ambiguous-usage-copies`; existing databases are settled on the next writable open.
- Claude `<synthetic>` assistant records (local API-error and login notices) are stored as `local_notice` markers and no longer count as requests, models or `last_assistant_text`; existing rows are repaired on the next writable open.
- A sweep no longer re-runs the Codex project/branch backfill over every indexed Codex session, so unrelated source changes no longer re-stamp every Codex row in the change feed.
- Claude `sync` no longer scans every Claude event per transcript without its own session row, making incremental and cold syncs substantially faster.

### Rust API

- `ProviderRoots` gains `opencode_db_pinned`, set by `from_env` when `OPENCODE_DB` is set, to read `opencode_db` alone instead of every channel database beside it.

## [0.30.0] - 2026-09-28

### Breaking Changes

- Native contract 21 -> 22: an SDK/addon mismatch fails at load with `NATIVE_CONTRACT_MISMATCH`, and `historyExport` accepts only `create_export`, `export_page`, `close_export` and `expire_exports` (the `EXPORT_RETENTION_LIMIT` and `DELIVERY_RETENTION_LIMIT` error codes are gone).
- Uploads are no longer part of `ai-hist` (team uploads come from the Agent Relay desktop app); `@relayhistory/capture`, its platform helper packages, the `relayhistory-plugin` crate and the `agent-relay-probe` assets are no longer published.
- The SDK drops `deliveryRequest`, `createHistoryDelivery`, `runHistoryDelivery` and the other `*HistoryDelivery*` functions and types, along with the `HISTORY_DELIVERY_MOVED` error; the native addon drops `historyDelivery` and `historyDeliveryDrain`.
- The CLI drops `ai-hist delivery ...`, `ai-hist plugin COMMAND` and the `--job`, `--poll-ms`, `--timeout-ms`, `--base-url`, `--label`, `--max-content` and `--token` flags.
- The MCP server drops `delivery_status`, `delivery_pause`, `delivery_resume` and `delivery_retry`, and `AI_HIST_PLUGIN_CONFIG` loads source connectors only.
- `HistoryPlugin` loses `commands` and `tools` and `HistoryPluginRegistry` loses `command()` and `registeredTools()`, so plugins contribute only `sources` and `destinations`; the history config file loses `job`.
- The store keeps no upload capture journal or retention budget, so evidence writes are never refused for retention; the first writable open drops the old capture triggers and indexes, and uploaders read the change feed instead.
- An export snapshot is one read transaction that sees the store as it stood when opened, `beginHistoryExport` cursors resume only within the process that opened them, and records are `schema_version` 2 with `record_id` and `revision` matching the change feed.

### Added

- `createHandoff()` / `resumeHandoff()` and MCP `create_handoff` / `resume_handoff` hand a session to another agent in the same workspace via a pointer plus a self-describing intent (at most 4,000 characters), with no receiver skill required.

### Rust API

- The `export` feature is local export only: `ExportSnapshot` replaces `create_export`, `export_page`, `close_export` and `expire_exports`, `EXPORT_SCHEMA_VERSION` is 2, the `export::capture` module, retention and compaction APIs and the `delivery` feature alias are removed, and the default-feature surface is unchanged.

## [0.29.0] - 2026-09-25

### Fixed

- Selecting sessions to share in the `agent-relay-probe` accepts a session whose only evidence is tool calls or connector observations, instead of answering "Unknown session".

### Rust API

- `SessionStore::has_session(&SessionIdentity)` reports whether the store holds anything under one identity, by the same tables and rules as `session_identities`.
- `session_identities` skips an empty source as well as an empty session id, so every listed session can be selected and drained.

## [0.28.0] - 2026-09-25

### Rust API

- `ChangeQuery::session(source, session_id)` restricts a change-feed drain to one session, tombstones included, through per-table indexes; combining it with a named consumer is `Error::InvalidArgument`.
- `SessionStore::session_identities(IdentityQuery { after, limit })` pages every `(source_name, session_id)` the store holds evidence under, catalogued or not, including sources this build does not know.
- `storage::session_identities_after` covers every evidence table rather than only the catalog, prompts and events, and reads each page on one snapshot.
- The first writable open adds `idx_sessions_identity`; until then a read-only store answers `session_identities` with `StaleSchema`.

## [0.27.1] - 2026-09-25

### Rust API

- The change feed covers every evidence table: `ChangeKind` gains `History`, `Presence`, `CommitLink`, `Trajectory`, `SourceObservation` and `ObservationEvidence` (`ChangeKind::ALL` lists twelve), and existing databases stamp the new rows once on open.
- A named cursor stored as `*` now spans all twelve kinds; a consumer that passed the original six kinds as an explicit list now fails with `ConsumerKindsMismatch` and must drain under a new consumer name or resync from `Watermark::START`.
- `Change` gains `columns: Option<StoredRow>` (every stored column but `revision`, as SQLite holds it) and `key`, the record's identity, on upserts and tombstones alike; `EvidenceRow::History(HistoryEntry)` types prompt rows and `EvidenceRow::Untyped` marks kinds without a typed row.
- `Change::source` is now `Option<Source>` with `Change::source_name` holding the stored name, so a row from a source this build does not know no longer fails the drain.

## [0.27.0] - 2026-09-24

### Breaking Changes

- Native contract 19 -> 21: the `ai-hist-native` addon adds `historyExport(requestJson, dbPath)` and the `sessionStoreCall(op, argsJson)` dispatcher, and pairing the new SDK with an older platform package fails at load with `NATIVE_CONTRACT_MISMATCH`.
- Upload management moved to `agent-relay-probe` / `@relayhistory/capture`: `deliveryRequest`, `createHistoryDelivery`, `drainHistoryDelivery`, `runHistoryDelivery` and the other `*HistoryDelivery*` SDK functions, `ai-hist delivery ...` and the MCP `delivery_*` tools now fail with `HISTORY_DELIVERY_MOVED`.

### Added

- `getSessionMarkersPage(source, sessionId, {limit, after})`, `sessionMarkers()`, `getSessionMarkers()`, MCP `get_session_markers` and `ai-hist sessions markers SOURCE SESSION_ID` on both CLIs read a session's markers (kind, subkind, text and parsed payload), undated markers last.
- `getSourceCapabilities(source)` and MCP `get_source_capabilities` report which evidence kinds a source's hydration covers, whether it can ever report `full`, and what it establishes about delegation, before any sync.
- `ai-hist sessions usage SOURCE SESSION_ID [--json]` on both CLIs prints the provider-reported usage rollup; usage is never estimated and cost appears only when the source data carried one.
- Session events carry `control_kind` (TypeScript `controlKind`), typing harness-written user-role rows that are not prompts: slash-command records, task notifications, hook output, bash passthrough, system reminders, Codex context wrappers, `meta` and resume markers.
- A Claude slash command's caveat, invocation and output records are grouped into one `session_markers` row of `kind = "slash_command"` carrying the command name, args, mode and output size.
- `agent-relay-probe sessions preview --json [--limit N] [--refresh]` lists shallow session titles from a private local catalog, without granting upload permission.
- `agent-relay-probe status --json` reports `retention.used_bytes` and `limit_bytes`, and `agent-relay-probe compact <target> --json` reclaims consumed journal space on demand.

### Changed

- SDK `getSessionRequestsPage`, `getSessionUsage` and `getSessionUserTurnsPage` read through `sessionStoreCall`: a missing database answers an empty page without being created, and failures carry the store's typed codes (`QUERY_FAILED` as `DATABASE_QUERY_FAILED`); the old typed native exports remain until a later major.
- `history`, `sessions.first_prompt`, user turns and prompt usage attribution exclude control rows: a task notification or bare `/resume <id>` is no longer a history row or session title, `<system-reminder>` blocks become their own rows, and a slash command's answer is charged to the human prompt before it.
- The relayhistory plugin no longer publishes control rows as conversation turns, and rewrites sessions an earlier release published with them in place.
- `SESSION_EVIDENCE_CONTRACT_VERSION` 2 -> 3 on the Rust and TypeScript sides; `HYDRATION_PARSER_VERSION` 10 -> 11 and `SHALLOW_SCANNER_VERSION` 5 -> 6 re-read existing sessions once on the next hydration or `sync`, retiring rows the previous parser stored differently.
- Selecting a session for upload costs time proportional to that session's records, not to the catalog, and capture is no longer starved by unrelated sessions.
- Cold ingestion is faster (about 3x on a synthetic benchmark) because hot SQLite statements are cached.
- `agent-relay-probe` capture progress and source counts stay on the machine; capture-only runs send no Cloud heartbeat, and an idle probe reports presence about every five minutes.
- The probe drain is bounded by a 15 s time budget instead of batch counts, and honors the caller's `requestTimeoutMs` across uploads, auth refresh and retries.
- The probe journals only sessions that are selected and shareable, so excluded sessions use no retention space.

### Fixed

- A `/resume` preceded by a system reminder is now detected for session continuity.
- The probe accepts additional fields in receiver receipts (such as `receiptId`) instead of blocking every job as `invalid_payload`, and retries a blocked job once on the first run of each new build.
- A probe whose journal is full recovers at the retention cap, and local storage failures (read-only, permission, disk full) are reported as such instead of "offline".
- `ai-hist login` sessions adopt the org and workspace reported on token refresh, so remote reads no longer treat the cloud connector as unconfigured.
- The probe stops promptly during a long capture or delivery instead of waiting for the cycle to finish.
- The probe emits an `authenticated` event after Cloud sign-in, before History credentials are provisioned.

### Rust API

- `SessionStore` is now the whole default surface of the `ai-hist` crate, with no raw connection or contract constant, documented in `docs/sourcing-sdk.md` with a standalone `examples/rust-consumer` against the published crate.
- `StoreOptions` gains `roots: Option<ProviderRoots>`, resolved once at `open` and used by `sync`, `hydrate`, `watch` and `Source::capabilities().watch_roots(&roots)`.
- `SessionStore::discover(DiscoveryOptions)` sweeps every local provider's sessions from metadata as `Shallow` rows without hydrating or taking the `SyncRunLock`.
- `sync` takes `SyncOptions { force, lock_timeout_ms }` plus a `progress` `ProgressObserver`, reports `swept` and the changed `SessionRef`s, and returns `Error::SyncLocked` after the timeout instead of silently skipping a held lock.
- `discover`, `sync` and `hydrate` take an optional `StopToken`; a stopped call returns `Error::Cancelled` (`CANCELLED`) at the next provider, file or record boundary.
- New `hydrate(&SessionRef, HydrateOptions)` (by id or transcript path), `watch(WatchOptions)` returning a `WatchHandle` iterator of `TickReport`s, and `sessions(CatalogQuery)` walking the catalog.
- `session(&SessionRef, SessionQuery)` returns one session's `SessionEvidence` (prompts, messages, tool calls and results, file edits, markers, relationships, requests, usage, user turns, coverage) on one SQLite snapshot, with JSON columns parsed and `SessionQuery { include_text, kinds }` limiting what is read.
- `Block::control: Option<ControlKind>` and `SessionEvent::control_kind` classify user-role rows that are not human prompts.
- `Source::capabilities()` declares a source's evidence kinds, relationship capabilities, usage accounting mode, message-id provenance, path hydration and watch roots; `Source::ALL` lists every source.
- `Error` is an enum whose `code()` mirrors the TypeScript native error codes plus `SyncLocked`, `SourceMismatch`, `StaleSchema`, `WatermarkAheadOfStore` and `ConsumerKindsMismatch`; `Error::is_stale_schema()` marks the one failure fixed by reopening writable.
- A read-only `open` also checks the marker, relationship and per-request usage schema, refusing up front with `Error::StaleSchema` instead of failing inside a read.
- Facade value types are `#[non_exhaustive]`, `Clone`, `Serialize`, `Deserialize` and `PartialEq`; `CatalogIter` and `WatchHandle` are not value types.
- Removed `SessionStore::session_user_turns_page`, `session_markers_page`, `session_requests_page` and `session_usage`; use the matching `SessionEvidence` fields.
- `EvidenceRecord::{exists, matches_canonical, remove, write}` are crate-private, leaving no `rusqlite` types in the default public API.
- `SessionStore::changes_since(from, ChangeQuery)` is a revision-stamped change feed over sessions, events, tool calls, file edits, markers and relationships, yielding typed `Upsert` rows and `Delete` tombstones in revision order.
- Named consumers resume with `Watermark::CONSUMER` and advance only via `Changes::commit()`; cursors never move backward and are bound to the kind set they were committed for (`ConsumerKindsMismatch` otherwise).
- A `Watermark` carries its database's `epoch`, so one from a replaced database or beyond the head fails with `ErrorKind::WatermarkAheadOfStore` via `Error::kind()`; `SessionStore::head_revision()` and `SyncReport::head_revision` report the head.
- Existing databases are stamped once on first writable open so a replay from `Watermark::START` reports everything; a re-parse re-stamps rows, so consumers must treat a re-seen `record_key` as a replace, and incomplete messages are withheld until they finish.
- `ShallowSession` and `SessionRelationship` are re-exported on the default feature set.

## [0.24.0] - 2026-09-21

### Added

- `ai-hist watch` wakes on filesystem events across every provider session root, the flat `~/.claude/history.jsonl` / `~/.codex/history.jsonl` logs and `.trajectories` directories, with a 200 ms debounce and a 30 s backstop poll; new `--no-fsevents` and `--debounce-ms` flags sit beside `--interval`.
- The watcher backend is behind the optional `fs-events` crate feature, which the CLI enables; a `--no-default-features` build polls.
- `ai-hist ingest --hook claude [--quiet] [--json]` reads a Claude Code lifecycle-hook payload from stdin and hydrates only the transcript it names, reporting `mismatched` and ingesting nothing when the payload's session id and file disagree; it always exits 0 (see `docs/agent-integration.md` for wiring).
- The hydration result gains `bytesRead`, the bytes read from provider files, summed across sources; it is about the size of the append when a live transcript grew.

### Changed

- Hydration and `sync` resume a growing transcript from its last committed byte offset instead of re-reading it whole; a truncated or rewritten transcript is re-read from the start with a `HYDRATION_SOURCE_ROTATED` diagnostic.
- A Claude assistant message still streaming (`stop_reason` present and null) is held back until it completes, reported as `HYDRATION_IN_PROGRESS_MESSAGES`.
- `HYDRATION_PARSER_VERSION` 9 -> 10 and the dropped `claude_sessions*` sync-state keys re-read each Claude transcript once on the first `sync` after upgrading.
- `ai-hist watch` reports at startup which roots are still pending, and picks up a provider root created after it started (or deleted and recreated) within the 30 s backstop, without a restart.
- `sync` skips unchanged sources using a stat-only fingerprint stored in `.sync-state.json`, so a tick over unchanged sources opens no files; filesystem-event ticks always sweep.
- The sync fingerprint is invalidated by parser upgrades and by lost evidence, so a session that loses rows (a partial backup restore, a truncated write) is re-ingested instead of being skipped indefinitely.

### Fixed

- `ai-hist watch` no longer drops a change that arrives during a manual `tick()`, while another process holds the sync lock, or when a sweep fails; the sweep is retried promptly instead of waiting for the backstop.
- `ai-hist watch` matches events for roots given as relative paths or reached through symlinks, and clamps every interval to seven days so an absurd `--debounce-ms` cannot stall capture.
- `watch --remote` no longer watches local roots, so local writes cannot trigger remote connector traffic.
- A file `sync` could not read leaves the fingerprint stale so the next tick retries it instead of caching the failure.

## [0.23.0] - 2026-09-21

### Rust API

- New `session_markers` table records previously dropped transcript records (compaction and summary boundaries, provider `system` rows, image/document/redacted-thinking blocks, Codex lifecycle events), with unknown provider types stored as `kind = "unknown"` and payloads size-bounded; read with `session_markers_page` or `SessionStore::session_markers_page`.
- `SessionEvent` gains `raw_kind`, the provider-native record or block type each event came from.
- Grok markers move onto the shared marker model (`detail_json` becomes `payload_json`), migrated forward by `session_markers_v2`.
- `HYDRATION_PARSER_VERSION` 8 -> 9 and new sync generations make an existing install re-read each Claude and Codex transcript once.

## [0.22.1] - 2026-09-21

### Breaking Changes

- Native contract 17 -> 19 for the usage surface and the `provider` event field; an older addon is rejected at load.

### Added

- Per-request usage records and a session rollup: `getSessionRequestsPage` / `getSessionUsage` and MCP `get_session_requests` / `get_session_usage` return one row per model request (Claude's per-content-block copies collapsed), and a session with no usage evidence reports `null` rather than zeros.
- `session_events` capture the provider's request identity as `request_id` and `provider_message_id`, carried through the evidence contract; sessions backfill on re-parse, and until then report an `unresolved-request-identity` diagnostic and no usage totals.
- OpenCode is an event-level source on both on-disk layouts (the SQLite `opencode.db`, else the legacy JSON tree under `OPENCODE_STORAGE_DIR`): messages, tool calls and results, file edits, tokens, model, `compaction_boundary` markers and parent-session links, with `session_events.provider` (TypeScript `SessionEvent.provider`) naming the provider.
- Cursor is an event-level source: messages, tool calls and file edits are indexed, and prompts take their real turn timestamps instead of the transcript's mtime; Cursor records no model or usage.

### Fixed

- The `agent-relay-probe` collector stops promptly during a long history capture or delivery, keeping committed checkpoints and resuming cleanly.

### Rust API

- `ai_hist::normalize_usage` turns stored `token_json` into a `NormalizedUsage` (input excludes cache reads, Anthropic 5m/1h cache-creation split preserved, provider totals never recomputed), rejecting invalid counters with a coded `UsageError` and recording coverage so a reported zero is distinguishable from an absent counter.
- `ai_hist::attribute_usage_to_prompts` now hosts prompt usage attribution formerly in the commercial plugin, with unchanged semantics.
- `session_requests_page` and `session_usage_summary` expose per-request usage and the session rollup.

## [0.21.0] - 2026-09-21

### Breaking Changes

- Native contract 16 -> 17; pairing the new SDK with an older addon fails at load.

### Added

- Session relationships record `continuation`, `fork` and `resume` edges with an `origin_session_id`, derived only from explicit provider evidence (never similarity); unresolved evidence reports `RELATIONSHIP_CONTINUITY_UNRESOLVED` until the missing transcript is hydrated.
- `getSessionTree` and `getSessionChildrenPage` accept `relationshipKinds` (default delegation only, so existing output is unchanged), and `getSessionRelationships` returns continuity on a separate `continuity` array.
- `SessionEvent` gains per-tool-result fidelity fields (`toolUseId`, `payloadBytes`, `payloadTruncated`, `payloadHash`, `callIndex`, `eventIndex`, `resultStatus`, `eventSource`, `errorSignal`, `subagentSessionId`, `agentId`), null when the provider did not record them.
- New `getSessionUserTurnsPage(source, sessionId, options?)`, plus `getSessionUserTurns()` and the `sessionUserTurns()` iterator in the SDK, return user turns with their ordered tool-result blocks and the neighbouring message ids.
- Grok is an event-level source: messages, reasoning, tool calls and results, file edits, compaction boundaries and subagent links are indexed from the session directory, and `hydrateSession` reports `partial` with `GROK_USAGE_CONTEXT_PROXY_ONLY`.

### Changed

- Plain `sync` re-reads existing transcripts once to backfill continuity and fidelity data.

### Fixed

- Grok prompts carry the times recorded in `updates.jsonl` instead of `created_at` plus the prompt index.
- A delivery capture trigger that predates a column of its table is rebuilt, so upload rows are no longer missing that field.

### Rust API

- `session_events` store per-tool-result fidelity columns, with payload size and hash measured over the raw provider payload so they compare equal to relayburn's `content_hash`; Claude subagent notifications are indexed as tool results, and Codex results settle from turn signals at `task_complete`.
- Source adapters' submitted fidelity fields are validated against the documented vocabularies and non-negative ranges.
- New `session_user_turns_page(conn, source, session_id, limit, after)` returns a keyset page of user turns with their tool-result blocks, read from one snapshot.
- A read-only `SessionStore::open` on a database older than the current event shape fails with an error naming the remedy instead of failing later on `no such column`.

## [0.20.0] - 2026-09-20

### Breaking Changes

- Hydration contract 3: local hydration reports `capability` from the evidence kinds a provider's parser actually produces, adding `coverage` and a `HYDRATION_PARTIAL_COVERAGE` diagnostic; Cursor, Grok and OpenCode now return `partial` with `coverage: ["history"]`, and Claude/Codex return `partial` when related evidence is not requested or not fully acquired.
- Session evidence contract 1 -> 2 for the per-message provider facts below; existing databases migrate on first open, and `sessions hydrate` and plain `sync` re-parse transcripts once.

### Added

- `SessionEvent` carries per-message provider facts as `requestId`, `stopReason` (verbatim, null while a turn is in flight), `agentVersion`, `isSidechain`, `isMeta` and `turnId`, captured from Claude envelopes and Codex `turn_context`.
- Claude Code, Codex and Grok history is read from `CLAUDE_CONFIG_DIR`, `CODEX_HOME` and `GROK_HOME` (and OpenCode from `OPENCODE_DB`) across sync, discovery and hydration, and scheduled background sync keeps them; `sync` reports a configured root that does not exist.
- `agent-relay-probe` gains a `--json` desktop bridge for the Relay Desktop app: install, status, pause, resume and disconnect, plus session list/include/exclude and sharing modes `all`, `new` and `selected`.

### Fixed

- Re-reading a compacted or rewritten Claude transcript keeps turns already indexed instead of dropping or overwriting them.
- Pausing `agent-relay-probe` during delivery no longer reports it as offline.
- Delivery capture triggers that predate a column on their table are rebuilt rather than silently emitting the old column list.
- `sync` no longer leaves backfilled columns permanently null when a transcript was unreadable or a mount was partially available; such files are re-read on a later sync.

## [0.19.0] - 2026-09-20

### Breaking Changes

- Native contract 15 -> 16 and catalog contract 3 -> 4 for project keys; existing databases gain the columns without a backfill, and keys fill in on the next sync or hydration.

### Added

- Every session and event carries a canonical project key, exposed as `projectKey` / `projectKeyMethod` on `CatalogSession` and `projectKey` on `SessionEvent`: the `origin` remote as `host/owner/repo` (read without running `git`, honouring `insteadOf` rewrites and includes), else the working directory; delegated children inherit their parent's key.
- Checkouts, worktrees and subdirectories of one repository share one key, matching `burn --group-by project`.
- `ai-hist sessions list --project <key>` and `listSessionCatalogPage({ projectKey })` filter by project.
- `agent-relay-probe` and Cloud show capture and upload progress (per-source file counts, captured sessions, queued uploads), and background rescans run at most once a minute.

### Changed

- `ai-hist stats` groups `top_projects` by project key and reports `grouped_by`; `--by-cwd` restores per-directory grouping.

### Fixed

- The delivery worker's lease keepalive no longer lets a live claim lapse under load, which let a second worker dispatch the same batch.
- Trajectory discovery skips dependency and build directories and no longer follows symlinks, so initial capture no longer stalls on large trees.

### Rust API

- New public `ai_hist::project_identity` module holds the project-key rules.
- The `ai-hist` crate is first published to crates.io at this version.

## [0.18.8] - 2026-09-19

### Added

- The optional plugins publish to npm as `@relayhistory/capture` and `@relayhistory/provider-sources`, renamed from `@agent-relay/relayhistory` and `@agent-relay/history-provider-sources`, which were never published.

### Fixed

- RelayHistory cloud recall no longer returns an empty result for a stored session saved before tenancy reporting; token refresh now adopts `orgId` and `workspaceId`.

### Rust API

- The Rust engine is one `ai-hist` crate (folding the unpublished `ai-hist-core` and `ai-hist-engine`), versioned with the npm release; default features expose `SessionStore`, evidence structs, `Source` and `Error`, with optional `delivery`, `opencode-backup` and `git-hooks` features.

## [0.18.1] - 2026-09-18

### Breaking Changes

- Cloud and remote-provider code left the core package: the `ai-hist/cloud` export, `ai-hist login|token|replay|enable-cloud`, the SDK's `login()`, `enableCloud()`, `pushCloud()`, `replay()`, `accessToken()` and `getSessionThread()`, and MCP `get_session_thread` are removed and now live in the optional RelayHistory plugin, published to npm as `@relayhistory/capture` from 0.18.7.
- `claude-web` and `codex-cloud` remote acquisition now requires the optional source plugin (`@relayhistory/provider-sources`, on npm from 0.18.2) selected with `--config FILE`; `--remote` without one fails.
- Native contract 11 -> 15.

### Added

- New `ai-hist/relay-cli` export: `createRelayCliSurface()` returns a `RelayCliSurface` (contract v1, id `relayhistory`) that hosts such as `agent-relay sessions` mount, built from the same command table as the `ai-hist` bin.
- `createRelayCliSurface({ cloud })` accepts a `@relayhistory/cloud-client` and adds `cloud list|events|search|thread|turns|digest|coverage`; without a client those commands are hidden and running one points to `agent-relay login`.
- `ai-hist export --selection FILE [--out FILE]` and `exportHistory()` stream selected history as NDJSON.
- Durable delivery to explicitly configured destinations: `ai-hist delivery enable|drain|run|status|pause|resume|retry|cancel`, `ai-hist plugin`, `--config FILE`, MCP `delivery_*` tools and a `HistoryPlugin` registry for destination and source plugins.
- `sync`, `sessions discover` and `sessions hydrate` accept `--source-connector`, `--no-source-connectors` and `--acquisition-timeout-ms`.
- `agent-relay-probe`, a standalone collector (`cloud install|status|stop`) that keeps sending local sessions to Agent Relay Cloud, is attached to each release as macOS and Linux binaries with checksums.

### Fixed

- The npm package no longer ships compiled test files.

## [0.16.0] - 2026-09-13

### Breaking Changes

- Native contract 9 -> 11. Cloud auth results include expiry, org and workspace metadata.
- Credentials stored only in the obsolete single-file auth stores are no longer read, so run `ai-hist login` again; existing stage files keep working.

### Added

- `ai-hist login` is in the npm CLI, and the package bundles Agent Relay Cloud sign-in so no separate `agent-relay` CLI is needed; `login` and `enable-cloud` fail promptly without a terminal and point to token options.

### Changed

- Cloud credentials resolve only through the Rust stage store, so `ai-hist/cloud` and `ai-hist` share one implementation with locked, atomic token rotation.
- Stage selection honours `RELAYHISTORY_BASE_URL` before `AI_HIST_BASE_URL` and rejects malformed values.
- Every command that reads local history bootstraps an empty index on first use, not only bare `ai-hist`.

### Fixed

- `--remote` fails with `CLOUD_AUTH_FAILED` instead of returning an empty successful result when not logged in, and `--all` falls back to local results.
- `ai-hist token` resolves a single stored non-production stage instead of reporting "not authenticated".
- `ai-hist --help` exits 0, and unknown commands and subcommands are named in the error.
- A standalone Codex `subagent` rollout with no parent is a catalogued, hydratable session; the first discovery after upgrading re-scans earlier hidden ones.
- A failed SQLite write no longer advances the Cursor sync checkpoint and permanently skips that prompt.

## [0.15.2] - 2026-09-09

### Breaking Changes

- Native contract 7 -> 9.

### Added

- A first `ai-hist` run on an empty index discovers and hydrates up to 20 local sessions before search; `--no-bootstrap` answers from the store as it stands, and the SDK exports `bootstrapLocal()`.
- `ai-hist sessions list --pretty` and the SDK's `formatSessionRow()` show provider badge, age, location, project and prompt preview.
- `--remote` and `--all` can list teammates' sessions from RelayHistory cloud through a new `cloud` remote connector.
- `ai-hist token` prints a cloud access token on stdout alone, refreshing it when under 60 seconds from expiry.
- The npm CLI and SDK gain `token`, `replay` and `enable-cloud`, backed by `accessToken()`, `replay()`, `enableCloud()` and `pushCloud()`.
- `getSessionThread()` and MCP `get_session_thread` return a session's cloud-linked lifecycle (shipped commits, pull requests, reviews, incidents, tickets, Slack threads, hotfixes, and follow-up sessions), filterable by `kinds`, `since`, `cursor`, and `limit`.

### Fixed

- Linux GNU native addons need glibc 2.28 instead of 2.39, so `ai-hist` loads on Debian 12, Ubuntu 22.04, Amazon Linux 2023 and RHEL 9.

## [0.14.3] - 2026-09-07

### Added

- The npm CLI adds `ai-hist resume <query>`, which prints the native resume command for the best-matching session, and `ai-hist pack <query>`, which builds a token-budgeted context block for handing a session to another agent.
- The native CLI adds `ai-hist replay <session-id>`, which saves a cloud session's events for offline reading (`--out`, `--json`, `--max-content`).

### Changed

- Cloud sync prompt envelopes carry token `usage` (input, output, reasoning, cacheRead, cacheCreate) attributed to the prompt that caused it; already-synced prompts are re-sent once to backfill it.

## [0.14.1] - 2026-09-04

### Added

- Cloud sync publishes the assistant side of each session as turns (whole sessions at a time) and sets a git `taskRef` of `<project>@<branch>` when the branch is known.

### Changed

- Cloud sync envelopes always carry a `projectId` (the git remote's `owner/repo`, else the project label or working-directory name, else `unknown`), and sessions publish `filesTouched` from their file edits, republishing it when edits grow.
- Cloud sync pushes `session_outcome` envelopes from commit links and re-pushes revised trajectories; upgraded clients re-upsert previously synced history once.

## [0.14.0] - 2026-09-02

### Added

- The SDK exports `SOURCES` and `CATALOG_SOURCES` registries with `isSource()` and `isCatalogSource()` guards for validating source input.

## [0.13.0] - 2026-09-02

### Breaking Changes

- Native contract 5 -> 7, session-catalog contract 2 -> 3 and hydration contract 1 -> 2.
- Discovery summaries report OpenCode work as `provider_queries` and `records_inspected`, and `bytes_read` no longer substitutes the OpenCode database file size.
- Claude subagent transcripts whose records carry an `agentId` are indexed under the child session instead of the parent; the next `sessions hydrate` moves existing events, tool calls, and file edits to the child.

### Added

- Delegation topology: `getSessionRelationships()`, `getSessionTree()`, `getSessionChildrenPage()`, the `sessionDescendants()` and `sessionEventsIncludingDescendants()` iterators, `ai-hist sessions relationships` / `ai-hist sessions tree`, and MCP `get_session_relationships` / `get_session_tree`.
- Relationships record identity status (`observed` or `unlinked`), child agent type, name, model, spawn depth, provider evidence, and spawn time; trees are deterministic, cycle-safe, bounded by `max_depth` / `max_nodes`, and always include the root.
- A full `sync` records Codex delegation (including previously ingested rollouts) and treats Claude subagent sidecars as delegated evidence rather than separate sessions, so topology is queryable without hydration.
- Targeted hydration works for Claude Code web sessions and, partially, for Codex cloud tasks via `codex cloud diff`; it reports `full`, `partial` or `shallow_only` capability, file-edit counts, and stable connector/auth/missing/partial error codes.
- A remote Claude session is related to its local continuation only when the local record contains the exact `remoteSessionId`.

### Changed

- OpenCode shallow discovery reads the live database in one read-only transaction instead of backing it up, fetches at most `limit` candidates, and omits fields whose optional schema or indexes are missing rather than scanning.

### Fixed

- Codex subagent parents resolve from `parent_thread_id` and structured thread-spawn metadata, and related hydration follows grandchildren and deeper spawns.

## [0.12.0] - 2026-09-01

### Breaking Changes

- Native contract 4 -> 5.

### Added

- Paginated tool-call and file-edit access per session: `getSessionToolCallsPage()` / `getSessionFileEditsPage()`, the `sessionToolCalls` / `sessionFileEdits` iterators, `getSessionToolCalls` / `getSessionFileEdits`, `ai-hist sessions tools` / `ai-hist sessions edits`, and MCP `get_session_tool_calls` / `get_session_file_edits` (session evidence contract 1).
- These operations require both a source and a session ID so providers sharing a session ID never mix, and an unknown source raises `InvalidArgumentError` instead of returning an empty page.
- Pages sort undated records last with a `{ tsMs: number | null; id }` cursor, and parsed `args` / `structuredPatch` fall back to `null` while `argsJson` / `structuredPatchJson` keep the raw string; `parseStoredJson(raw)` is exported.
- File-edit records, including `ai-hist events --json`, carry `message_id`, `structured_patch_json`, `git_branch`, and `cwd`.

## [0.11.0] - 2026-09-01

### Added

- Remote connectors run behind `--remote` / `--all` and `scope: 'remote'`: `claude-web` lists claude.ai/code sessions using the Claude Code CLI sign-in, and `codex-cloud` lists Codex cloud tasks via `codex cloud list --json`.
- Remote rows land in the shared catalog with a `remote` presence and dedupe against local presences of the same session.
- `RELAYHISTORY_CLAUDE_CREDENTIALS` overrides the Claude credentials path and `RELAYHISTORY_CLAUDE_API_BASE_URL` (https or loopback only) overrides the endpoint.
- Discovery results report `locations_run` / `locationsRun`, the connector locations that actually executed.

### Changed

- With no connector configured, remote requests still fail with `no remote provider connectors are configured` (`UNSUPPORTED_OPERATION` in the SDK), now naming each connector's reason.
- MCP `discover_sessions` and `sync` are declared open-world.

## [0.10.0] - 2026-09-01

### Breaking Changes

- Native contract 3 -> 4.

### Added

- Targeted session hydration via `hydrateSession()`, `ai-hist sessions hydrate`, and MCP `hydrate_session` reports indexed-through state, evidence counts, related sessions, and diagnostics without returning a transcript (hydration contract 1).
- Codex hydration includes linked subagent rollouts by default; `--no-related` skips them.
- OpenCode hydration queries the live database by session ID instead of copying or scanning it.
- Existing databases gain hydration checkpoint and session relationship tables on their next writable open.

## [0.9.2] - 2026-08-31

### Changed

- Cold OpenCode shallow discovery of 1,000 sessions runs in about 37 ms, down from about 290 ms.
- Shallow discovery writes the catalog faster for every provider, and opening a database with a current schema no longer takes a write lock.
- Four unused `sessions` indexes are dropped the next time an existing database opens.

## [0.9.1] - 2026-08-31

### Breaking Changes

- Native contract is now 3 and the session-catalog contract is now 2, so `ai-hist` and `ai-hist-native` must be upgraded together.
- Catalog rows, search results, and discovery, list, and sync output gain `locations` and `scope`; statistics print the selected scope, and a remote-only `resume` match no longer prints a local command.

### Added

- `--local`, `--remote`, and `--all` (SDK `SessionScope`, MCP `scope`) pick where sessions come from; the default is local and `all` deduplicates sessions present in both.
- Catalog rows report whether a session is `local`, `remote`, or both in `locations`, and results echo the applied scope.

### Fixed

- Current Codex Desktop user turns are recognized in discovery and ingestion, and existing Codex indexes are rebuilt automatically on upgrade.

### Rust API

- Catalog and discovery option, page, summary, and row structs carry scope and location data; use the `*_scoped*` variants for `remote` or `all`, because `list_sessions_local*` and `discover_sessions_local*` reject non-local options.

## [0.8.2] - 2026-08-30

### Breaking Changes

- npm now ships the TypeScript SDK, `ai-hist` CLI, MCP server, and a required `ai-hist-native` Node-API engine (native contract 2) for macOS, glibc and musl Linux, and Windows x64; standalone Rust CLI assets and the curl/source installer are retired.
- The synchronous `openAiHist()` / `AiHist` API is replaced by top-level async functions such as `search`, `recent`, `getSession`, and `sync`.
- `sql.js`, the JSONL and trajectory fallback scanners, CLI subprocess bridges, and `AI_HIST_RUST_BIN` are removed.
- The npm CLI keeps only `sessions list|discover`, `search`, `recent`, `session`, `events`, `stats`, and `sync`; `push`, `login`, `pair`, `learn`, tagging, handoff, `pack`, `resume`, and export/import are gone from it.
- MCP tools `get_context`, `recent_entries`, `pack_evidence`, `stats`, `get_handoff`, `tag_session`, `untag_session`, `list_tags`, `search_trajectories`, `why_for_task`, and `pair_check` are removed, along with the `ai-hist-pair-setup` and `ai-hist-pair-hook` bins.
- `pushToCloud` and `resolveAiHistBinary` are removed from `ai-hist/cloud`, and `getToolCalls()` and the tagging, handoff, and trajectory SDK methods are gone.
- Shallow discovery and full sync are explicit operations; cache-only reads never trigger them.

### Added

- Native-backed discovery, catalog pages, session history, paged session events ordered by `(ts_ms, id)`, search, recent history, statistics, and sync.
- Stable errors for unsupported or missing platforms, native load or version mismatches, and database failures.
- `ai-hist --version` can notify interactive users of a newer release; disable with `--no-warning` or `RELAYHISTORY_NO_UPDATE_CHECK=1`.

## [0.6.0] - 2026-08-30

### Breaking Changes

- The legacy Python CLI, the `ai-hist-python` and `ai-hist-rust` launchers, and `AI_HIST_CLI` are removed.
- Installation is Rust-only; upgrades remove recognized legacy launchers and report any unrecognized files left in place.

### Added

- `ai-hist sessions discover` builds a shallow session catalog across providers from bounded slices of recent sessions, and `ai-hist sessions list` serves it without touching provider files (session-catalog contract 1).
- `listSessionCatalog()` and `listSessionCatalogPage()` return `CatalogSession` rows newest first, with a `CatalogCursor` that never skips or repeats rows with tied timestamps.
- `discoverSessions()` runs discovery and streams rows through `onSession`, throwing `DiscoveryError` when the run fails or reports an unsupported contract version.
- MCP `list_sessions` returns catalog rows with `nextCursor`, and returns an empty catalog without scanning provider files when no database exists.
- `ai-hist-native` exposes `listSessions` and `discoverSessions` for in-process use.
- The `sessions` table gains catalog columns such as `first_prompt`, `repo_url`, and `discovery_state`; existing databases migrate on open.
- `getSessionEvents(sessionId, { source? })` returns a session's normalized transcript (text, thinking, tool calls, and results) with per-event `tokenUsage`.
- `getToolCalls(sessionId, { source? })` returns a session's tool calls with typed `isError`.
- Codex sessions now record messages, reasoning, tool calls, file edits, and per-request token usage as session events; Codex rollouts are re-ingested once on the next sync.
- `ai-hist events <session-id> [--source S] [--json]` replays a session's events, tool calls, and file edits.
- `ai-hist coverage` shows which machines are pushing to Cloud and how recently, with `--json` and `--fail-on-stale`.
- `ai-hist doctor` reports database size, WAL size, free space, and which processes hold the database open, flagging stopped or zombie holders.
- `ai-hist-native` is a Node-API package for in-process sync with no CLI shell-out.

### Changed

- `search`, `recent`, and `stats` open the database read-only, so they no longer block on a stuck writer.
- Concurrent syncs are serialized by a file lock, and busy-database errors are retried with backoff.

### Fixed

- JSONL sync resumes safely after file rotation, truncation, or partial writes instead of skipping or duplicating lines.
- Exceptions thrown by `onSession` or `onDiagnostic` abort discovery and reject the promise instead of escaping as unhandled errors.
- `ai-hist login` no longer fails with HTTP 401 on a masked Cloud token, and expired access tokens are refreshed automatically.
- Cloud push scopes sessions and cursors per Cloud stage, and retries oversized batches at smaller sizes instead of stalling.
- A truncated `.sync-state.json` no longer breaks sync, and an interrupted sync resumes where it stopped instead of re-scanning from scratch.
- Malformed `--fts` expressions return an actionable error message.

## [0.4.1] - 2026-07-07

### Added

- `pushToCloud` (`ai-hist/cloud`) runs `ai-hist push --json` in-process for hosts, and `resolveAiHistBinary` is exported.
- `ai-hist push --install-service` installs a background push service.

## [0.3.7] - 2026-06-27

### Added

- `loginCloud` and `loadStoredRelayhistoryAuth` in the new `ai-hist/cloud` module.
- `ai-hist setup git` installs a local post-commit hook, `ai-hist link commit` records session-to-commit links, and `ai-hist export commit-links --jsonl` exports them.
- `ai-hist import --watch` captures history live.

### Fixed

- The Rust CLI help shows `ai-hist` instead of `ai-hist-rust-bin`, and bare `ai-hist login` uses your Agent Relay Cloud session.

## [0.3.5] - 2026-06-24

### Added

- Grok history source, and filter-only searches such as `ai-hist search --tag <tag>`.
- `ai-hist login` signs in through your Agent Relay Cloud session, and `ai-hist push` uploads history incrementally with `--incognito` and `--json`.
- `ai-hist pair check` returns advisory warnings from team history, with a `pair_check` MCP tool and `npx -y ai-hist-mcp setup` and `hook` for one-command hook setup.
- `ai-hist learn distill` turns local sessions into Learn rollups for Pair; cloud LLMs require `--allow-cloud-llm`.

### Changed

- The installer prefers prebuilt macOS and Linux binaries and needs Cargo only for source builds.

### Fixed

- Sync now scans the whole `.trajectories` tree (`completed/`, `compacted/`, `active/`), not just `compacted/`.

## [0.3.4] - 2026-06-20

### Added

- Session tagging via `ai-hist tag`, `untag`, and `tags`, with MCP `tag_session`, `untag_session`, and `list_tags`.
- OpenCode history source.
- `get_handoff` MCP tool and SDK `getHandoff()` find where another CLI left off on a repo branch and print a warm-start command; sync records branch and activity in a new `sessions` table.

### Changed

- The `ai-hist` command now runs the Rust CLI by default, including sync, show/context/session, stats, pack, resume, export/import, and tagging.
- A one-command installer sets up the `ai-hist`, `ai-hist-rust`, and `ai-hist-python` launchers without manual Cargo steps.
- The legacy Python CLI remains available via `AI_HIST_CLI=python` or `ai-hist-python`.

### Fixed

- The Rust default database path honours `XDG_DATA_HOME`.
- Rust database initialization creates the legacy session metadata schema and enables WAL mode.
- The legacy Python fallback imports on Python 3.9.

## [0.3.2] - 2026-06-12

### Added

- `ai-hist-mcp --project <path|.>` and SDK `projectScope` limit history, context, stats, and trajectory reads to one project.

## [0.3.1] - 2026-06-06

### Added

- `ai-hist-mcp` is a TypeScript MCP server (`npx -y ai-hist-mcp`) with `search_history`, `get_session`, `get_context`, `recent_history`, `pack_evidence`, and `history_stats` tools.
- Sync imports compacted trajectory files as `trajectory` history rows, with MCP `search_trajectories` and `why_for_task`.
- `--json` output on `search`, `recent`, `show`, `session`, `stats`, `pack`, and `resume`; `search` supports `AND`, `OR`, `NOT`, leading `-`, and trailing `*`.
- `ai-hist pack`, `resume`, `export`, and `import` commands; commands now exit 1 when there are no results.
- SDK `getEntry()` and `getInTimeWindow()`.

### Fixed

- Codex entries now get their project from the rollout `session_meta`, so `--project` filters include them after the next `ai-hist sync`.

## [0.2.3] - 2026-05-22

### Changed

- `listSessions` is about 68x faster.

## [0.2.1] - 2026-05-22

### Added

- The SDK reads provider JSONL natively and works without the Python CLI.

[Unreleased]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.67.0...HEAD
[0.67.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.66.2...sdk-ts-v0.67.0
[0.66.2]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.66.1...sdk-ts-v0.66.2
[0.66.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.66.0...sdk-ts-v0.66.1
[0.66.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.65.0...sdk-ts-v0.66.0
[0.65.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.63.1...sdk-ts-v0.65.0
[0.63.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.63.0...sdk-ts-v0.63.1
[0.63.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.62.0...sdk-ts-v0.63.0
[0.62.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.61.0...sdk-ts-v0.62.0
[0.61.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.60.0...sdk-ts-v0.61.0
[0.60.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.59.0...sdk-ts-v0.60.0
[0.59.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.58.0...sdk-ts-v0.59.0
[0.58.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.57.1...sdk-ts-v0.58.0
[0.57.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.57.0...sdk-ts-v0.57.1
[0.57.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.56.0...sdk-ts-v0.57.0
[0.56.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.55.0...sdk-ts-v0.56.0
[0.55.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.54.1...sdk-ts-v0.55.0
[0.54.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.53.1...sdk-ts-v0.54.1
[0.53.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.53.0...sdk-ts-v0.53.1
[0.53.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.52.0...sdk-ts-v0.53.0
[0.52.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.51.0...sdk-ts-v0.52.0
[0.51.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.50.1...sdk-ts-v0.51.0
[0.50.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.49.0...sdk-ts-v0.50.1
[0.49.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.48.0...sdk-ts-v0.49.0
[0.48.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.47.0...sdk-ts-v0.48.0
[0.47.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.46.0...sdk-ts-v0.47.0
[0.46.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.45.2...sdk-ts-v0.46.0
[0.45.2]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.45.1...sdk-ts-v0.45.2
[0.45.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.45.0...sdk-ts-v0.45.1
[0.45.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.44.0...sdk-ts-v0.45.0
[0.44.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.43.0...sdk-ts-v0.44.0
[0.43.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.42.1...sdk-ts-v0.43.0
[0.42.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.42.0...sdk-ts-v0.42.1
[0.42.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.41.0...sdk-ts-v0.42.0
[0.41.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.40.1...sdk-ts-v0.41.0
[0.40.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.40.0...sdk-ts-v0.40.1
[0.40.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.39.0...sdk-ts-v0.40.0
[0.39.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.38.0...sdk-ts-v0.39.0
[0.38.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.37.0...sdk-ts-v0.38.0
[0.37.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.36.0...sdk-ts-v0.37.0
[0.36.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.35.0...sdk-ts-v0.36.0
[0.35.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.34.3...sdk-ts-v0.35.0
[0.34.3]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.34.2...sdk-ts-v0.34.3
[0.34.2]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.34.1...sdk-ts-v0.34.2
[0.34.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.34.0...sdk-ts-v0.34.1
[0.34.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.33.0...sdk-ts-v0.34.0
[0.33.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.32.3...sdk-ts-v0.33.0
[0.32.3]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.31.0...sdk-ts-v0.32.3
[0.31.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.30.0...sdk-ts-v0.31.0
[0.30.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.29.0...sdk-ts-v0.30.0
[0.29.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.28.0...sdk-ts-v0.29.0
[0.28.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.27.1...sdk-ts-v0.28.0
[0.27.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.27.0...sdk-ts-v0.27.1
[0.27.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.24.0...sdk-ts-v0.27.0
[0.24.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.23.0...sdk-ts-v0.24.0
[0.23.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.22.1...sdk-ts-v0.23.0
[0.22.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.21.0...sdk-ts-v0.22.1
[0.21.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.20.0...sdk-ts-v0.21.0
[0.20.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.19.0...sdk-ts-v0.20.0
[0.19.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.18.8...sdk-ts-v0.19.0
[0.18.8]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.18.1...sdk-ts-v0.18.8
[0.18.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.16.0...sdk-ts-v0.18.1
[0.16.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.15.2...sdk-ts-v0.16.0
[0.15.2]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.14.3...sdk-ts-v0.15.2
[0.14.3]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.14.1...sdk-ts-v0.14.3
[0.14.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.14.0...sdk-ts-v0.14.1
[0.14.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.13.0...sdk-ts-v0.14.0
[0.13.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.12.0...sdk-ts-v0.13.0
[0.12.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.11.0...sdk-ts-v0.12.0
[0.11.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.10.0...sdk-ts-v0.11.0
[0.10.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.9.2...sdk-ts-v0.10.0
[0.9.2]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.9.1...sdk-ts-v0.9.2
[0.9.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.8.2...sdk-ts-v0.9.1
[0.8.2]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.6.0...sdk-ts-v0.8.2
[0.6.0]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.4.1...sdk-ts-v0.6.0
[0.4.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.3.7...sdk-ts-v0.4.1
[0.3.7]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.3.5...sdk-ts-v0.3.7
[0.3.5]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.3.4...sdk-ts-v0.3.5
[0.3.4]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.3.2...sdk-ts-v0.3.4
[0.3.2]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.3.1...sdk-ts-v0.3.2
[0.3.1]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.2.3...sdk-ts-v0.3.1
[0.2.3]: https://github.com/AgentWorkforce/relayhistory/compare/sdk-ts-v0.2.1...sdk-ts-v0.2.3
[0.2.1]: https://github.com/AgentWorkforce/relayhistory/releases/tag/sdk-ts-v0.2.1
