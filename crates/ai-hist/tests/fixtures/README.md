# Harness fixture corpus

Real coding-agent log shapes, checked in, so every parser change in this repo
can be judged against the same evidence instead of against a fresh inline
string in whichever test the author happened to open.

`tests/fixture_corpus.rs` stages each fixture below into an isolated provider
`HOME`, runs the acquisition path a host actually uses — local sync, shallow
discovery, targeted hydration — and writes a canonical JSON dump of `sessions`,
`session_events`, `tool_calls`, `file_edits`, `session_relationships`,
`session_markers` and `history` to `tests/snapshots/<source>/<fixture>.json`.

**The snapshots record current behaviour, gaps included.** They are not a
statement of what relayhistory *should* extract. When a parity issue from
[#160](https://github.com/AgentWorkforce/relayhistory/issues/160) changes a
parser, its PR regenerates the snapshots it moves, and that diff is what a
reviewer reads to see what the change actually did to every log shape we know
about.

## Running it

```sh
cargo test -p ai-hist --all-features --test fixture_corpus
```

Review the behaviour change first, then regenerate:

```sh
UPDATE_SNAPSHOTS=1 cargo test -p ai-hist --all-features --test fixture_corpus
```

Facts the corpus contains but relayhistory does not capture yet are still
written as tests, carrying `#[ignore = "closed by #<issue>"]`. The issue that
closes the gap removes the attribute and regenerates the snapshot.

## Provenance

The fixtures marked **burn** below were copied verbatim from
[`AgentWorkforce/burn`](https://github.com/AgentWorkforce/burn)
(`tests/fixtures/{claude,codex,opencode}`), which is licensed **Apache-2.0**.
File names are unchanged so the two corpora stay diffable; burn's expectations
for them live in `crates/relayburn-sdk/src/reader/{claude,codex,opencode}/tests.rs`
and the raw-fact assertions among them are ported into `fixture_corpus.rs`.
Everything marked **relayhistory** was authored here, for a log shape burn's
corpus does not cover.

The fixture marked **sessionmigrate** is derived from the native corpus in
[`xhluca/session-migrate`](https://github.com/xhluca/session-migrate)
(`tests/native_corpus/v1/sources/muse/0.2.1/portable-rich`), licensed **MIT**.
That transcript was written by the real Muse Code 0.2.1 CLI against a
credential-free loopback provider and sanitized upstream (system
instructions and capture paths). Here it is trimmed to the records a parser
reads plus a sample of the rest; every kept line is byte-identical to the
upstream file.

## Determinism

Every staged file's mtime is pinned (base `2026-04-20T00:00:00Z`, plus one
second per file in sorted-path order). Discovery change stamps, cursor prompt
timestamps and grok's fallback timestamps are all filesystem-derived, so
without pinning the snapshots would differ on every checkout — and the pinned
ordering is also what makes "which of two transcripts sharing a session id wins
the catalog row" reproducible. Snapshots redact the temp `HOME` prefix and the
epoch component of `source_stamp`; byte lengths inside a stamp survive, because
they are a real fact about the fixture.

## Layouts

| Layout | Staging |
| --- | --- |
| `ClaudeTranscript` | flat `.jsonl` into `~/.claude/projects/corpus/` |
| `CodexRollout` | flat `.jsonl` into `~/.codex/sessions/2026/04/20/`, renamed to the `rollout-` prefix the codex adapter enumerates |
| `Sqlite` (Codex) | paired SQL scripts executed into `~/.codex/state_5.sqlite` and `~/.codex/thread_history_1.sqlite`; optional rollout staged beside them |
| `HomeTree` | directory copied verbatim into `HOME` — for fixtures whose provider layout is itself the point |
| `OpencodeSqlite` | `.sql` executed into `~/.local/share/opencode/opencode.db` |
| `OpencodeLegacyJson` | burn's older OpenCode JSON layout, copied under `~/.local/share/opencode/` |
| `Reference` | kept for provenance, never staged and never snapshotted |

A fixture may name more than one corpus file. That is deliberate: the
`*-reconciliation` fixtures exist because the quirk only appears *across*
transcripts, so the same `original-session.jsonl` is staged beside a different
partner in each.

## Adding a provider

`docs/session-catalog.md` is the rule; the short version is that every
`SOURCE_CHOICES` entry needs a fixture here and a committed snapshot, or an
exemption in `every_source_choice_has_a_fixture_or_an_exemption`. Adding a
source without deciding which one fails the test.

## The corpus

### `claude`

| Fixture | Origin | Corpus files | Quirk it encodes |
| --- | --- | --- | --- |
| `claude/simple-turn` | burn | `claude/simple-turn.jsonl` | one user turn and one complete assistant turn with full usage, preceded by a `permission-mode` control record |
| `claude/multi-block-turn` | burn | `claude/multi-block-turn.jsonl` | four assistant records share one `message.id` and one `requestId`; only the first carries the usage payload |
| `claude/multi-block-turn-no-request-id` | relayhistory | `claude/multi-block-turn-no-request-id.jsonl` | assistant records omit `requestId` but share one `message.id`, which is the fallback request identity |
| `claude/padded-request-id` | relayhistory | `claude/padded-request-id.jsonl` | two request ids differ only by surrounding whitespace and must remain distinct grouping keys |
| `claude/multi-record-request` | relayhistory | `claude/multi-record-request.jsonl` | two assistant records copy one request's usage, which prompt attribution must charge exactly once |
| `claude/multi-record-bad-copy` | relayhistory | `claude/multi-record-bad-copy.jsonl` | one request has a readable usage copy and an unreadable sibling, so its measurement is disputed |
| `claude/multi-record-broken-sibling` | relayhistory | `claude/multi-record-broken-sibling.jsonl` | one request record has broken ancestry while a sibling establishes both ownership and usage |
| `claude/interleaved-turns` | burn | `claude/interleaved-turns.jsonl` | two assistant messages interleave their blocks instead of arriving contiguously |
| `claude/incomplete-then-complete` | burn | `claude/incomplete-then-complete.jsonl` | a complete assistant message is followed by an in-progress one (`stop_reason: null`) |
| `claude/files-touched` | burn | `claude/files-touched.jsonl` | two Read tool uses and a Grep in one assistant message — three calls, no file mutated |
| `claude/retry-loop` | burn | `claude/retry-loop.jsonl` | the same Bash command is retried four times, every attempt returning `is_error: true` |
| `claude/consecutive-failures` | burn | `claude/consecutive-failures.jsonl` | three different tools fail back to back, each with its own errored tool_result |
| `claude/edit-revert` | burn | `claude/edit-revert.jsonl` | an Edit is applied and then reverted; tool_results carry pre/post file hashes |
| `claude/missing-output-tokens` | burn | `claude/missing-output-tokens.jsonl` | usage carries `input_tokens` only — `output_tokens` is absent, which is not the same as zero |
| `claude/user-turn-blocks` | burn | `claude/user-turn-blocks.jsonl` | user records carrying tool_result blocks of very different sizes, one of them errored |
| `claude/compact-boundary` | burn | `claude/compact-boundary.jsonl` | a `system` record with `subtype: compact_boundary` splits the transcript |
| `claude/sidechain-turn` | burn | `claude/sidechain-turn.jsonl` | every record is `isSidechain: true` in a primary `<session>.jsonl` — inline Task traffic, still its session's transcript |
| `claude/sidechain-leading-then-main` | burn | `claude/sidechain-leading-then-main.jsonl` | sidechain records precede the first main-chain record in the same file |
| `claude/nested-subagent` | burn | `claude/nested-subagent.jsonl` | a subagent spawns a subagent, in one file, joined by `agentId` |
| `claude/system-subagent-notification` | burn | `claude/system-subagent-notification.jsonl` | a `system`/`subagent_completed` record reports a child session id the transcript never contains |
| `claude/task-notification` | burn | `claude/task-notification.jsonl` | Task tool notifications arrive as their own records |
| `claude/slash-command-triad` | burn | `claude/slash-command-triad.jsonl` | a slash command expands into a `<command-name>`/`<command-message>`/`<command-args>` triad of user records |
| `claude/replacement-meta` | burn | `claude/replacement-meta.jsonl` | edit metadata only reaches the log on the tool_result, not on the tool_use |
| `claude/oversized-bash-output` | burn | `claude/oversized-bash-output.jsonl` | an 80 KB Bash tool_result — the byte size is the fact, and no record is pretty-printed |
| `claude/resume-marker` | burn | `claude/resume-marker.jsonl` | the first user record is a `/resume <sessionId>` marker naming the prior session |
| `claude/parent-chain-out-of-order` | burn | `claude/parent-chain-out-of-order.jsonl` | records arrive out of `parentUuid` order, so turn grouping cannot rely on file order |
| `claude/parent-chain-interrupt-resume` | burn | `claude/parent-chain-interrupt-resume.jsonl` | an interrupted turn is resumed, and both halves hang off the same parent record |
| `claude/original-session` | burn | `claude/original-session.jsonl` | the root transcript that the fork and continuation fixtures point back at |
| `claude/cross-file-parent-reconciliation` | burn | `claude/original-session.jsonl`<br>`claude/cross-file-parent.jsonl` | a continuation whose first record's `parentUuid` only exists in the other file — the link is cross-file, not in-file |
| `claude/explicit-continuation-reconciliation` | burn | `claude/original-session.jsonl`<br>`claude/explicit-line-relationships.jsonl` | a continuation that states `continuedFromSessionId` on the record itself |
| `claude/fork-reconciliation` | burn | `claude/original-session.jsonl`<br>`claude/fork-branch-a.jsonl`<br>`claude/fork-branch-b.jsonl` | two transcripts share one source session id: a fork, not a continuation |
| `claude/inherited-history-fork` | relayhistory | `claude/aaaaaaaa-0000-4000-8000-00000000000a.jsonl`<br>`claude/cccccccc-0000-4000-8000-00000000000c.jsonl` | a forked transcript named after its own session opens with a copy of its origin's records under the origin's `sessionId` |
| `claude/settings-reference` | burn | `claude/settings/oversized-bash-output-length.json` | burn's Claude settings input that sets the Bash output cap; relayhistory reads no settings file, so it is kept for provenance only |
| `claude/summary-record` | relayhistory | `claude/summary-record.jsonl` | a `type: "summary"` record with a `leafUuid` between two ordinary turns |
| `claude/system-reminder` | relayhistory | `claude/system-reminder.jsonl` | `<system-reminder>` blocks injected into user content, as a block of their own, inline in a string prompt, and alone on an `isMeta` record |
| `claude/hook-and-passthrough` | relayhistory | `claude/hook-and-passthrough.jsonl` | a `<user-prompt-submit-hook>` row flagged `isMeta`, a `<bash-input>` / `<bash-stdout>` pass-through pair, and a bare `isMeta` bookkeeping row between two prompts |
| `claude/sidecar-subagent` | relayhistory | `claude/sidecar-subagent` | a subagent transcript in `<sessionId>/subagents/agent-<id>.jsonl` with its `agent-<id>.meta.json` sidecar, carrying the PARENT's sessionId |
| `claude/nested-sidecars` | burn | `claude/nested-sidecars` | two `subagents/` sidecars whose meta files name no model: `a1` spawned from the main transcript, `a2` spawned by a tool use inside `a1` (`spawnDepth` 2); the spawn results carry `toolUseResult.agentId` on the record |

### `codex`

| Fixture | Origin | Corpus files | Quirk it encodes |
| --- | --- | --- | --- |
| `codex/simple-turn` | burn | `codex/simple-turn.jsonl` | one turn: `session_meta`, `turn_context`, `task_started`, a null `token_count`, a populated one, `task_complete` |
| `codex/multi-turn` | burn | `codex/multi-turn.jsonl` | two turns in one rollout, each with its own cumulative `total_token_usage` |
| `codex/with-tool-call` | burn | `codex/with-tool-call.jsonl` | function calls and their outputs as `response_item` records |
| `codex/with-spawn-agent` | burn | `codex/with-spawn-agent.jsonl` | a `spawn_agent` function call: delegation stated in the tool call, not in session metadata |
| `codex/compaction` | burn | `codex/compaction.jsonl` | a `compacted` record with `replacement_history`, followed by `context_compacted` and a fresh turn |
| `codex/compaction-usage-only` | burn | `codex/compaction-usage-only.jsonl` | burn's `compaction.jsonl` with its session id renamed so it does not collide with this corpus's `compaction.jsonl`, which adds message records: two turns either side of a `compacted` record whose only usage evidence is their cumulative `token_count`s, with no assistant message |
| `codex/session-meta-relationships` | burn | `codex/session-meta-relationships.jsonl` | `sourceSessionId` / `forkSessionId` / `continuedFromSessionId` on a repeated `session_meta` |
| `codex/user-turn-blocks` | burn | `codex/user-turn-blocks.jsonl` | user input arriving as `response_item` message blocks rather than `event_msg` |
| `codex/oversized-shell-output` | burn | `codex/oversized-shell-output.jsonl` | an 80 KB shell function-call output |
| `codex/parent-thread-id` | relayhistory | `codex/parent-thread-id` | a subagent rollout naming its root through `parent_thread_id` plus `thread_source: subagent` |
| `codex/archived-session` | relayhistory | `codex/archived-session` | a rollout under `~/.codex/archived_sessions/`, the second codex discovery root |
| `codex/compressed-rollout` | relayhistory | `codex/compressed-rollout` | the `multi-turn` rollout as Codex stores a finished one, zstd-compressed to `rollout-….jsonl.zst` |
| `codex/counter-regressed` | relayhistory | `codex/counter-regressed.jsonl` | a cached-input counter grows faster than total input, making the cumulative delta unnormalizable |
| `codex/counter-negative` | relayhistory | `codex/counter-negative.jsonl` | a cumulative snapshot contains a negative input counter that must be preserved and refused |
| `codex/counter-fractional` | relayhistory | `codex/counter-fractional.jsonl` | a cumulative snapshot contains a fractional output counter that must be preserved and refused |
| `codex/counter-above-i64` | relayhistory | `codex/counter-above-i64.jsonl` | a valid cumulative counter exceeds `i64::MAX` and must survive parsing as a `u64` |
| `codex/counter-recovers` | relayhistory | `codex/counter-recovers.jsonl` | an unreadable cumulative snapshot is superseded by a later valid snapshot for the same waiting turn |
| `codex/counter-unusable-then-new-turn` | relayhistory | `codex/counter-unusable-then-new-turn.jsonl` | a later advancing delta covers an earlier unreadable snapshot and clears only refusals in that span |
| `codex/reasoning-then-unreadable` | relayhistory | `codex/reasoning-then-unreadable.jsonl` | a reasoning row waits through an unreadable snapshot before a valid delta measures the turn |
| `codex/refusal-across-baseline-reinstall` | relayhistory | `codex/refusal-across-baseline-reinstall.jsonl` | a refusal predating a cumulative-baseline reinstall must not be cleared by a later delta |
| `codex/refusal-overwritten-after-reinstall` | relayhistory | `codex/refusal-overwritten-after-reinstall.jsonl` | two refusals for one turn straddle a baseline reinstall and remain tied to their own generations |
| `codex/resume-baseline-corrupt` | relayhistory | `codex/resume-baseline-corrupt.jsonl` | a resumed rollout starts with an unreadable baseline, so carried-over totals cannot become one request's delta |
| `codex/two-unreadable-turns` | relayhistory | `codex/two-unreadable-turns.jsonl` | two unrecovered turns each retain their own unreadable usage refusal |
| `codex/one-request-three-rows` | relayhistory | `codex/one-request-three-rows.jsonl` | one API call written as reasoning, a tool call and a message is one request, not three |
| `codex/recovered-span-covers-two-turns` | relayhistory | `codex/recovered-span-covers-two-turns.jsonl` | a readable snapshot recovers a span an unreadable one left open, so its delta measures both turns as one request |
| `codex/context-wrapper` | relayhistory | `codex/context-wrapper.jsonl` | an `<environment_context>` wrapper the app injects as a user `response_item` ahead of the human's mirrored turn |
| `codex/two-requests-one-turn` | relayhistory | `codex/two-requests-one-turn.jsonl` | a tool loop makes two API calls inside one turn_id, so the turn is not the request |
| `codex/fork-human` | relayhistory | `codex/fork-human/parent.jsonl`, `codex/fork-human/child.jsonl` | a human fork (`forked_from_id`, `thread_source: user`) whose rollout replays the parent's `session_meta`, both turns and their cumulative `token_count` before its own turn |
| `codex/fork-paginated` | relayhistory | `codex/fork-paginated/parent.jsonl`, `codex/fork-paginated/child.jsonl` | a Codex 0.144 human fork (`history_mode: paginated`) whose rollout copies both parent turns and their cumulative `token_count` straight after its own `session_meta`, without the parent's |
| `codex/fork-subagent` | relayhistory | `codex/fork-subagent/root.jsonl`, `codex/fork-subagent/subagent.jsonl` | a spawned subagent naming its parent in `source.subagent.thread_spawn.parent_thread_id`, replaying the parent's open turn (with a tool call) and starting its own turn in the thread id's own millisecond |
| `codex/subagent-unpaginated` | relayhistory | `codex/subagent-unpaginated/root.jsonl`, `codex/subagent-unpaginated/subagent.jsonl` | a Codex 0.95 subagent spawned without fork mode (`source.subagent.thread_spawn.parent_thread_id`, no `history_mode`): it copies no parent history, persists no `task_started`, and its `turn_context` carries no `turn_id`, so nothing orders its own turn against the spawn |
| `codex/guardian-review` | relayhistory | `codex/guardian-review/parent.jsonl`, `codex/guardian-review/guardian.jsonl` | a Codex 0.150+ `thread_source: guardian_review` rollout with `parent_thread_id` that opens on a `compaction` item rather than a replay |
| `codex/sqlite-pruned-all-items` | relayhistory | `codex/sqlite/pruned-all-items-{state,history}.sql` | A pruned paginated rollout leaves every native item type, a failed command and a turn error in paired SQLite stores. |
| `codex/sqlite-rollout-primary` | relayhistory | `codex/sqlite/rollout-primary-{state,history}.sql`, `codex/sqlite/rollout-rollout-primary.jsonl` | A complete rollout is primary even when SQLite contains conflicting text for the same thread. |
| `codex/sqlite-truncated-rollout` | relayhistory | `codex/sqlite/truncated-rollout-{state,history}.sql`, `codex/sqlite/rollout-truncated-rollout.jsonl` | A truncated rollout overlaps one native user item with SQLite, which supplies the missing assistant item once. |
| `codex/sqlite-legacy-no-items` | relayhistory | `codex/sqlite/legacy-no-items-{state,history}.sql` | A legacy thread has no paginated items and is excluded from SQLite fallback. |
| `codex/sqlite-subagent-edge` | relayhistory | `codex/sqlite/subagent-edge-{state,history}.sql` | A child thread names its parent in source JSON and thread_spawn_edges while remaining outside the root catalog. |
| `codex/sqlite-archived-thread` | relayhistory | `codex/sqlite/archived-thread-{state,history}.sql` | An archived paginated thread with no rollout still appears in the catalog and ledger. |

### `cursor`

| Fixture | Origin | Corpus files | Quirk it encodes |
| --- | --- | --- | --- |
| `cursor/prompt-transcript` | relayhistory | `cursor/prompt-transcript` | `agent-transcripts/<id>/<id>.jsonl` with string, block-array and `<user_query>`-wrapped prompts, assistant text, a tool_use and a tool_result; the provider records no timestamps |
| `cursor/subagent-transcript` | relayhistory | `cursor/subagent-transcript` | a subagent transcript at `agent-transcripts/<parent>/subagents/<child>.jsonl` beside its parent's; the child is its own session under its file stem, linked to the parent by its location because neither file names the other |
| `cursor/chat-store-only` | relayhistory | `cursor/chat-store/store-only.sql` | a chat Cursor kept only in its own chat store, `~/.cursor/chats/<workspace>/<id>/store.db`, with no agent transcript: content-addressed message blobs listed by a protobuf root, a system prompt and `<user_info>` preamble the transcript would omit, `reasoning`, tool calls with ids and their tool results |
| `cursor/observed-3-13-25` | relayhistory | `cursor/observed-3.13.25.jsonl` | the reported Cursor IDE 3.13.25 record shape: id-less `tool_use`, a `turn_ended` marker and `<timestamp>`/`<user_query>` framing; staged by the ai-hist cursor parser tests rather than by this harness |
| `cursor/legacy-string-content` | relayhistory | `cursor/legacy-string-content.jsonl` | the older row shape, `message.content` as a bare string with no framing; staged by the ai-hist cursor parser tests rather than by this harness |
| `cursor/extended-unverified` | relayhistory | `cursor/extended-unverified.jsonl` | an **unverified** build that also writes `message.model`, `message.usage`, `thinking` blocks, `tool_use` ids and `tool_result` blocks; it proves the parser records them when present, not that Cursor writes them |

### `grok`

| Fixture | Origin | Corpus files | Quirk it encodes |
| --- | --- | --- | --- |
| `grok/full-session` | relayhistory | `grok/full-session` | older Claude-shaped grok directory: per-record timestamps, `tool_use` blocks in `content`, `updates.jsonl` as `file_changed` rows, plus `prompt_context.json`, `signals.json` and `subagents/` |
| `grok/events-session` | relayhistory | `grok/events-session` | documented Grok Build layout: `chat_history.jsonl` with `tool_calls[]`, ACP `updates.jsonl` with real `agentTimestampMs` times, `compaction_checkpoints/`, `subagents/`, `signals.json` and `prompt_context.json` |
| `grok/unified-usage` | relayhistory | `grok/unified-usage` | two Grok Build sessions under one Grok home: one covered by the process-wide `logs/unified.jsonl` per-inference usage log (a repeated `eventId`, a pid-scoped model, top-level counters, an exact duplicate row, a row with no session and one for an unindexed session), one not covered and with no `summary.json`, so its model and start time come from `events.jsonl` |

### `muse`

| Fixture | Origin | Corpus files | Quirk it encodes |
| --- | --- | --- | --- |
| `muse/cli-capture` | sessionmigrate | `muse/cli-capture` | a transcript the real `muse` CLI (0.2.1) wrote, trimmed to its conversation, tool and lifecycle records: three runs across two resumes, `read_file` calls with one failed outcome, per-step `model_completed` usage, and mirrored reminder task records |
| `muse/tools-session` | relayhistory | `muse/tools-session` | authored from the documented shape: a permission frame before the metadata, encrypted and readable reasoning, `edit_file`/`write_file` edits, a `bash` result that exits 101, a mirrored subagent task stream, a mid-session model switch, and `subagent/` logs — a worker with its own nested child, and a reminder — linked as delegated children rather than catalogued as sessions |

### `opencode`

| Fixture | Origin | Corpus files | Quirk it encodes |
| --- | --- | --- | --- |
| `opencode/sqlite-store` | relayhistory | `opencode/sqlite-store.sql` | the current SQLite store: two sessions (one a child through `parent_id`), text/tool/step-finish parts, provider+model and token payloads on the assistant messages |
| `opencode/legacy-json-simple` | burn | `opencode/legacy-json-simple` | legacy `storage/{session,message,part}` JSON layout: one session, three parts |
| `opencode/legacy-json-multi-turn` | burn | `opencode/legacy-json-multi-turn` | legacy layout with a `ses_child` session carrying `parentID` |
| `opencode/legacy-json-with-tool` | burn | `opencode/legacy-json-with-tool` | legacy layout with a `tool` part and its completed state |
| `opencode/legacy-json-with-compaction` | burn | `opencode/legacy-json-with-compaction` | legacy layout with a summarized/compacted message |
| `opencode/legacy-json-user-turn-blocks` | burn | `opencode/legacy-json-user-turn-blocks` | legacy layout with several tool parts of different sizes, one errored |

### `devin`

| Fixture | Origin | Corpus files | Quirk it encodes |
| --- | --- | --- | --- |
| `devin/sqlite-store` | relayhistory | `devin/sqlite-store.sql`<br>`devin/transcripts/fixture-devin-session.json` | the SQLite store: epoch-second timestamps, `chat_message` JSON per node, ACP `tool_call_state` with a completed read and a failed edit, a `summarized_from` node marker and a transcript `agent` envelope |
| `devin/malformed-and-hidden` | relayhistory | `devin/malformed-and-hidden.sql` | a `chat_message` that is not JSON is skipped per record, an in-progress tool call stays `running`, an orphan `tool_call_state` row is still indexed, and `hidden` sessions are excluded entirely |

<!-- BEGIN GENERATED PROVIDER FIXTURES -->
## Added provider fixtures

| Fixture | Recorded behavior |
| --- | --- |
| claude/simple-turn | one user turn and one complete assistant turn with full usage, preceded by a `permission-mode` control record |
| claude/multi-block-turn | four assistant records share one `message.id` and one `requestId`; only the first carries the usage payload |
| claude/multi-block-turn-no-request-id | assistant records omit `requestId` but share one `message.id`, which is the fallback request identity |
| claude/padded-request-id | two request ids differ only by surrounding whitespace and must remain distinct grouping keys |
| claude/multi-record-request | two assistant records copy one request's usage, which prompt attribution must charge exactly once |
| claude/multi-record-bad-copy | one request has a readable usage copy and an unreadable sibling, so its measurement is disputed |
| claude/multi-record-broken-sibling | one request record has broken ancestry while a sibling establishes both ownership and usage |
| claude/interleaved-turns | two assistant messages interleave their blocks instead of arriving contiguously |
| claude/incomplete-then-complete | a complete assistant message is followed by an in-progress one (`stop_reason: null`) |
| claude/files-touched | two Read tool uses and a Grep in one assistant message — three calls, no file mutated |
| claude/retry-loop | the same Bash command is retried four times, every attempt returning `is_error: true` |
| claude/consecutive-failures | three different tools fail back to back, each with its own errored tool_result |
| claude/edit-revert | an Edit is applied and then reverted; tool_results carry pre/post file hashes |
| claude/missing-output-tokens | usage carries `input_tokens` only — `output_tokens` is absent, which is not the same as zero |
| claude/user-turn-blocks | user records carrying tool_result blocks of very different sizes, one of them errored |
| claude/compact-boundary | a `system` record with `subtype: compact_boundary` splits the transcript |
| claude/sidechain-turn | every record is `isSidechain: true` in a primary `<session>.jsonl` — inline Task traffic, still its session's transcript |
| claude/sidechain-leading-then-main | sidechain records precede the first main-chain record in the same file |
| claude/nested-subagent | a subagent spawns a subagent, in one file, joined by `agentId` |
| claude/system-subagent-notification | a `system`/`subagent_completed` record reports a child session id the transcript never contains |
| claude/task-notification | Task tool notifications arrive as their own records |
| claude/slash-command-triad | a slash command expands into a `<command-name>`/`<command-message>`/`<command-args>` triad of user records |
| claude/replacement-meta | edit metadata only reaches the log on the tool_result, not on the tool_use |
| claude/oversized-bash-output | an 80 KB Bash tool_result — the byte size is the fact, and no record is pretty-printed |
| claude/resume-marker | the first user record is a `/resume <sessionId>` marker naming the prior session |
| claude/parent-chain-out-of-order | records arrive out of `parentUuid` order, so turn grouping cannot rely on file order |
| claude/parent-chain-interrupt-resume | an interrupted turn is resumed, and both halves hang off the same parent record |
| claude/original-session | the root transcript that the fork and continuation fixtures point back at |
| claude/cross-file-parent-reconciliation | a continuation whose first record's `parentUuid` only exists in the other file — the link is cross-file, not in-file |
| claude/explicit-continuation-reconciliation | a continuation that states `continuedFromSessionId` on the record itself |
| claude/fork-reconciliation | two transcripts share one source session id: a fork, not a continuation |
| claude/inherited-history-fork | a forked transcript named after its own session opens with a copy of its origin's records under the origin's `sessionId` |
| claude/settings-reference | burn's Claude settings input that sets the Bash output cap; relayhistory reads no settings file, so it is kept for provenance only |
| claude/summary-record | a `type: "summary"` record with a `leafUuid` between two ordinary turns |
| claude/system-reminder | `<system-reminder>` blocks injected into user content, as a block of their own, inline in a string prompt, and alone on an `isMeta` record |
| claude/hook-and-passthrough | a `<user-prompt-submit-hook>` row flagged `isMeta`, a `<bash-input>` / `<bash-stdout>` pass-through pair, and a bare `isMeta` bookkeeping row between two prompts |
| claude/sidecar-subagent | a subagent transcript in `<sessionId>/subagents/agent-<id>.jsonl` with its `agent-<id>.meta.json` sidecar, carrying the PARENT's sessionId |
| claude/nested-sidecars | two `subagents/` sidecars whose meta files name no model: `a1` spawned from the main transcript, `a2` spawned by a tool use inside `a1` (`spawnDepth` 2); the spawn results carry `toolUseResult.agentId` on the record |
| codex/simple-turn | one turn: `session_meta`, `turn_context`, `task_started`, a null `token_count`, a populated one, `task_complete` |
| codex/multi-turn | two turns in one rollout, each with its own cumulative `total_token_usage` |
| codex/with-tool-call | function calls and their outputs as `response_item` records |
| codex/with-spawn-agent | a `spawn_agent` function call: delegation stated in the tool call, not in session metadata |
| codex/compaction | a `compacted` record with `replacement_history`, followed by `context_compacted` and a fresh turn |
| codex/compaction-usage-only | burn's `compaction.jsonl` with its session id renamed so it does not collide with this corpus's `compaction.jsonl`, which adds message records: two turns either side of a `compacted` record whose only usage evidence is their cumulative `token_count`s, with no assistant message |
| codex/session-meta-relationships | `sourceSessionId` / `forkSessionId` / `continuedFromSessionId` on a repeated `session_meta` |
| codex/user-turn-blocks | user input arriving as `response_item` message blocks rather than `event_msg` |
| codex/oversized-shell-output | an 80 KB shell function-call output |
| codex/parent-thread-id | a subagent rollout naming its root through `parent_thread_id` plus `thread_source: subagent` |
| codex/archived-session | a rollout under `~/.codex/archived_sessions/`, the second codex discovery root |
| codex/compressed-rollout | the `multi-turn` rollout as Codex stores a finished one, zstd-compressed to `rollout-….jsonl.zst` |
| codex/counter-regressed | a cached-input counter grows faster than total input, making the cumulative delta unnormalizable |
| codex/counter-negative | a cumulative snapshot contains a negative input counter that must be preserved and refused |
| codex/counter-fractional | a cumulative snapshot contains a fractional output counter that must be preserved and refused |
| codex/counter-above-i64 | a valid cumulative counter exceeds `i64::MAX` and must survive parsing as a `u64` |
| codex/counter-recovers | an unreadable cumulative snapshot is superseded by a later valid snapshot for the same waiting turn |
| codex/counter-unusable-then-new-turn | a later advancing delta covers an earlier unreadable snapshot and clears only refusals in that span |
| codex/reasoning-then-unreadable | a reasoning row waits through an unreadable snapshot before a valid delta measures the turn |
| codex/refusal-across-baseline-reinstall | a refusal predating a cumulative-baseline reinstall must not be cleared by a later delta |
| codex/refusal-overwritten-after-reinstall | two refusals for one turn straddle a baseline reinstall and remain tied to their own generations |
| codex/resume-baseline-corrupt | a resumed rollout starts with an unreadable baseline, so carried-over totals cannot become one request's delta |
| codex/two-unreadable-turns | two unrecovered turns each retain their own unreadable usage refusal |
| codex/one-request-three-rows | one API call written as reasoning, a tool call and a message is one request, not three |
| codex/recovered-span-covers-two-turns | a readable snapshot recovers a span an unreadable one left open, so its delta measures both turns as one request |
| codex/context-wrapper | an `<environment_context>` wrapper the app injects as a user `response_item` ahead of the human's mirrored turn |
| codex/two-requests-one-turn | a tool loop makes two API calls inside one turn_id, so the turn is not the request |
| codex/fork-human | a human fork (`forked_from_id`, `thread_source: user`) whose rollout replays the parent's `session_meta`, both turns and their cumulative `token_count` before its own turn |
| codex/fork-paginated | a Codex 0.144 human fork (`history_mode: paginated`) whose rollout copies both parent turns and their cumulative `token_count` straight after its own `session_meta`, without the parent's |
| codex/fork-subagent | a spawned subagent naming its parent in `source.subagent.thread_spawn.parent_thread_id`, replaying the parent's open turn (with a tool call) and starting its own turn in the thread id's own millisecond |
| codex/subagent-unpaginated | a Codex 0.95 subagent spawned without fork mode (`source.subagent.thread_spawn.parent_thread_id`, no `history_mode`): it copies no parent history, persists no `task_started`, and its `turn_context` carries no `turn_id`, so nothing orders its own turn against the spawn |
| codex/guardian-review | a Codex 0.150+ `thread_source: guardian_review` rollout with `parent_thread_id` that opens on a `compaction` item rather than a replay |
| codex/sqlite-pruned-all-items | A pruned paginated rollout leaves every native item type, a failed command and a turn error in paired SQLite stores. |
| codex/sqlite-rollout-primary | A complete rollout is primary even when SQLite contains conflicting text for the same thread. |
| codex/sqlite-truncated-rollout | A truncated rollout overlaps one native user item with SQLite, which supplies the missing assistant item once. |
| codex/sqlite-legacy-no-items | A legacy thread has no paginated items and is excluded from SQLite fallback. |
| codex/sqlite-subagent-edge | A child thread names its parent in source JSON and thread_spawn_edges while remaining outside the root catalog. |
| codex/sqlite-archived-thread | An archived paginated thread with no rollout still appears in the catalog and ledger. |
| cursor/prompt-transcript | `agent-transcripts/<id>/<id>.jsonl` with string, block-array and `<user_query>`-wrapped prompts, assistant text, a tool_use and a tool_result; the provider records no timestamps |
| cursor/subagent-transcript | a subagent transcript at `agent-transcripts/<parent>/subagents/<child>.jsonl` beside its parent's; the child is its own session under its file stem, linked to the parent by its location because neither file names the other |
| cursor/chat-store-only | a chat Cursor kept only in its own chat store, `~/.cursor/chats/<workspace>/<id>/store.db`, with no agent transcript: content-addressed message blobs listed by a protobuf root, a system prompt and `<user_info>` preamble the transcript would omit, `reasoning`, tool calls with ids and their tool results |
| cursor/observed-3-13-25 | the reported Cursor IDE 3.13.25 record shape: id-less `tool_use`, a `turn_ended` marker and `<timestamp>`/`<user_query>` framing; staged by the ai-hist cursor parser tests rather than by this harness |
| cursor/legacy-string-content | the older row shape, `message.content` as a bare string with no framing; staged by the ai-hist cursor parser tests rather than by this harness |
| cursor/extended-unverified | an **unverified** build that also writes `message.model`, `message.usage`, `thinking` blocks, `tool_use` ids and `tool_result` blocks; it proves the parser records them when present, not that Cursor writes them |
| grok/full-session | older Claude-shaped grok directory: per-record timestamps, `tool_use` blocks in `content`, `updates.jsonl` as `file_changed` rows, plus `prompt_context.json`, `signals.json` and `subagents/` |
| grok/events-session | documented Grok Build layout: `chat_history.jsonl` with `tool_calls[]`, ACP `updates.jsonl` with real `agentTimestampMs` times, `compaction_checkpoints/`, `subagents/`, `signals.json` and `prompt_context.json` |
| grok/unified-usage | two Grok Build sessions under one Grok home: one covered by the process-wide `logs/unified.jsonl` per-inference usage log (a repeated `eventId`, a pid-scoped model, top-level counters, an exact duplicate row, a row with no session and one for an unindexed session), one not covered and with no `summary.json`, so its model and start time come from `events.jsonl` |
| opencode/sqlite-store | the current SQLite store: two sessions (one a child through `parent_id`), text/tool/step-finish parts, provider+model and token payloads on the assistant messages |
| opencode/legacy-json-simple | legacy `storage/{session,message,part}` JSON layout: one session, three parts |
| opencode/legacy-json-multi-turn | legacy layout with a `ses_child` session carrying `parentID` |
| opencode/legacy-json-with-tool | legacy layout with a `tool` part and its completed state |
| opencode/legacy-json-with-compaction | legacy layout with a summarized/compacted message |
| opencode/legacy-json-user-turn-blocks | legacy layout with several tool parts of different sizes, one errored |
| muse/cli-capture | a transcript the real `muse` CLI (0.2.1) wrote, trimmed to its conversation, tool and lifecycle records: three runs across two resumes, `read_file` calls with one failed outcome, per-step `model_completed` usage, and mirrored reminder task records |
| muse/tools-session | authored from the documented shape: a permission frame before the metadata, encrypted and readable reasoning, `edit_file`/`write_file` edits, a `bash` result that exits 101, a mirrored subagent task stream, a mid-session model switch, and `subagent/` logs — a worker with its own nested child, and a reminder — linked as delegated children rather than catalogued as sessions |
| devin/sqlite-store | the SQLite store: epoch-second timestamps, `chat_message` JSON per node, ACP `tool_call_state` with a completed read and a failed edit, a `summarized_from` node marker and a transcript `agent` envelope |
| devin/malformed-and-hidden | a `chat_message` that is not JSON is skipped per record, an in-progress tool call stays `running`, an orphan `tool_call_state` row is still indexed, and `hidden` sessions are excluded entirely |
| pi/writer-v3 | Pi 1.1.0 SessionManager v3 synthetic persistence capture: custom IDs, forkFrom parentSession, full branched history, tools/results, assistant usage, standalone usage and compaction markers; upstream getEntries oracle. |
| hermes/schema31 | Pinned Hermes schema 31 writer, arbitrary native IDs, resumed messages, tool calls/results, compression child and archived rows; no per-request usage inferred. |
| hermes/official-export | SessionDB.export_session(include_inactive=True) independent oracle from pinned writer. |
| hermes/schema32 | Pinned Hermes schema 32 writer with additive runtime and transcript revision columns; same native messages, tools, archived rows and compression child as schema 31. |
| hermes/official-export-schema32 | Schema 32 SessionDB.export_session(include_inactive=True) oracle from the pinned upstream writer. |
| omp/title-v3 | Authored synthetic OMP18.9.2 title-slot JSONL verified against pinned official parseSessionContent; partial assistant usage, image blob reference retained as marker, actual tool IDs. |
| omp/writer-v3 | OMP18.9.2 checksum-pinned real SessionManager writer capture: user/assistant/tool, title change, reopen/resume; independently read with getEntries and loadSessionMessagesReadOnly. Random IDs and wall clock sanitized consistently. |
| antigravity/ordinary | Official SDK 0.1.22 native harness transcript writer and independent restart reader; ordinary synthetic conversation, complete and compact projections. SDK capture only, not an App or CLI writer capture. |
| antigravity/tool | Official SDK 0.1.22 native harness transcript writer and independent restart reader; tool synthetic conversation, complete and compact projections. SDK capture only, not an App or CLI writer capture. |
| antigravity/resumed | Official SDK 0.1.22 native harness transcript writer and independent restart reader; resumed synthetic conversation, complete and compact projections. SDK capture only, not an App or CLI writer capture. |
| antigravity/literal-tags | Official SDK 0.1.22 native harness transcript writer and independent restart reader; literal-tags synthetic conversation, complete and compact projections. SDK capture only, not an App or CLI writer capture. |
| antigravity/long | Official SDK 0.1.22 native harness transcript writer and independent restart reader; long synthetic conversation, complete and compact projections. SDK capture only, not an App or CLI writer capture. |
| antigravity/official-reader | Independent official SDK restart-reader normalized text oracle for all five native captures; reader step numbering differs from transcript. |
| copilot/official-importer | Copilot CLI 1.0.95 official offline importer writing a native session-state journal: session.start v1 header, native event/message UUIDs with parentId chain, one read tool joined start-to-complete by toolCallId; no model or usage recorded, and the workspace.yaml sidecar is not read. |
| copilot/official-reader | Copilot CLI 1.0.95 session.getMessages after a separate headless resume: an independent reader oracle that matches the imported journal record for record, plus one in-memory session.resume event the journal never persisted. |
| copilot/cli-usage | authored from the persisted shape of Copilot CLI 1.0.86 journals with synthetic values: per-message model, reasoningText and outputTokens, a failed bash tool, a mid-session model change, an explore subagent whose messages carry parentToolCallId and reuse the main agent's bash_1 call ID, a usage checkpoint, and two cumulative session.shutdown modelMetrics totals across a resume. |
| copilot/vscode-harness | VS Code 1.144.0 Copilot harness / bundled Copilot Chat 0.72.0 runtime 1.0.103 native v1 journal excerpt from a disposable live editor chat: native message IDs, rename_chat and view tools/results, auto-selected model and raw session.usage_record/checkpoint markers; no per-message outputTokens. Paths and session ID sanitized; host prompts, hook envelopes and telemetry omitted. |
| copilot/desktop-harness | GitHub Copilot desktop 1.4.2 SDK runtime 1.0.106 native v1 journal excerpt from a disposable live macOS chat: message and turn IDs, tool request/start and failed MCP initialization completion. Identifiers, timestamps, paths, prompts, arguments and outputs sanitized; opaque reasoning, hooks, telemetry and usage omitted. No outbound MCP success claimed. |
| qwen-code/ordinary | Pinned Qwen Code 0.25.3 ChatRecordingService with real writer lease, synthetic data; independent native UUID-chain reader oracle. |
| qwen-code/tool | Pinned Qwen Code 0.25.3 ChatRecordingService with real writer lease, synthetic data; independent native UUID-chain reader oracle. |
| qwen-code/resumed | Pinned Qwen Code 0.25.3 ChatRecordingService with real writer lease, synthetic data; independent native UUID-chain reader oracle. |
| qwen-code/rewind | Pinned Qwen Code 0.25.3 ChatRecordingService with real writer lease, synthetic data; independent native UUID-chain reader oracle. |
| qwen-code/metadata | Pinned Qwen Code 0.25.3 ChatRecordingService with real writer lease, synthetic data; independent native UUID-chain reader oracle. |
| qwen-code/same-time | Pinned Qwen Code 0.25.3 ChatRecordingService with real writer lease, synthetic data; independent native UUID-chain reader oracle. |
| qwen-code/official-reader | Pinned independent prepareTranscriptRecords replay for all six native recorder captures. |
| qwen-code/derived-reader | Explicitly derived UUID fragment and trailing artifact mutation of native captures replayed through the independent pinned upstream reader, not an actual writer case. |
| kimi/ordinary | Kimi Code 2.2.0 native protocol 1.5 writer, localhost model fixture, independently restored by pinned official foldWireRecords; ordinary case. |
| kimi/tool | Kimi Code 2.2.0 native protocol 1.5 writer, localhost model fixture, independently restored by pinned official foldWireRecords; tool case. |
| kimi/resumed | Kimi Code 2.2.0 native protocol 1.5 writer, localhost model fixture, independently restored by pinned official foldWireRecords; resumed case. |
| kimi/subagent | Kimi Code 2.2.0 native protocol 1.5 writer, localhost model fixture, independently restored by pinned official foldWireRecords; subagent case. |
| kimi/rewound | Native 2.2 binary journal plus pinned official buildUndoSwitchRecords writer constructor; official flattenChain+fold confirms prior messages are retired. |
| kimi/official-reader | Pinned official source restart replay oracle, independent of RelayHistory. |
| cline/native | Pinned Cline core version-1 messages artifact; native golden ordinary, reasoning, tool, and final text. Synthetic rewrite/resume snapshots exercise stable message IDs. |
| codebuddy/ordinary | Official @tencent-ai/codebuddy-code 2.171.0 CLI writer with isolated localhost model and independent native historical deserializer: ordinary. |
| codebuddy/resumed | Official @tencent-ai/codebuddy-code 2.171.0 CLI writer with isolated localhost model and independent native historical deserializer: resumed. |
| codebuddy/tool | Official @tencent-ai/codebuddy-code 2.171.0 CLI writer with isolated localhost model and independent native historical deserializer: tool. |
| codebuddy/spill | Official @tencent-ai/codebuddy-code 2.171.0 CLI writer with isolated localhost model and independent native historical deserializer: spill. |
| codebuddy/error | Official Tencent CLI 2.171.0 against isolated localhost model, actual native Read file-size error and independent native historical reader. |
| codebuddy/fork | Published native LocalJsonlSessionStore 2.171.0 offline recorder and fresh high-level historical replay reader; fork control. Not a CLI model-loop capture. |
| codebuddy/pending-rewind | Published native LocalJsonlSessionStore 2.171.0 offline recorder and fresh high-level historical replay reader; pending-rewind control. Not a CLI model-loop capture. |
| codebuddy/compact | Published native LocalJsonlSessionStore 2.171.0 offline recorder and fresh high-level historical replay reader; compact control. Not a CLI model-loop capture. |
| codebuddy/reasoning | Published native LocalJsonlSessionStore 2.171.0 offline recorder and fresh high-level historical reader replay; reasoning. Not a CLI model-loop capture. |
| codebuddy/fragments | Published native LocalJsonlSessionStore 2.171.0 offline recorder and fresh high-level historical reader replay; fragments. Not a CLI model-loop capture. |
| codebuddy/metadata | Published native LocalJsonlSessionStore 2.171.0 offline recorder and fresh high-level historical reader replay; metadata. Not a CLI model-loop capture. |
| codebuddy/string-content | Published native LocalJsonlSessionStore 2.171.0 offline recorder and fresh high-level historical reader replay; string-content. Not a CLI model-loop capture. |
| codebuddy/official-reader | Fresh-process native SessionStoreImpl historical reader oracle for all five CLI captures, plus high-level historical replay for the seven recorder controls. |
| cortex/native | Official Cortex Code CLI 1.2.18 native writer merged, flat, rewritten, zero-byte empty sidecar and untimed sessions; raw native restart-reader oracles for IDs, order and content. |
| deepagents/dcode-checkpoints | Pinned dcode 0.1.88 writer and current SDK DeltaChannel: 171 checkpoints crossing snapshot frequency 50, pending writes, native tool IDs, same-ID revision/removal, and Overwrite compaction. |
| deepagents/native-oracles | Fresh-process bundled inspector transcript exports and the fully synthetic native capture recipe. |
| droid/v2-synthetic | Synthetic v2 JSONL and settings sidecar based on Droid 0.148.1 observed persistence shape and SDK 0.10.0 discovery; not a successful authenticated writer capture. Native IDs, thinking, tools, mixed human/tool results, unknown blocks and cumulative usage markers. |
| droid/v2-native-startup | Sanitized native Droid 0.148.1 session_start and settings written by an owned readonly exec on 2026-11-07. Inference failed authentication before any message or tool; metadata-only persistence is verified, authenticated message/reader round trip remains unverified. |
| droid/v2-native-writer | Sanitized owned native capture: task-private official Droid 1.6.0 resumed a 0.148.1 metadata-only session and completed an authenticated Claude Opus 4.8 turn on 2026-11-07. Native v2 messages, IDs/parent links, hook rows, llm_only startup reminders and turn outcome are preserved; paths, identities, context, commands and harmless prompt/reply text are replaced. Tool and second-turn append coverage remain synthetic. |
| droid/v2-native-read | Owned authenticated Droid 1.6.0 capture from 2026-11-07, first completed turn: real Read success and an explicit missing-file error. Native message/tool identities are mapped consistently and owned verification paths are replaced; harmless prompt, reply and tool-result text are retained. Unrelated provider startup context and hook execution records are omitted (covered separately by v2-native-writer). No synthetic tool outcome and no MCP or hosted-upload claim. |
| droid/v2-native-resume | Owned authenticated Droid 1.6.0 capture from 2026-11-07, second same-session turn: a distinct Read call, retained first-turn records and a resumed assistant reply. Native message/tool identities are mapped consistently and owned verification paths are replaced; harmless prompt, reply and tool-result text are retained. Unrelated provider startup context and hook execution records are omitted (covered separately by v2-native-writer). No synthetic tool outcome and no MCP or hosted-upload claim. |
| goose/schema17 | Goose 1.56.0 native schema-17 writer: ordinary and tool turns, then appended turns after process restart. |
| goose/before-resume | Same native writer before process restart; four messages including matching tool request and response IDs. |
| goose/schema17-official-export | Independent SessionManager::get_session/export_session read in a fresh process after resume. |
| goose/before-resume-official-export | Independent SessionManager::get_session/export_session read in a fresh process before resume. |
| goose/rewritten | Native replace_conversation deletes and reinserts rows with the same message IDs, removes the tool result, and changes the final text. |
| goose/rewritten-official-export | Independent get_session/export_session read in a fresh process after native conversation replacement. |
| goose/native-capture-source | The exact synthetic harness and capture instructions run against the pinned Goose API. |
| junie/native | Pinned Junie CLI 3110.7 SessionStore native writer capture across separate JVM processes; third-process official reader oracle, two prompts, A2UX assistant blocks, repeated tool step and parent-side subagent notice. |
| junie/official-reader | Third-process SessionStore.readStoredEventsFromFile oracle from the pinned released jar, independent of RelayHistory. |
| kilo/sqlite-7-8-15 | Kilo CLI 7.8.15 native import writer: user, assistant, completed tool, and resumed turns after process restart. |
| kilo/before-resume | Same native writer before resumed turns are imported in a separate process. |
| kilo/before-resume-official-export | Independent Kilo export after first native writer process exited. |
| kilo/after-resume-official-export | Independent Kilo export after append in another native writer process. |
| kilo/native-capture-inputs | Synthetic native import inputs and capture procedure, no account, paid model, or private history. |
| mistral-vibe/unified-3-0-1 | Pinned v1 minor 9 chunked projection with native CURRENT/manifest digests, tool effect, and chained journal delta; synthetic entries survive a separate-process reader. |
| qoder/global-cli | Official global Qoder CLI npm 1.1.75 TranscriptStore native writer; ordinary, tool, resumed, and same-millisecond synthetic sessions with released Repository historical restart-reader oracle. |
| vtcode/basic | Synthetic VT Code 0.180.2 native-writer canonical schema-0.18.0 journal, independently reopened through visit_snapshot: two user turns, assistant items, actual tool IDs, per-turn usage, compaction control and thread aggregate. |
| grok-bot/replicas | Synthetic complete and truncated transcript tails in two account slots, roster titles, widget response, cloud-agent round trip, and voice turns. |
| openclaw/agent24 | OpenClaw 2026.10.4 writer, agent schema 24, deterministic clock/UUIDs: Pi v4 entries in transcript_events incl. one writer-compressed zstd row, session keys as conversation identity, main and Telegram keys, thinking/tool calls/results with isError, per-message usage, zero-usage delivery mirror, shared-mode heartbeat polls (marker and legacy prompt) with quiet acknowledgements. |
| openclaw/agent24-ops | Second agent database from the same writer run: relay DM key under a non-main agent ID, and an isolated cron job whose two runs are two windows of one session key. |
| openclaw/agent19 | OpenClaw 2026.8.1 writer, agent schema 19 (2026.8.1-2026.9.4): the first database layout, plain-JSON transcript_events without zstd columns and no cold-archive table; same synthetic sessions as agent24. |
| openclaw/agent21 | OpenClaw 2026.9.5 writer, agent schema 21: cold-archive table added, transcript rows still plain JSON. |
| openclaw/agent23 | OpenClaw 2026.9.6 writer, agent schema 23: writer-compressed zstd rows, the transcript layout schema 24 keeps. |
| openclaw/legacy-jsonl | OpenClaw 2026.7.35 writer, the pre-database store: per-agent `sessions/sessions.json` index (label, chat type, channel, model, absolute `sessionFile`) beside Pi v3 JSONL transcripts, for main and ops agents; same synthetic turns as agent24. |
| claude-cowork/local | Synthetic desktop manifest with distinct local and CLI IDs, account fields and control records. |
| aside/bayside-v1 | Synthetic Aside 2.26 bayside.sqlite (native DDL, synthetic rows): session metadata and site-skill custom events, a user input, tool call/result with usage, turn lifecycle, a deleted tombstone task and a message-less child stream. |
<!-- END GENERATED PROVIDER FIXTURES -->
