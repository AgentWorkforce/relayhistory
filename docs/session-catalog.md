# Session Catalog — shallow coding-agent session discovery

**Answer "which coding-agent sessions have been found, newest first?" in
milliseconds, without indexing a single transcript.**

`ai-hist sync` builds the deep index: every message, tool call, file edit and
full-text row. That is the right thing for search, and the wrong thing for a
session picker — it reads every transcript end to end. The **session catalog**
is the shallow half: it enumerates provider sessions cheaply, extracts only the
metadata needed to *identify* a session, and caches the result in the `sessions`
table so SDK listings need no provider I/O.

Before listing local history, the npm CLI checks for indexed local prompts. Without them,
`--local` and `--all` can [bootstrap local history](getting-started.md#discovery-listing-and-sync).
Pass `--no-bootstrap` to skip indexing. A local-only query can then report an
unbuilt index. Use `--all --no-bootstrap` to list even a shallow-only catalog.

The two layers coexist. Discovery never blocks or downgrades a full sync, and a
fully indexed session keeps its richer state when discovery re-reads it.

The catalog is one ledger, not separate local and remote catalogs. A session
may have a `local` presence, a `remote` presence, or both. Its presences are
stored in `session_presences`, while callers still receive one session row.
Collection commands select a location with exactly one of `--local`,
`--remote`, or `--all`; omitting a scope flag means `--local`. `--all` is the
deduplicated union, so the same `(source, session_id)` is never returned twice
just because it has both presences. Combining scope flags is an invalid
argument; provider `--source` filters remain orthogonal to location scope.

---

## The two operations

After those two catalog operations, targeted hydration acquires the richest
available evidence for one selected identity:

```ts
const sessions = await listSessionCatalog({ limit: 100 });
await hydrateSession({ source: sessions[0].source, sessionId: sessions[0].sessionId });
```

Hydration requires the catalog row and never invokes discovery or global sync.
It upgrades `discoveryState` to `full` when the acquisition it was asked for
was indexed through its recorded source stamp. `full` is therefore a statement
about discovery being complete for that request, not that a live coding
session has ended, and not that every evidence kind exists: kinds the request
never acquired -- including ones declined by an option such as
`includeRelated: false` -- are described by `coverage` and `capability` below,
which is where a consumer looks to find out what was left out. A remote
connector that could not return its evidence at all stays `shallow` and reports
its capability explicitly. File providers validate the saved locator against
the expected provider root; OpenCode uses session-keyed queries against its
live read-only database.

`capability` and `coverage` answer a different question from `discoveryState`,
and hydration contract 3 made the local path compute both rather than assert
them. `coverage` lists the evidence kinds the selected provider's parser can
produce; `capability` is `full` only when that list contains every kind in
`FULL_SESSION_KINDS` (`history`, `session_event`, `tool_call`, `file_edit`,
`relationship`), and `partial` otherwise, with a `HYDRATION_PARTIAL_COVERAGE`
diagnostic naming the missing ones. A zero count for a *covered* kind means
this session has none of it; a kind absent from `coverage` means nothing
looked. So a completed Devin hydration, whose parser reads no delegation,
reports:

```json
{
  "capability": "partial",
  "coverage": ["history", "session_event", "tool_call", "file_edit"],
  "diagnostics": [{ "code": "HYDRATION_PARTIAL_COVERAGE", "message": "devin evidence covers history, session_event, tool_call, file_edit; this hydration produces no relationship" }]
}
```

Coverage is narrowed by the request as well as by the provider.
`includeRelated: false` asks for the selected thread alone, and hydration
honours that literally -- Claude subagent sidecars are not walked and Codex
child rollouts are not read -- so `relationship` drops out of `coverage` and a
Claude or Codex session hydrated that way reports `partial`. That is the
difference between "this session has no delegation" and "nothing looked"; the
diagnostic says which by naming `include_related`.

Codex child acquisition reads the selected session's date directory and the
following date in both the active and archived rollout stores, which finds
children spawned across midnight or moved between stores without making an
old session scan years of newer rollouts. If later date directories exist in
either store, the
bounded search may miss delayed descendants; the result omits `relationship`
from `coverage`, reports `partial`, and includes
`HYDRATION_BOUNDED_RELATIONSHIPS`. A full sync can index relationships across
the archive.

A source plugin declares its own `coverage` the same way, and the same
distinction applies to it: `covered_kinds` names what the acquisition
*examined*, so a complete export of a session that has no file edits still
covers `file_edit` and reports `full`. A connector also receives
`includeRelated` and must omit `relationship` from both its coverage and its
records when it is `false` -- otherwise a `scope: 'all'` merge would union the
kind back in and report `full` despite the opt-out.

`discoveryState` stays `full` for that row: it records that the session was
indexed through its recorded source stamp, which is what the unchanged
short-circuit reads. A parser upgrade still forces a re-parse, because the
stored `parser_version` is checked independently of `discoveryState`.

Codex child rollouts, and Claude subagent transcripts whose records carry a
per-child `agentId`, retain their provider-native IDs and are linked through
`session_relationships`: their events are indexed under the child's own
session id rather than flattened into the parent, and delegated task prompts
are not stored as human prompt history. Claude evidence from a provider
version that does not name the child is recorded as an unlinked relationship —
never as a synthesized identity — and its output stays attributed to the
parent. A Claude sidecar's records name the session at the root of its
delegation tree, so the edge's parent is the session whose tool call has the
`toolUseId` the `agent-<agentId>.meta.json` names: a subagent spawned from
inside another subagent hangs under that subagent (`spawnDepth` 2 under
depth 1). The root is the parent when the call is in the root's own
transcript, and also when no stored call matches the meta's `toolUseId` yet.
A sidecar whose meta names no `toolUseId` (or disappeared) keeps the parent
its edge already names, else the root; an edge recorded before its spawning
subagent's calls were stored moves under that subagent when they are.
Claude Code's meta files name no model, so `child_model` is the model the
sidecar's first assistant record names when the meta has none. A catalog-less
child's evidence is read by its own id through `SessionStore::session`, which
reports it as `DiscoveryState::Delegated`; it never becomes a catalog row.
The hydration stamp covers every file that evidence came from — the
selected transcript, each subagent transcript, and the
`agent-<agentId>.meta.json` describing it — so a metadata sidecar that arrives
or changes on its own still re-hydrates the session. Set
`includeRelated: false` or use CLI `--no-related` to acquire only the selected
thread.

| | `ai-hist sessions list --no-bootstrap` | `ai-hist sessions discover` |
|---|---|---|
| Reads | the cached ledger only | configured provider locations, with bounded reads |
| Provider I/O | none | head/tail of the newest candidates |
| Writes | nothing (read-only handle when the schema is current) | upserts `sessions` rows |
| Output | one JSON object | JSONL session, diagnostic, and summary records |
| Use it for | every repaint of a session picker | refreshing the catalog |

Use the SDK catalog query for a session picker. It reads the index even
when the original provider files have been deleted.

Use **`discover`** when the catalog may be stale — on app launch, on a manual
refresh, or on a timer. It is safe to run beside `ai-hist sync`.

```bash
# Refresh from local provider locations (the default).
ai-hist sessions discover
ai-hist sessions discover --local

# Run every configured discovery adapter: local adapters plus any
# configured remote connectors (see source-plugins.md).
ai-hist sessions discover --all --limit 20

# Read back what the catalog holds — no provider file is opened.
ai-hist sessions list --no-bootstrap
ai-hist sessions list --remote --limit 100 --source codex --source claude
ai-hist sessions list --all --no-bootstrap --limit 100

# Page backwards by recency (keyset, not OFFSET).
ai-hist sessions list --all --no-bootstrap --limit 50 --before-ms 1781949900000

# Machine-readable forms.
ai-hist sessions list --all --no-bootstrap --json  # one JSON object
ai-hist sessions discover --json      # JSONL: sessions, diagnostics, summary
```

---

## The output contract

Both operations carry `contract_version` — currently **8**
(`SESSION_CATALOG_CONTRACT_VERSION`). It is bumped whenever the shape or the
meaning of a row changes in a way a consumer must notice, so parse it and fail
loudly on a version you do not know rather than guessing.

### `sessions list --json`

One object, never a bare array, so the version travels with the payload:

```jsonc
{
  "contract_version": 8,
  "scope": "local",
  "sessions": [
    {
      "source": "codex",
      "session_id": "0198c2ad-codex",
      "cwd": "/Users/you/Projects/api",
      "git_branch": "feature/retries",
      "first_activity_ms": 1782039600000,
      "last_activity_ms": 1782039603000,
      "first_prompt": "make the backoff configurable",
      "last_assistant_text": null,
      "title": "Make retry backoff configurable",
      "session_kind": null,
      "agent_name": null,
      "lifecycle": { "archived": false, "pinned": true, "reasoning_effort": "high" },
      "models": ["gpt-5-codex"],
      "originator": "codex_cli_rs",
      "agent_version": "0.148.0",
      "repo_url": "git@github.com:acme/api.git",
      "initial_commit": "abc1234def",
      "workspace_roots": ["/Users/you/Projects/api"],
      "raw_path": "/Users/you/.codex/sessions/2026/06/21/rollout-codex.jsonl",
      "source_stamp": "v2:1788042670103317900:569",
      "discovery_state": "shallow",
      "project_key": "github.com/acme/api",
      "project_key_method": "remote",
      "locations": ["local"],
      "from_cache": true
    }
  ],
  "next_cursor": {
    "last_activity_ms": 1782039603000,
    "source": "codex",
    "session_id": "0198c2ad-codex"
  }
}
```

Keys are `snake_case`. `models`, `workspace_roots`, and `locations` are always
arrays (possibly empty); every other absent value is `null`, never an invented
placeholder or an empty string.

`project_key` is the canonical project identity: the `origin` remote
canonicalized to `host/owner/repo`, or the working directory when no remote
resolves. **Group by it rather than by `cwd`** — two checkouts, two worktrees
or two subdirectories of one repository share a key but never share a path, and
a path-keyed rollup splits them. `project_key_method` says how the key was
arrived at, and the three are not interchangeable:

| `project_key_method` | meaning |
| --- | --- |
| `remote` | canonicalized `origin` remote; comparable across machines |
| `path` | no remote resolved, so the key is the directory and is only meaningful on the machine that produced it |
| `inherited` | adopted from the delegating parent session, because the child's own directory resolved to nothing canonical |

The host and path rules match Burn’s Git canonicalization test vectors.
Burn consumes the catalog key for remote and inherited identities.
RelayHistory reads Git configuration directly, starting with system settings
(`$GIT_CONFIG_SYSTEM` or `/etc/gitconfig`, unless `$GIT_CONFIG_NOSYSTEM`), then
global (`$GIT_CONFIG_GLOBAL`, else **both** `$XDG_CONFIG_HOME/git/config` and
`~/.gitconfig`, in that order — git reads both, and `git config --global
--list` showing only the latter is about where git *writes*), then the
repository's own, following a linked worktree's
`gitdir:` pointer. `include.path` and `includeIf` (`gitdir:`, `gitdir/i:`,
`onbranch:`) are expanded at the position of their own line, so a value written
before an include is overridden by it and one written after it wins — as git
resolves them — and `url.<base>.insteadOf` rewrites are applied
longest-prefix-first, as `git remote get-url` does. The outer scopes matter as
much as the repository's own: the rewrite that makes `gh:Org/Repo.git`
resolvable is almost always configured once in `~/.gitconfig` for the whole
machine.

For a linked worktree, `config` is read from the shared directory `commondir`
names while `HEAD` is read from the worktree's own git directory, and
`includeIf` conditions are evaluated against that same per-worktree directory.
A worktree exists to be on a different branch from the checkout it shares a
repository with, so asking the shared directory would answer about the wrong
tree. When the shared config enables `extensions.worktreeConfig`, that
worktree's `config.worktree` is read after the shared config, as git reads it.

Both spellings of a subsection are understood: `[remote "origin"]` and the
legacy `[remote.origin]` name the same remote, with git's differing case rules
— the quoted subsection is case-sensitive, the dotted header folds entirely,
so `[remote.ORIGIN]` is `origin` while `[remote "ORIGIN"]` is a different
remote.

A remote's URL is a list, not a single value: git accumulates every
`remote.<name>.url` it reads, across scopes as well as within a file, and the
remote *is* the head of that list — `git remote get-url origin` prints it while
`git config --get remote.origin.url` prints the last. The canonical key follows
`get-url`, so a repository with a mirror configured after its origin keys to
the origin. An IPv6 authority keeps its brackets (`[2001:db8::1]/acme/app`), so
an address is never cut at the first colon of its own body.

One thing is deliberately left out: `includeIf "hasconfig:remote.*.url:"` is
not evaluated, because its answer depends on how much configuration has been
read so far. It cannot turn a resolvable remote into a wrong one — it only
leaves a rewrite unapplied, which falls back to a path key.

Both are `null` while a session's identity has not been resolved yet — a
database that predates the columns migrates without inventing keys, and the
next sync or hydration fills them. `null` means "not resolved", never "no
project".

Claude and Codex capture the effective Git `origin` during discovery and full
ingest. Codex prefers `session_meta.payload.git.repository_url`, its
`remote_url` alias or the SQLite thread’s recorded remote, even when the
checkout is missing. A history-only update uses the latest catalog directory.
It can refresh a checkout-derived key but preserves a recorded or unclassified
legacy remote. Only the local writer uses `project_key_origin`. The change
feed carries the resulting identity and omits that bookkeeping column.

The catalog strips URI userinfo, queries and fragments. SCP addresses use
`git@` and retain literal paths. In SCP keys, `%`, `?` and `#` become `%25`,
`%3F` and `%23` so distinct names stay distinct. A Unicode host or empty
port can yield a key with a null URL. A new remote replaces both fields
together. Cached Claude discovery can fill a missing URL only when the
checkout matches the stored key. Path and inherited keys supply no URL.

A `path` key is
never final: full sync and general discovery reconsider eligible catalog rows,
so a session whose checkout was deleted picks up the canonical key when a
recorded remote makes one available. Exact-path capture instead observes each
admitted session and its delegation ancestors afresh, including unchanged
transcripts whose checkout gained Git metadata, then propagates actual identity
changes through dependent sessions and events. It does not run the global
filesystem resolver over unrelated catalog rows on every small slice. Those rows
refresh on their own admission, ancestor traversal, or explicit full maintenance.
Complete cold reconciliation rounds cover current transcripts under provider
roots; catalog-only or orphan rows outside those roots may need full maintenance.
The revision checkpoint tracks inheritance/event reconciliation, not filesystem
freshness: an unchanged catalog head cannot rule out new or retargeted Git
metadata. Resolver caches remain limited to one acquisition pass. A `remote` key
is never downgraded.

Filter a listing to one project with `ai-hist sessions list --project <key>`
(SDK: `listSessionCatalogPage({ projectKey })`). It is an exact match on the
key, not a path or a prefix. `ai-hist stats` groups `top_projects` by the key
and reports `grouped_by`; `--by-cwd` (SDK: `stats({ byCwd: true })`) restores
the per-directory grouping.

Current catalogs filter on the indexed key written during acquisition.
Read-only catalogs predating provenance can recover a recorded key from
the URL before applying the page limit. This compatibility read may scan
candidates in recency order. A writable upgrade extends the existing
project index with the session ID tie-breaker. It reconciles recorded URLs
and updates affected session and message keys together, without accessing
checkouts. Discovery or sync can then fill missing checkout URLs when the
origin matches the stored identity. Without an original address, a legacy
key retains literal SCP path delimiters.

For this cache-only operation, top-level `scope` is the filter applied to the
ledger. `locations` contains observed presences only; legacy rows that predate
presence tracking may therefore have an empty array while still appearing in
the compatibility-preserving default local view.

`next_cursor` is the continuation for the next page, or `null` once the catalog
is exhausted (the page came back short of its limit). See
[Pagination](#pagination).

### `sessions discover --json`

JSONL, one object per line (the `events` command's precedent). Three line
types, in this order:

```jsonc
// 0..n session rows, in global recency order (newest first)
{"type": "session", "source": "codex", "session_id": "0198c2ad-codex", "from_cache": false, /* …same fields as above… */ }

// 0..n non-fatal failures — one provider or one malformed session
{"type": "diagnostic", "source": "grok", "locator": "/Users/you/.grok/sessions/…/chat_history.jsonl", "error": "…"}

// exactly one closing summary — emitted even when every provider failed,
// so a consumer always sees the reason before the non-zero exit
{
  "type": "summary",
  "contract_version": 8,
  "scope": "local",
  "locations_run": ["local"],
  "discovered": 2,
  "skipped_unchanged": 0,
  "providers": {
    "claude":   {"candidates": 1, "discovered": 1, "skipped_unchanged": 0, "failed": false},
    "codex":    {"candidates": 1, "discovered": 1, "skipped_unchanged": 0, "failed": false},
    "cursor":   {"candidates": 0, "discovered": 0, "skipped_unchanged": 0, "failed": false},
    "grok":     {"candidates": 0, "discovered": 0, "skipped_unchanged": 0, "failed": false},
    "opencode": {"candidates": 0, "discovered": 0, "skipped_unchanged": 0, "failed": false}
  },
  "exempt_sources": [],
  "counters": {
    "candidates_enumerated": 2,
    "shallow_reads": 2,
    "skipped_unchanged": 0,
    "files_opened": 2,
    "bytes_read": 978,
    "provider_queries": 0,
    "records_inspected": 0
  }
}
```

`counters` is the run's bill of work, and it is the honest way to check that
discovery stayed cheap. `bytes_read` counts explicit reads from file-backed
providers only; SQLite does not report exact filesystem bytes, so OpenCode
leaves it at zero instead of substituting the database file size.
`provider_queries` counts OpenCode's bounded data queries (schema-capability
introspection is excluded), and `records_inspected` counts the rows those data
queries return. `shallow_reads` is `0` on a rescan where nothing changed.
Summary `scope` echoes the requested acquisition scope, and `locations_run`
enumerates the connector locations that actually executed — `["local"]` on a
machine with no remote connector configured, `["local", "remote"]` when an
`all` run also executed one. `providers` groups source adapters rather than
locations, so under `all` a source served by a local adapter and a remote
connector reports their merged tallies; row `locations` still report observed
presences.

Diagnostics are their own lines and never appear inside the `summary` object,
so a consumer that only wants the tally can read the last line and stop. In
human (non-`--json`) mode they go to stderr instead, leaving stdout clean:

```text
  2026-06-21 11:00  codex    local        shallow  0198c2ad-codex   /Users/you/Projects/api  make the backoff configurable
  2026-06-20 10:05  claude   local        shallow  3f6c1b7a-claude  /Users/you/Projects/api  add a retry to the http client
  2 session(s): 0 discovered, 2 unchanged (0 file(s) opened, 0 shallow read(s)); requested scope: local, connector locations run: local
```

A provider that fails contributes a `diagnostic` and nothing else; the run
continues and exits `0`. The command fails only when **every** selected
provider failed.

---

## Field semantics

Every value is one of three things, and the distinction is part of the
contract:

| Field | Kind | Notes |
|---|---|---|
| `source` | observed | `claude`, `codex`, `cursor`, `grok`, `muse`, `opencode`, `devin` |
| `session_id` | observed | provider-native; `(source, session_id)` is the primary key, so the same native id under two providers is two rows |
| `cwd` | observed | working directory the provider recorded |
| `git_branch` | observed | last branch the provider recorded |
| `first_activity_ms` | observed | `null` when the provider records no timestamps at all |
| `last_activity_ms` | observed, or filesystem-derived | file mtime for providers that record no timestamps |
| `first_prompt` | **derived** | bounded excerpt (≤ 4096 chars) of the first *substantive* human turn; provider control/meta/sidechain turns are skipped. For remote rows it is the provider's own session/task title — the listing's only human-readable identifier, which both providers derive from the opening prompt |
| `last_assistant_text` | observed | **only** written by full indexing — always `null` on a shallow-only row |
| `title` | observed | the name the harness shows for the session, set by the person or generated by the harness; `null` when it recorded none. Claude: the latest `custom-title` record, else `ai-title`, else `agent-name` (a shallow read sees only the transcript's head and tail, so on a fully indexed row it only fills a missing title; full indexing sees every rename). Codex: the last `thread_name` for the thread in `~/.codex/session_index.jsonl`, read once per discovery pass and by every `sync`, which applies a rename even when the rollout is unchanged. OpenCode: `session.title`, except its `New session - …` / `Child session - …` placeholder. Devin: `sessions.title`. Grok: `summary.json` `generated_title`, then `session_summary`, then legacy/export `title`; blank fields are skipped. Cursor and Muse: `null` — their names live in the harness's own app stores, not the files indexed here. A title is never cleared by a read that finds none. `null` on a read that asked for no text |
| `agent_name` | observed | the name other sessions address this one by. Claude: the latest `agent-name` record (an Agent Relay worker's name, e.g. `agent-relay-social-animation`), kept apart from `title` because a custom or AI title outranks it there. `null` for other harnesses and when none is recorded. Never cleared by a read that finds none; on a fully indexed row a shallow read only fills a missing one. Not backfilled: a session catalogued before this field existed gets it only when its transcript next changes. `null` on a read that asked for no text |
| `lifecycle` | observed | the durable state the harness keeps about the thread, apart from its transcript: `archived`, `archived_at_ms`, `pinned`, `hidden`, `parent_session_id`, `forked_from_session_id`, `shared`, `renamed`, `compaction_count`, `reasoning_effort`. An object holding only the facts that are known: a missing key means *unknown* (the harness's store was not read, or does not record the fact), never `false`, and a session nothing is known about has `{}`. Session ids in it are catalog `session_id`s of the same source. Written by `sync`, not by shallow discovery; never cleared by a read that finds nothing. Carries no transcript text, so it is present on a read that asked for none. See [Lifecycle facts](#lifecycle-facts) for where each source's facts come from |
| `models` | observed, best effort | model ids seen inside the bounded read; empty means "not seen cheaply", not "no model" |
| `originator` | observed | the client that started the session: codex `session_meta.originator`; claude record `entrypoint` (`cli`, `claude-desktop` for the Claude app, `sdk-ts`) |
| `agent_version` | observed | agent CLI version |
| `repo_url` | observed or derived | sanitized recorded remote or Git checkout origin |
| `initial_commit` | observed | commit the session started from |
| `workspace_roots` | observed | extra workspace roots, when the provider records them |
| `raw_path` | observed | provider file this row came from; the session/task URL for remote rows; `null` for database-backed sources |
| `source_stamp` | internal | change marker; see [rescan behaviour](#rescans-and-source-stamps) |
| `discovery_state` | internal | `"shallow"` or `"full"`; `"delegated"` only on a delegated child `SessionStore::session` read without a catalog row |
| `locations` | derived | sorted presences from `session_presences`: `"local"`, `"remote"`, or both |
| `from_cache` | per-response | `true` when the row was served without re-reading the source |

Absent metadata stays `null`. Nothing is ever invented to fill a column.

### What the catalog deliberately does not have

Shallow discovery provides metadata and bounded previews. Use targeted
hydration or `ai-hist sync` to acquire transcript events, tool calls, file
edits and recorded usage for search and analysis. Available evidence varies
by provider. For example, Codex cloud hydration can supply a diff without a
full transcript. Burn owns pricing and cost calculations.

Typed catalog reads report `"full"` for an explicit full ingest or a legacy
SQL `NULL`. All other strings, including unknown values, decode as `"shallow"`.
A delegated child without a catalog row has a separate `"delegated"` state
on `SessionStore::session` reads. Full ingest
always wins — a shallow rescan refreshes a `full` row's metadata and stamp but
never downgrades its state. Local connectors provide full sync today. Claude
remote rows can become full through targeted teleport-evidence hydration, and
Devin remote rows through their message history (text turns only — the v3
messages endpoint exposes no tool calls or token usage); Codex remote rows
remain shallow after their available diff is indexed because the CLI exposes
no transcript export (see [Remote connectors](source-plugins.md)).

### Product boundary

Discovery reports *which sessions exist* and identifying metadata. It does not
infer project membership, work status, health, risk or success, and it does not
summarize outcomes.

### Scope and connector availability

Scope filtering is consistent across catalog listing, search, recent history,
statistics, packs, and resume selection: `local` selects sessions with a local presence, `remote` selects those
with a remote presence, and `all` returns their deduplicated union. The queries read the same ledger after any CLI bootstrap.

Discovery and sync are acquisition operations. Local adapters are always
available; remote acquisition runs through provider connectors —
`claude-web` for claude.ai/code web sessions, `codex-cloud` for Codex
cloud tasks, `devin-cloud` for an organization's Devin cloud sessions and
`cursor-cloud` for Cursor Cloud Agents —
that are configured by the provider CLI's own stored sign-in (a Cursor API key
for `cursor-cloud`)
(see [Remote connectors](source-plugins.md)). Explicit remote acquisition
on a machine with no connector configured returns an error rather than
silently doing local work. `--all` means every configured adapter: the local
adapters plus whichever connectors are configured.

The discovery summary preserves the requested scope and reports the executed
locations separately in `locations_run`, so `--all` reports `scope: "all"`
with `locations_run: ["local"]` on a machine without connectors. That is
different from each row's observed `locations`. A remote-only session can be
selected by resume search, but it cannot yield a usable local resume command;
materialize it locally first. Sessions with both presences remain locally
resumable.

Direct `session` and `events` lookups already name a `(source, session_id)` and
therefore remain scope-independent.

---

## Per-provider capability matrix

What each adapter can actually extract from a cheap read. `✓` = populated when
the provider recorded it; `–` = the provider does not expose it to a shallow
read.

This table covers *shallow discovery only*. The full-evidence picture — which
record types each source captures, stores and exposes after `ai-hist sync` —
is the capture matrix in [ADR: relayhistory owns session
sourcing](decisions/2026-09-19-relayhistory-owns-session-sourcing.md#capture-matrix)
([#161](https://github.com/AgentWorkforce/relayhistory/issues/161)), which this
table must stay consistent with. That per-source matrix is the contract of
record for what a harness's sessions carry. Burn already reads session
evidence through `ai-hist`. Gaps in capture affect every consumer.

| Source | `session_id` | `cwd` | `git_branch` | `first_activity` | `last_activity` | `first_prompt` | `models` | `originator` | `agent_version` | `repo_url` | `initial_commit` | `workspace_roots` |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| **claude** | ✓ | ✓ | ✓ | ✓ | ✓ (tail) | ✓ | ✓ (head) | ✓ (record `entrypoint`, or the desktop app's fork record matched by `cliSessionId`) | ✓ (record `version`) | ✓ (checkout origin) | – | – |
| **codex** | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| **cursor** | ✓ (dir name; a subagent's file stem) | ✓ (decoded path) | – (never) | ✓ (injected `<timestamp>`) | ✓ (injected `<timestamp>`, else mtime) | ✓ | ✓ (if a build writes `message.model`) | – | – | – | – | – |
| **grok** | ✓ | ✓ | ✓ | ✓ (`updates.jsonl`, else `summary.json`) | ✓ (`updates.jsonl`, else `summary.json`) | ✓ | ✓ | – | – | – | – | – |
| **muse** | ✓ (metadata `stream.id`) | ✓ (`workspace_root`) | – (never) | ✓ (metadata `recorded_at`) | ✓ (tail `recorded_at`) | ✓ (first `started` prompt) | ✓ (metadata, then `model_completed`) | – | ✓ (`build.semver`) | – | – | – |
| **opencode** | ✓ | ✓ (directory / message `path.cwd`) | – | ✓ | ✓ | ✓ | ✓ (`providerID/modelID`) | – | – | – | – | – |
| **devin** | ✓ | ✓ (`working_directory`) | – | ✓ (`created_at`, seconds→ms) | ✓ (`last_activity_at`, seconds→ms) | ✓ | ✓ (`model` / `generation_model`) | – | – (transcript `agent.version` rides a marker) | – | – | ✓ (`workspace_dirs`) |
| **copilot** | ✓ (`session.start` `sessionId`) | ✓ (header `context.cwd`) | ✓ (header `context.branch`) | ✓ (header `timestamp`) | ✓ (16 KiB tail) | ✓ (first typed `user.message` in the 64 KiB head) | ✓ (`selectedModel`) | – | ✓ (`copilotVersion`) | – | – | – |
| **grok-bot** | ✓ (decoded replica key) | – (hosted bot) | – | ✓ (bounded head) | ✓ (bounded tail) | – (full capture only) | – | – | – | – | – | – |

When a Claude fork initially exposes only its parent's records, discovery can
temporarily associate the fork's file with the parent. A complete hook snapshot
can identify the fork even when its records omit the opening client. Discovery
preserves that identity while later native evidence can still fill in the client.
Before removing the parent’s file association or choosing a cached owner for a
shared path, it checks file identity where available and hashes windows at the
start and end of the
previously observed bytes. This recognizes ordinary appends and replacements.
A same-inode rewrite confined to the unsampled middle can pass the check if
it preserves size and modification time. The parent’s catalog history survives
removal of the file association.

Grok Bot reads `sand-client-persistence/` under the Electron user-data directory
(`~/Library/Application Support/Grok Bot/` on macOS). Set
`GROK_BOT_USER_DATA` to override that directory. The app keeps a bounded
transcript tail, so repeated syncs retain entries that later leave its local
window; older history already absent at the first sync cannot be recovered
from this passive source.

A trimmed window gets a `truncated_tail` marker. When the store also never
held the entries just before that window, the session gets a `lost_tail`
marker (`lost:<first entry id>`), timed at the window's
`precedingTimestampMs` (else its first entry). Its payload carries `reason`
(`before_first_capture` when nothing earlier was ever captured,
`between_captures` when entries aged out between two captures),
`capturedThroughMs` (the newest entry time the store already held) and
`basis`. With basis `preceding_timestamp` the gap is certain: the app cut
entries newer than anything captured. With `window_overlap` the window has no
`precedingTimestampMs`, so the gap is inferred from a window that starts
after everything captured. An overlapping capture writes no marker, and the
same window captured again adds no second one.

Weekly sessions are off by default. With `AI_HIST_GROK_BOT_WEEKLY=1`, each
new entry is stored in the session of its own UTC ISO week,
`<bot id>@<YYYY>-W<ww>`, titled `<bot name> · <YYYY>-W<ww>`, because one
session per bot never ends. An entry the store already holds, in any session
of the bot, is written to that session again whichever way the switch has
moved, so a later update to it (a widget answered after capture) lands with
it. Entries of a session whose evidence was forgotten go back to that session,
matched by the activity window its catalog row keeps. A forgotten session
with no user prompt, assistant reply or continuation edge cannot be told from
one discovery only listed, so its entries go where the switch says. So do
entries missing from the first capture after the forget that appear in a later
one. With the switch off, a bot that has week sessions sends only entries no
session owns to the per-bot session; with it on, so does an entry whose time
has no ISO week (outside years 1-9999). A capture writes only the sessions its
entries go to, and the window and lost-tail markers go with the window's
first entry; the lost-tail check reads every session of the bot. The per-bot
session from before the switch is never re-split: the app keeps only a tail,
so re-splitting would lose entries that are no longer on disk.

Each week has one `continuation` relationship (evidence kind
`grok_bot_iso_week`) from the bot's previous session: the latest earlier
week, else the per-bot session when that starts no later. Its time and
evidence are the week's earliest stored entry. Whenever a capture writes a
week, the edges into it and into the next later week are recomputed, so a
week written late takes its place in the chain. A forgotten week
stays a link, and its edge keeps the entry and time it cites, unless the week
held no user prompt or assistant reply and had no edge yet: nothing then shows
it was written, and the next week is linked past it. A week discovery listed but never wrote is not one. A per-bot
session first created after the switch went off, later than the bot's weeks,
gets no edge from the last week. The roster's
`pinned` goes to the session holding the bot's newest entry, and every other
session of the bot is recorded as not pinned. A replica file is refused when
any session of its bot is bound to another replica file that still exists,
as for the per-bot session.

Shallow discovery lists the session that holds the tail's last entry, else
with the switch on the week of that entry's own time (a voice call's later
turns do not move it). When that entry starts before the tail discovery reads,
as a long call can, the whole replica is read to identify it, and the bot is
not listed if it cannot be. Earlier weeks appear once a sync or hydration writes
them. A week id hydrates through its bot's file, a week's profile is its
bot's, and a sync re-reads the bot's file when any of its sessions needs
repair. The switch is part of the discovery and sweep stamps, so changing it
re-reads each bot once. Whichever way the
switch is set, a session of the bot hydrates only if it holds entries
afterwards, already stored or restored from the window; otherwise hydration
fails with `GROK_BOT_WEEK_NOT_STORED`, writes nothing and leaves it `shallow`.
Hydrating one week writes every session
the window's entries belong to, so a hydration that overlaps a
`forget_evidence` of another week can write that week's evidence back.

Shallow discovery reads the companion roster in the replica's own account
slot for its bot name. The roster participates in the change stamp, so a
rename updates the catalog even when the transcript does not change.
Each discovery pass reads and indexes a roster once per account. Names are
trimmed and limited to 120 characters in both shallow and full capture;
invalid names preserve the previous title, while an explicitly blank string
clears it.
`SessionStore::session_profile` also exposes the locally recorded avatar shape,
color, and inline raster image, when present. Rendering and animation belong
to the consumer; profile reads never hydrate transcripts or request images
from the network. A row without a usable name or avatar returns no profile.
Missing optional profile data leaves the history readable.

### Hosted Amp transcript projection

`ai-hist/amp-source` projects Amp CLI JSON exports and External API message
arrays into hosted history records. Agent Relay Cloud owns the encrypted
personal access token, explicit thread selection, CLI transport, injection,
scheduling and delivery; RelayHistory owns this projection. This does not add
a local Rust `Source` or a built-in discovery connector.

Native CLI exports use `protocolMessageID` and `protocolMessageVersion`;
External API arrays use `messageID` and `messageVersion`. Raw message fields
remain beside normalized text. Positional `messageId` and generic `id` are never
accepted as substitutes. Each native message keeps its convergence envelope;
mixed and multiple assistant tool calls retain typed `toolCalls` with their
native call IDs, names and inputs. Tool-only assistant messages are tool records;
user envelopes containing only tool results become tool records, with native
call IDs, statuses, outputs and errors retained in `record.toolResults`. Mixed
human prose keeps its exact prompt text; accompanying tool results also get a
searchable tool record in the `amp-tool-results:` event namespace with the same
native message ID and revision. This
preserves tool evidence when hosted privacy scrubbing removes raw provider JSON.
Unknown message unions remain raw markers. No pricing, cost or estimated usage is inferred.
Missing message times may use a recorded thread creation time, explicitly
marked as inferred. Invalid identity, duplicate identity and malformed versions
fail closed. A read-only check against a current Amp CLI export established the
native field mapping; synthetic tests contain no customer transcript text.

The CLI bridge's discovery operation requests at most 101 recent authored
threads. Hosts present the first 100 as the bounded picker page and use the
extra row only to report that the page was truncated. It is not account-wide
enumeration; the current CLI search exposes a limit without a continuation
token. Hosts can accept another thread URL/ID and verify it through export.
Scheduled catch-up scans selected bindings separately from this picker, so its
limit does not cap the number of threads a host syncs.

### Hosted Factory transcript projection

`ai-hist/factory-source` interprets the documented Factory Sessions API message
shape. Hosts own API keys, selected sessions, HTTP transport, pagination,
scheduling, injection and delivery. `factoryMessagePage` validates each messages
page; hosts fetch every page before treating a snapshot as complete. A repeated
cursor, failed page or exceeded acquisition bound must preserve the preceding
snapshot rather than retire unvisited messages.

`factoryEvidence` provides readable message envelopes with the canonical source
`droid`. `factoryCanonicalEvidence` produces per-block `session_event`, native
`tool_call` and raw `session_marker` payloads for canonical delivery. Its event
keys match local Droid acquisition: `["session_event", "droid", sessionId,
messageId + ":" + blockOrdinal]`; tool keys use the native tool-use ID.
`record_id` is SHA-256 over the compact JSON key array, matching the Rust export
contract. A host supplies its own origin and revision fences. These records do
not by themselves configure or activate a hosted delivery pipeline.

Message IDs, optional block IDs, creation/update timestamps, tool-use IDs and
the original API JSON are preserved. The API's `toolUseId` and `isError` fields
map to explicit tool-result identity and outcomes. Human text stays separate
from tool output. Unknown blocks and non-human roles stay raw markers; thinking
also retains its typed canonical block. No credits, usage or current-time
timestamps are inferred. API-only metadata is
retained in non-activity markers, so it does not create a second conversation
message alongside the same locally captured native block. Fixture tests compare
API event/tool keys and measured facts against the local parser's snapshots.

Canonical marker payloads follow the native intake bounds: strings and object
keys have at most 128 characters, and containers at most 32 entries recursively.
The API-message row's separate `raw` field retains the complete original JSON;
hosts store it in their raw-capture artifact beside the canonical snapshot and
do not put that unbounded value into `payload_json`. The delivery body (kind, source, session ID, record ID and payload) has a
1,048,576-byte UTF-8 JSON budget, leaving room below Cloud's 1,400,000-byte
wire-record limit for origin and revision framing. Bodies within budget are
unchanged. For a larger body, string columns whose JSON encoding exceeds
16,384 bytes are bounded. Text, arguments and marker JSON use a JSON summary
with `factory_omitted_bytes` and full SHA-256 of the original UTF-8 field.
Tool-use text keeps its type, ID and name and places the summary in its input.
Oversized optional relationship, model, provider and target values become null.
The original API-message raw capture remains separate. Bounding creates no extra
record IDs or ordinals, so replay and later turns keep their native keys. Structured tool-result measurements describe each route's stable
serialization of its observed JSON value, rather than original wire bytes:
JavaScript cannot recover a numeric lexeme such as `1.0` after parsing it as
`1`. Logical canonical identity never depends on these representation-specific
measurements. A host retains the original response bytes separately when that
lexical distinction matters.

### Session markers

Not every provider record is a message. Compaction and summary boundaries,
system rows, non-text content blocks and agent lifecycle events all describe a
session without being a turn in it, and the normalized `session_events` model
has no `kind` for any of them. They are recorded in `session_markers` instead
of being dropped, and read with `session_markers_page` — the same
`(ts_ms IS NULL, ts_ms, id)` keyset the tool call and file edit pages use.

`kind` is the classified vocabulary below; `subkind` is the provider-native
type verbatim. A record type no classifier knows yet is stored as
`kind = "unknown"` with its real name in `subkind`, so it is recoverable
later.

`payload_json` is always bounded — every string at 128 characters and every
container at 32 entries, recursively — so an `image` or `document` block
contributes its size and never its bytes. How it is *built* depends on whose
keys they are. Where this parser classifies the record it names the fields it
keeps, which is the tighter contract. Where the payload is the provider's own
document and its keys are theirs — Grok's `signals` sidecar, a compaction
checkpoint — the document is bounded whole instead: enumerating the provider's
keys would silently drop whatever it adds next, which is the failure this
table exists to end. Either way the bound is the promise the column makes, and
it holds for every kind.

| `kind` | claude | codex | grok | muse | devin | `subkind` examples |
|---|---|---|---|---|---|---|
| `compaction_boundary` | ✓ `type:"system"`, `subtype:"compact_boundary"` | ✓ top-level `compacted`, `context_compacted` | ✓ | – | ✓ node `metadata.summarized_from` | `compact_boundary`, `compacted` |
| `summary` | ✓ `type:"summary"` | – | – | – | – | `summary` |
| `subagent_notification` | ✓ system rows with `parent_tool_use_id`; tool results carrying `toolUseResult.agentId` | ✓ `subagent_*` | – | – | – | `subagent_completed`, `tool_use_result_agent_id`, `subagent_message_complete` |
| `task_started` | – | ✓ `payload_json` carries `root_turn_id` when Codex wrote one: the turn of the root thread that the delegated thread is working for | – | – | – | `task_started` |
| `task_complete` | – | ✓ | – | – | – | `task_complete` |
| `turn_diff` | – | ✓ | – | – | – | `turn_diff` |
| `stream_error` | – | ✓ | – | – | – | `stream_error` |
| `tool_begin` | – | ✓ any `*_begin` | – | – | – | `exec_command_begin`, `patch_apply_begin`, `mcp_tool_call_begin` |
| `review_mode` | – | ✓ | – | – | – | `entered_review_mode`, `exited_review_mode` |
| `fork_replay_boundary` | – | ✓ one per replayed span in a forked rollout: `parent_id` is the fork parent, `turn_id` the child turn that closed it, `payload_json` carries `first_line`, `last_line`, `replayed_lines`, `closed_by` (`turn_id`, `task_started.started_at`, `undecided`, or null while the span is still open), `inherited_total_tokens` with `inherited_snapshot` (the replayed `token_count` `info` it was read from, as written, bounded per the marker contract (counters are never truncated)), and `inherited_baseline` (`pending`, `applied`, `dropped`) with `inherited_baseline_basis` (`last_token_usage`, `regression`, `no_evidence`) | – | – | – | `session_meta` (the replayed parent `session_meta` opened the span) or `copied_history` (the copy follows the child's own `session_meta`) |
| `unsupported_block` | ✓ any content block with no event `kind`, plus thinking signatures | – | – | – | ✓ a human `user` node whose `content` holds no readable text; its JSON type in `payload_json`, never the payload | `image`, `document`, `redacted_thinking`, `server_tool_use`, `thinking_signature`, `user_content` |
| `usage_snapshot` | – | ✓ every `event_msg/token_count` outside a fork's replayed parent history (the `fork_replay_boundary` marker stands for that span, and keeps its last snapshot as `inherited_snapshot`), in read order: `payload_json` is the provider's `info`, bounded per the marker contract (counters are never truncated), stored positionally as `[total, last, window, other]` — each usage object as `[input, cached_input, cache_write_input, output, reasoning_output, total, rest]` with `null` for an absent counter, every other key kept in `rest` / `other`, trailing `null`s left out (no payload for an `info: null` snapshot); read back typed as `Marker::usage_snapshot`, `turn_id` the turn it fell inside (null before the first `turn_context`, or after one that names no turn). A cumulative snapshot, never added into `session_requests` | – | – | – | `token_count` |
| `turn_context` | – | ✓ each `turn_context` outside a fork's replayed parent history (the `fork_replay_boundary` marker stands for that span) whose payload differs from the session's previous one in any field but `turn_id` (and `root_turn_id` when the turn's `task_started` wrote the same one, which that marker keeps) — the session's first is always stored, a fork child's first own one included: `payload_json` is the record's payload as written, bounded per the marker contract (`turn_id`, `root_turn_id`, `model`, `effort`, `cwd`, `current_date`, approval and sandbox policy, …; strings at 128 characters, containers at 32 entries — in practice only instruction text is long enough to reach the bound), `turn_id` the turn it took effect at. The configuration of a turn is the latest `turn_context` marker at or before that turn's start in rollout order — the turn's model even when it wrote no assistant message | – | – | – | `turn_context` |
| `encrypted_reasoning` | – | ✓ `response_item/reasoning` | ✓ an opaque reasoning trace with no summary | ✓ `reasoning_committed` with only `encrypted_content` | – | `reasoning` |
| `tool_replacement` | ✓ `_meta.replaces` / `_meta.collapsedCalls` | – | – | – | – | `tool_result` |
| `system` | – | – | ✓ a system preamble, in `text` | – | ✓ a `role:"system"` node, in `text` | – |
| `synthetic_turn` | – | – | ✓ a turn the harness wrote, in `text` | – | ✓ a `user` node with `is_user_input: false`, in `text` | – |
| `signals` | – | – | ✓ | – | – | – |
| `prompt_context` | – | – | ✓ | – | – | – |
| `local_notice` | ✓ an `assistant` record whose model is `<synthetic>`: a notice Claude Code wrote itself (API error, expired login), text in `text`, `error` and `is_api_error_message` in `payload_json` | – | – | – | – | `synthetic` |
| `session_title` | – | – | – | – | ✓ the `sessions.title` the CLI recorded, in `text` | – |
| `session_meta` | – | – | – | – | ✓ `backend_type`, `agent_mode`, `model`, `workspace_dirs` and numeric `metadata` in `payload_json` | – |
| `agent_manifest` | – | – | – | – | ✓ transcript `agent` envelope and numeric `final_metrics` in `payload_json` | – |
| `unknown` | ✓ any unclassified record type, plus a `user`/`assistant` record that produced no event at all | ✓ any unclassified payload type, including `agent_reasoning_raw_content` and `agent_reasoning_section_break` | – | – | ✓ any `chat_message` role the parser does not know | the provider type, verbatim |
| `turn_end` | – | – | – | ✓ run `terminal` (`completed`, `interrupted`, …) in `text` | – | `terminal` |
| `session_start` | – | – | – | ✓ `session.opened.observed`, `resume` in the payload | – | `session.opened.observed` |
| `session_resumed` | – | – | – | ✓ | – | `session.resumed` |
| `session_end` | – | – | – | ✓ `exit_reason` in `text` | – | `session.end` |
| `model_switch` | – | – | – | ✓ a later metadata record, the new model in `text` | – | `runtime.session.metadata` |

`text` is the provider's own readable prose for a marker, and `payload_json`
its structure; a marker may carry either, both or neither. Grok records a
system preamble and a synthetic turn as prose, which is why the column exists
rather than that prose being flattened into JSON that no longer reads as prose.
Where a `kind` is written by more than one provider, the writers populate the
same columns for it, so `compaction_boundary` reads the same whether Claude,
Codex or Grok produced it.

Every provider line leaves a row behind: an event, a marker, or both. A record
type is silent here only when some other part of the parser is known to store
it — a claim that is checked, not assumed, by
`every_codex_line_leaves_an_event_or_a_marker_behind`. A record's outer `type`
is classified independently of whether it also carries message content, so a
future record type that happens to carry some is not filed away as an ordinary
text event with its native type recorded nowhere.

The invariant is enforced by *counting the rows a record produced*, not by
predicting them from the shape of its content. Content can be present and still
reach nothing — `""`, `[]`, or blocks that are all blank — and each such shape
is one more rule to miss. A Claude record that wrote no row falls back to
`unknown` carrying its provider type, and a Codex line measured against
SQLite's own `total_changes` does the same: a blank `agent_message` or a
`*_end` with no `call_id` is stored by nothing, whatever the handler list says.

One Codex span is accounted for as a whole rather than line by line: the
parent history a forked rollout replays before its own first turn. Those lines
are the parent's evidence, already indexed under the parent, so they write
nothing under the child, and the single `fork_replay_boundary` marker above
stands for all of them. The span opens at the parent's own `session_meta`
reappearing in a rollout that named that parent in `forked_from_id` or
`source.subagent.thread_spawn.parent_thread_id`, or -- for Codex 0.133--0.148,
which copy the history without the parent's `session_meta` -- at line 1 when
a record before the child's first own turn is one only a copy can hold. A
span opened at the parent's `session_meta` closes at the first turn it can
attribute to the child or cannot order at all; one opened at line 1 closes
only at the first UUIDv7 turn at or after the fork. The rule is
`codex::ForkReplayGate`, which shallow discovery applies too, so a fork's
`first_prompt` is its own. See [architecture](architecture.md) for the full
rule.

Codex keeps one explicit exception list, for lines that are state updates
rather than records and whose information is stored elsewhere: `session_meta`
populates the catalog, `thread_settings_applied` carries the
model forward, a `*_delta` is a fragment of an event recorded whole, and an
assistant `message` is the mirrored twin of the `agent_message` that stores the
text.

A **user** message is deliberately not on that list, and the reason is the
lesson the list itself taught. Codex writes a user turn in two representations
and a deduplicator stores one row for the pair — but only when it accepts the
turn. It refuses blank text and content with no `input_text` part, such as an
image-only turn (an application-injected control wrapper is accepted and stored
as a `codex_context_wrapper` row, so it writes). Exempting user messages
by type alone therefore asserted a row had been written when none had, and
those lines vanished. The exemption is now *earned*: it applies to a mirrored
twin, where the deduplicator reports that its partner really did write, and
every other user line is settled by measurement like anything else.

That is the general shape to keep: an exception list must be oriented so a
wrong entry costs a redundant marker rather than a vanished line, and an entry
that asserts "something else stored this" has to be checked against what was
stored.

Markers are evidence, so they are removed with the rest when a complete remote
snapshot replaces a session: a marker left behind would tell a caller that
something is still there which the provider has stopped sending.

They also have to *survive* that path. A remote Claude snapshot is parsed by
the same local parser into a temporary database and then projected back out as
evidence records, so whatever the projection list omits is written during
normalization and discarded before anything durable sees it. Markers are in
that list — `PARSED_SESSION_KINDS`, everything this crate's parser writes —
which is deliberately separate from `FULL_SESSION_KINDS`, the set a remote
connector must supply for its snapshot to count as complete. A source plugin
cannot derive markers, so requiring them there would silently demote every
third-party connector to partial.

A compaction boundary states no size of its own, so a Claude
`compaction_boundary` payload carries `tokens_before_compact` taken from the
`cache_read_input_tokens` of the assistant message immediately before it.

`session_events.raw_kind` names the provider-native record or block an event
came from. Two very different records normalize to `kind = "tool_result"` — a
`tool_result` content block (`raw_kind = "tool_result_block"`) and a Claude
`type: "system"` subagent notification
(`raw_kind = "system_subagent_notification"`) — and `raw_kind` is what keeps
them apart without widening the `kind` vocabulary readers switch on.
Tool-result fidelity is a separate capability. The columns live on the
`session_events` rows whose `kind` is `tool_result`, and every one of them is
null when the provider does not record it — never a stand-in zero or a guessed
status, because a fabricated measurement reads exactly like a real one:

| Source | `payload_bytes` / `payload_hash` | `payload_truncated` | `call_index` / `event_index` | `result_status` | `event_source` | `error_signal` | `subagent_session_id` / `agent_id` |
|---|---|---|---|---|---|---|---|
| **claude** | ✓ (raw `content`) | ✓ (harness markers) | ✓ | ✓ | `tool_result`, `subagent_notification` | `tool_result.is_error`, `subagent_status` | ✓ (system subagent notifications; `agent_id` from a parent transcript's spawn result `toolUseResult.agentId`; sidechain user rows are not ingested) |
| **codex** | ✓ (raw `output`) | ✓ (harness markers) | ✓ | ✓ (settled at `task_complete`) | `function_call_output` | `exit_code`, `patch_apply`, `mcp_err` | – (no notification rail) |
| **cursor** | ✓ (raw block `content`) | ✓ (harness markers) | ✓ | ✓ | `tool_result` | `tool_result.is_error` | – (no notification rail) |
| **grok** | ✓ (raw line `content`) | ✓ (harness markers) | ✓ | ✓ (`unknown` with neither signal) | `function_call_output` | `tool_result.is_error`, `tool_status` | – (no notification rail) |
| **opencode** | ✓ (raw part `output`) | ✓ (harness markers) | ✓ | ✓ | `function_call_output` | `exit_code`, `tool_status` | – (no notification rail) |
| **muse** | ✓ (result `text`) | ✓ (harness markers) | ✓ | ✓ (`tool_batch.effect.terminal`, joined by call id) | `function_call_output` | `tool_batch.effect`, `exit_code` (`bash`) | – |

`payload_bytes` is the raw UTF-8 length of what the provider handed back —
a string payload as-is, any other JSON payload stable-stringified with sorted
keys — measured before the `text` column is materialized, and `payload_hash`
is the first 16 hex characters of that payload's sha256. Both match
relayburn's `stable_stringify` / `content_hash`, so a value measured on either
side compares equal rather than merely looking alike. `payload_truncated`
records that the *harness* had already cut the output, which is the difference
between "this tool returned 8 KB" and "this tool returned far more and 8 KB is
a floor".

Codex reports how a call ended out of band (`exec_command_end`,
`patch_apply_end`, `mcp_tool_call_end`), so its result rows are written with
`result_status = 'unknown'` and settled when the turn closes at
`task_complete`. End of file is **not** a turn boundary: a live rollout's last
turn can still receive the `exec_command_end` that fails one of its calls after
the bytes a sync read, so a partial read records the failures it saw and leaves
anything else `unknown`. Only `task_complete` can call a result a success.

Claude sidechain (`isSidechain`) rows are delegated traffic and every one is
captured, its event rows with `is_sidechain = 1`: the subagent's output, the
delegating agent's prompts to it, and the tool results it received. Its
`tool_result` blocks are tool results like any other, so a delegated thread's
parent chain and its tool calls' results are whole. Its user rows are the
delegating agent's rather than a human's, so they never become `history`, a
prompt, `first_prompt`, a control row or a user turn, and a subagent's usage
is charged to no prompt.

Cursor, Grok and OpenCode measure through the same
`ToolResultFacts::from_payload` helper, so the columns mean the same thing for
them. `event_source` says where the result was recorded, and that decides
whether it is a block of a user turn: a Cursor result is a Claude-shaped
`tool_result` block inside a message record, so it is `tool_result`; a Grok
`tool_result` chat line and the `output` of an OpenCode tool part are records
of their own (OpenCode's lives on the assistant message), so they are
`function_call_output`, like Codex's, and are not counted among a user turn's
blocks. `tool_status` is the provider's own terminal status on the call — an
OpenCode part's `state.status: "error"`, or a failed or cancelled `status` on
Grok's last ACP update for the call. OpenCode's non-zero `metadata.exit` is
named `exit_code` in preference to it, and Grok's own `is_error` on the result
line in preference to the ACP status. A Grok result with neither signal is
`unknown`, not `completed`: `updates.jsonl` can be missing, and a result line
alone does not say the call succeeded.

A result with nothing displayable in it — a silent command's empty string, a
structured payload carrying no text — is still recorded. `payload_bytes = 0` is
a measurement; dropping the row would lose the call's linkage and its place in
the ordering too.

Because the columns are nullable and the schema migration marks itself
complete, an upgraded install would otherwise keep skipping unchanged
transcripts on the sync fast path and leave every historical tool result null.
Plain `sync` therefore runs one backfill pass per provider, recorded in the
sync state, during which a transcript whose indexed tool results have no
`event_index` is re-read. Selecting files that way is narrower than
invalidating the whole stamp map, which would re-read the entire archive.

The generation is recorded only after a pass that both completed and covered
everything it discovered: every rollout root the database has indexed from was
reachable, and every transcript it found was read. A provider read that fails
is propagated rather than defaulted to an empty string, because an I/O or
UTF-8 failure reduced to `""` is indistinguishable from a file that genuinely
holds nothing. The walk indexes the rest of the tree and then reports the
failure, so the sync is classified as failed for that source rather than
reporting a complete cache it does not have.

Only a file that the walk would otherwise *skip* next time holds the pass
open — one whose recorded stamp still matches, which is the case where nothing
about the file will change to reopen it. A file with no stamp, or a stamp that
has moved, is revisited by the walk itself, so keeping the generation pending
would buy it nothing while keeping the per-session probe live, which re-reads
any session carrying a contributed null row on every sync.

The pass is bounded by a recorded generation rather than by "some row is still
null", and that distinction matters: `session_events` is keyed by
`(source, session_id)`, local and remote observations of one session share
that identity, and an adapter may contribute a tool result with no fidelity at
all. Re-reading the local transcript never populates a row that came from
somewhere else, so a null-row condition could stay true forever and re-read an
unchanged file on every sync without ever repairing it.
Evidence coverage is the hydration-side version of that matrix: what each
local parser writes, and therefore the `coverage` a completed local hydration
reports. It is declared per adapter (`ShallowSessionProvider::evidence_kinds`),
so a provider that grows a parser flips one entry and the reported capability
follows.

| Source | `history` | `session_event` | `tool_call` | `file_edit` | `relationship` | `capability` |
|---|---|---|---|---|---|---|
| **claude** | ✓ | ✓ | ✓ | ✓ | ✓ | `full` |
| **codex** | ✓ | ✓ | ✓ | ✓ | ✓ when the bounded child search is complete | `full` or `partial` |
| **cursor** | ✓ | ✓ | ✓ | ✓ | ✓ (from `<parent>/subagents/<child>.jsonl`; a `Task` block names no child) | `full` |
| **grok** | ✓ | ✓ | ✓ | ✓ | ✓ | `full` |
| **muse** | ✓ | ✓ | ✓ | ✓ | ✓ | `full` |
| **opencode** | ✓ | ✓ | ✓ | ✓ | ✓ | `full` |
| **devin** | ✓ | ✓ | ✓ | ✓ | – (the store records no parent/child session link) | `partial` |

### Per-message raw facts on `session_events`

The envelope facts a harness records per message or per API request, kept
verbatim on every event so a consumer can group, price and time turns without
re-reading the transcript. `stop_reason` is the provider's own wire string,
never a normalized enum, and its *absence* is the signal that a turn is still
in flight.

| Source | `request_id` | `stop_reason` | `agent_version` | `is_sidechain` | `is_meta` | `turn_id` |
|---|---|---|---|---|---|---|
| **claude** | ✓ (`requestId`) | ✓ (`message.stop_reason`) | ✓ (`version` / `sourceVersion`) | ✓ (`isSidechain`) | ✓ (`isMeta`) | – |
| **codex** | – | – | – | – | – | ✓ (`turn_context.turn_id`, carried to the next `turn_context`) |
| **opencode** | – | ✓ (last `step-finish.reason`, else message `finish`) | – | – | – | – |
| **muse** | ✓ (`response_id`) | ✓ (the step's `finish_reason`) | ✓ (`build.semver`) | – | – | ✓ (the run's `run_id`) |
| **devin** | ✓ (`metadata.request_id`) | ✓ (`metadata.finish_reason`) | ✓ (transcript `agent.version`) | – | – | – |
| **cursor**, **grok** | – | – | – | – | – | – |

A null is "the provider did not record it", which is not the same as `false`
or as an empty string: a Claude record with no `isSidechain` key stores null,
while `"isSidechain": false` stores `0`.

Usage is kept the same way. Claude writes one streamed response as several
records, each carrying the usage snapshot current when it was written;
`token_json` holds the request's settled blob on every one of its rows, and
`record_token_json` keeps a record's own `message.usage` only where settlement
replaced it (JSON `null` for a copy that carried none), so the bytes are spent
only on the copies that differ. `Message::raw_usage` returns the record's own
blob: `record_token_json` where it is set, else `token_json`.

Because of that, none of the six can answer "was this row indexed before the
facts existed?" -- a real record legitimately has no `request_id`, no
`stop_reason` and no `turn_id`, and Codex records none of the other three.
`raw_facts_version` answers it instead: the local parser stamps it on every
event it writes, so a full sync can pick out the transcripts whose rows predate
the facts and re-read them. It is bookkeeping rather than a provider fact and is
not part of the session-event evidence spec, so a row an installed source
adapter contributed is permanently unstamped.

That is why the column selects files but does not bound the work. Local and
remote observations of one session share `(source, session_id)`, so a contributed
row would otherwise hold an unchanged local transcript off the stamp fast path on
every sync while never being stamped itself. What ends the work is a per-provider
generation recorded in the sync state (`claude_raw_message_facts`,
`codex_raw_message_facts`), written only after a walk completes **and only when
every archive root the state already names was present on that run**, so the
backfill runs exactly once, an interrupted sync retries it, and a walk that
could not read the files it was meant to repair does not retire it. That check
is per file, not per root: a mount point exists whether or not anything is
mounted on it, and a partially mounted archive returns some of the paths the
state names and not others. A path this run did not see withholds the
generation **and** loses its stamp, so if it comes back it is read afresh rather
than skipped on a stamp nothing watched. Dropping the stamp is also what bounds
the deleted-file case: it costs one further sync, after which the path is no
longer one the state knows about. Removing the entry from the in-memory map is
not enough to achieve that — the checkpoint merge folds a run's keys over
what is on disk and has no way to express a delete, so a dropped path would
come back on every write. The run carries the removals as an instruction the
merge applies and then discards. A transcript that is enumerated but cannot be
read counts as unobserved too, not as an empty one — the parsers read with
`unwrap_or_default()`, so without that check a file that became unreadable
between the walk and the read would be stamped as seen. A root the state never knew about — an install
with no `.codex/archived_sessions` — is not a missing archive and does not hold
the pass open. Claude reaches a subagent
sidecar's rows through `session_relationships.evidence_locator`, because a
sidecar never gets a `sessions` row of its own.

Delegation is a separate capability, reported on every relationship result as
`capabilities.stableChildIdentity`:

| Source | Stable child identity | Agent type | Spawn time | Evidence locator |
|---|---|---|---|---|
| **codex** | always | ✓ | ✓ | ✓ |
| **opencode** | always | – | ✓ | ✓ |
| **claude** | sometimes | ✓ | ✓ | ✓ |
| **grok** | sometimes | ✓ | ✓ | ✓ |
| **muse** | always | ✓ | ✓ | ✓ |
| **cursor** | always | – | – | ✓ |
| **devin** | never | – | – | – |

OpenCode is `always` because a subagent session is a session in its own right
and its own record names the parent, in `session.parentID`. Nothing is
inferred from file names or ordering, so the edge is recorded with
`evidence_kind = "opencode_parent_id"` and `identity_status = "observed"`.

OpenCode is the one source whose four columns do not move together, which is
the point of reporting them separately: it names the parent and the spawn
time and keeps the evidence locator, but records no *type* for the child, so
`childAgentType` and `childAgentName` are always null and the capability says
so rather than promising a field the adapter never writes.

Grok is `sometimes` for the same shape of reason: a `subagents/` metadata
entry that records a child session id links to a child session in the normal
sessions tree, and one that does not is stored as unlinked evidence. The id is
never taken from the entry's file name. A `Task` call inside the transcript
names no child at all. See ["grok"](#grok).

Muse is `always` because every subagent writes its own
`subagent/<id>/session.jsonl` beside the parent, and that log's metadata
record names the child session. The edge is recorded with `evidence_kind =
"muse_subagent_log"`; the agent type, name and model come from the parent's
`task_stream_linked` (or `memory_reminder_child_session_linked`) record for
that log. See ["muse"](#muse).

Cursor is `always` because every subagent writes its own transcript at
`agent-transcripts/<parent>/subagents/<child>.jsonl`, and the top-level
session ids that layout names are the same directory and file names the
catalog already uses. The edge is recorded with `evidence_kind =
"cursor_subagent_dir"` and the child's file as its locator. The spawn itself —
a `Task` / `functions.Subagent` tool call, preserved as a `tool_calls` row —
names no child, so a call is not matched to the transcript it started. See
["cursor → Delegation"](#cursor).

Claude is `sometimes` because a subagent transcript carries the *parent's*
`sessionId` on every record; the child's own identity is the per-child
`agentId`, which only newer provider versions emit. When it is present the
child is indexed under it; when it is absent the delegation is recorded as
unlinked evidence and the child id is left null — it is never taken from the
`agent-<id>.jsonl` file name.

How each adapter works:

- **claude** — `$CLAUDE_CONFIG_DIR/projects/**/*.jsonl` (default
  `~/.claude/projects/**/*.jsonl`). Head for identity, `cwd`,
  branch, `version`, models and the first human prompt; tail for the last
  timestamp and the final branch. Meta rows, slash-command wrappers, bash
  wrappers and sidechain (subagent) turns are skipped when picking
  `first_prompt`. A subagent *sidecar* — an `agent-*.jsonl` file (flat beside
  the parent, or under `<session>/subagents/`) whose records all carry the
  parent's `sessionId` as `isSidechain` rows — is not a session of its own: it
  is detected in the head read and skipped, so a session is emitted once per
  run and its row keeps pointing at its own transcript. The layout decides the
  file's role, never an identity. A primary `<sessionId>.jsonl` made only of
  `isSidechain` rows — inline Task traffic from Claude Code versions that wrote
  it there — is that session's transcript: catalogued under the records'
  `sessionId`, with its sidechain assistant turns, `is_sidechain` and usage
  kept as evidence of it. A resumed or forked conversation is a new
  `<sessionId>.jsonl` that opens with a copy of its origin's records under the
  origin's `sessionId`: the session the file is named after owns it, its
  catalog row and metadata come from its own records, the copied records stay
  the origin's, and a `fork` edge with `evidence_ref = "inheritedSessionId"`
  names the origin. Two `sessionId`s in a primary transcript, neither of them
  its file name, are an identity conflict and fail that transcript. A
  transcript whose complete records
  parse as nothing is reported as a diagnostic rather than published under its
  file name; an empty one is simply not a session yet. The subagent workflow
  journal, `<session>/subagents/**/journal.jsonl`, is excluded by name before
  anything opens it — here and in the full sync walk alike. It records
  workflow orchestration (`started` / `result` lines), not a conversation, and
  no session, event, marker, cursor or continuity row is derived from it.
  `$CLAUDE_CONFIG_DIR/transcripts/` is deliberately **not** a Claude root —
  not enumerated, synced, hydrated or watched. Claude Code does not write
  there; oh-my-opencode's Claude-hook compatibility layer does
  ([`transcript.ts`](https://github.com/code-yeongyu/oh-my-openagent/blob/dev/packages/omo-opencode/src/hooks/claude-code-hooks/transcript.ts)),
  one `<OpenCode ses_* id>.jsonl` per *OpenCode* session, as `user` /
  `tool_use` / `tool_result` lines with top-level `content` and `tool_name` /
  `tool_input` / `tool_output`, and no `sessionId`, `uuid`, `cwd`, model or
  usage. A user's census of 5,004 such files in
  [tokscale#487](https://github.com/junhoyeo/tokscale/issues/487) found no
  `assistant` line and `usage` in only 15. This is characterized from those
  sources, not from a local copy of the directory. The session is already
  indexed, with full evidence, by the **opencode** adapter from OpenCode's own
  store; reading the copy as `claude` would publish each one twice under two
  sources with no project identity
  ([#208](https://github.com/AgentWorkforce/relayhistory/issues/208)). The
  accepted residual: a user who deletes their OpenCode store but keeps the
  wrapper transcripts gets those sessions indexed from neither.
- **codex** — `rollout-*.jsonl` under `$CODEX_HOME/sessions` and
  `$CODEX_HOME/archived_sessions` (defaulting under `~/.codex`). The first line
  is a `session_meta` record, which
  makes codex the richest source: originator, `cli_version`, git remote, initial
  commit, workspace roots and model all come from it. Both trees are catalogued
  the same way: archiving a thread moves its rollout from `sessions/` to
  `archived_sessions/` unchanged, and an archived thread is still the user's
  history, so it keeps its session id and evidence.

  Codex compresses a finished rollout in place to `rollout-*.jsonl.zst`, and
  writes it back out as plain JSONL when the session is resumed. A rollout is
  one transcript in either encoding: it is listed, stamped, keyed and
  catalogued under its `.jsonl` name (`raw_path` names the `.jsonl` even while
  only the `.zst` is on disk), and its records are read decompressed, so byte
  offsets and cursors describe the same records in both. While both files
  exist, the plain one is read. The change stamp measures the stored file, so
  compressing a rollout moves `source_stamp` once; the walk then resumes from
  the cursor it already holds, re-validated against the decompressed records,
  and writes no evidence again. A compressed rollout does not change after
  that, so later passes skip it on its stamp.

  Codex's `state_5.sqlite` and `thread_history_1.sqlite` under the same home
  provide a second local layout for paginated threads whose rollout is missing
  or shorter than its recorded projection offset. RelayHistory reads both stores
  read-only with pinned transactions and retains the native item ids. Complete
  rollouts remain primary. The SQLite layout has only a cumulative
  `threads.tokens_used` total, so it supplies one snapshot marker and no
  per-message usage. A newer store version, an incomplete pair or a store the
  process cannot read skips SQLite while rollout capture continues; the skip is
  a `SESSION_SOURCE_UNAVAILABLE` entry in `SyncReport::diagnostics` (and the
  `watch` tick's), printed on stderr only by the CLI. Recovery walks eligible
  threads newest-first in batches of 50 and resumes from a persisted sweep
  cursor, allowing every other provider to run between batches. The default
  eligibility window is 30 days; embedders can set
  `SyncOptions::codex_sqlite_max_age_days`, and processes can set
  `AI_HIST_CODEX_SQLITE_MAX_AGE_DAYS` (`0` disables the cutoff).

  An appended SQLite item preserves existing event row IDs when the stored events
  have no competing rollout record and the previous items, order and projection
  context still match. New turns, spawn edges and usage totals update their own
  records. Rewrites, potential rollout overlaps, and older stores without an
  item-prefix fingerprint use full replacement on a changed projection. This lets
  newly arrived rollout records take precedence and catches rewritten text and
  tools under unchanged native IDs. Consumers should identify evidence by its
  native identity across replacements. Selected hydration of
  a catalogued `sqlite:` locator reports `SESSION_SOURCE_UNAVAILABLE` if its store
  pair has disappeared.

  Overlap checks use native-message and timestamp indexes. A reconciliation reads
  its existing overlap claims once and tracks them in memory, avoiding repeated
  marker scans. This uses memory proportional to the conversation's claims; dense
  groups of identical messages at the same timestamp can still require many
  candidate checks. Existing overlap claims are revalidated first; new text
  matches check native message identities before falling back to legacy text matching.
  Legacy overlap claims suppress an item only while their referenced rollout
  evidence exists and remains eligible for that match.
  One conversation fingerprint is reused for retirement and normalization.
  The opt-in `sqlite_single_append_benchmark` creates temporary source and
  destination databases and times the end-to-end initial sync and one appended-item
  sync for a single conversation. Run
  `cargo test -p ai-hist --release --lib sqlite_single_append_benchmark -- --ignored --nocapture`.
  It defaults to 10,000 items and two repetitions. Set
  `AI_HIST_SQLITE_BENCH_ITEMS` and `AI_HIST_SQLITE_BENCH_RUNS` to vary the fixture.

  Repeated parent hydration reuses a restored child's content digest while its
  filesystem supplies a reliable, settled change time and its open-file identity
  matches. A bounded process-local cache periodically rechecks the bytes. Recent
  files and filesystems without trustworthy change times are hashed on every scan,
  so same-size rewrites with a restored modification time are detected.

  A rollout is a **delegated child thread** exactly when its `session_meta`
  carries a subagent marker (`thread_source` `subagent` or `guardian_review`,
  or the object form of `source.subagent`) *and* names a parent thread
  (`parent_thread_id`, `source.subagent.thread_spawn.parent_thread_id`, or a
  legacy `session_id` other than its own `id`). A child is left out of the
  catalog — exactly as the full sync leaves it out — and remembered in
  `observation_discovery_skips` so a rescan does not re-read it. Its evidence
  is stored under its own id behind a `delegated` edge to that parent. Every other
  rollout is a session under its `payload.id`, including a standalone
  guardian / auto-review thread that is marked `thread_source: "subagent"` but
  names no parent: the marker says what kind of agent wrote it, and with no
  parent to hang under, leaving it out would make its evidence unreachable.
  The rule reads only the rollout's own first record, so a child's
  classification does not depend on whether its parent's rollout has been
  captured yet: the edge is recorded from the child, and the parent's
  `delegated_descendants` reach it whenever the parent arrives.
<a id="cursor"></a>

- **cursor** — `~/.cursor/projects/<encoded-path>/agent-transcripts/<id>/<id>.jsonl`.
  The session id is the directory name and `cwd` is decoded from the project
  directory name; neither appears inside the file. The head read takes the
  first human prompt and the first readable turn time, the tail read takes the
  last assistant prose and the last readable turn time, and `models` comes from
  `message.model` for the builds that write one — an empty list means "not seen
  cheaply", never "no model". Full details, and what Cursor does **not** write,
  are below.

  A chat with **no** transcript is read from Cursor's own chat store instead,
  `~/.cursor/chats/<workspace-hash>/<id>/store.db`, with the same source and
  the same session id (the chat's directory name). A chat that has a
  transcript is never offered from its store, so no chat is cataloged twice.

  ### Cursor chat store

  Characterized from real `cursor-agent` 2026.11.11 and 2026.11.17 stores
  (November 2026); Cursor publishes no schema. The fixture
  `tests/fixtures/cursor/chat-store/store-only.sql` is synthetic.

  * SQLite in WAL mode, `meta(key, value)` and `blobs(id, data)`. Meta key `0`
    is hex-encoded JSON: `agentId`, `latestRootBlobId`, `name`, `mode`,
    `createdAt` and a `blobEncryptionKey` no observed store used.
  * Blobs are content-addressed (`id` is the SHA-256 of `data`). The root
    blob is protobuf: repeated field 1 lists the message blob ids in order;
    field 9 is the workspace `file://` URI, field 21 a message whose field 1
    is the cwd, field 22 the client (`cli`), field 26 the update time in ms.
  * Messages are JSON in the AI SDK shape: `role` `system`, `user`,
    `assistant` or `tool`, with `text`, `tool-call`, `tool-result` and
    `reasoning` blocks.
  * Newer builds write `meta.json` beside it with `cwd`, `createdAtMs`,
    `updatedAtMs` and `hasConversation`; `hasConversation: false` is no chat.

  Each message is rendered as the transcript record Cursor writes for it and
  parsed by the transcript parser. The system prompt and the leading
  `<user_info>` environment preamble are dropped, as the transcript drops them;
  `tool-call` becomes `tool_use` with its real id, a `tool` message becomes a
  user-role `tool_result`, `reasoning` becomes `thinking`. Each record's
  `message.id` is `cursor-blob:<blob id>`. A chat store is re-read whole when
  its stamp (store, `-wal` and `meta.json`) changes, and its session is
  rebuilt; there is no byte checkpoint. A closed chat has no `-wal`, and a
  read-only open would create one beside it, so such a store is opened
  `immutable=1`; a store with a `-wal` is opened read-only. A store that
  changes while it is read is dropped for that pass. A blob that is missing or
  not JSON (an encrypted one would read that way) is skipped and reported as
  `CURSOR_CHAT_STORE_BLOB_UNREADABLE` by hydration and in the sync output.
  A blob the root lists more than once is one message per occurrence. A
  shallow catalog read renders only the first and last 16 messages. An
  unchanged store is skipped on its stamp only while the destination still
  holds its evidence, except a store that rendered no records, which is saved
  as `<stamp>|no-evidence` and skipped until its stamp changes; any change to
  the stamp makes sync read the store again. A chat id filed under several
  workspaces is read from its most recently written store. When a chat gains a transcript, the transcript takes
  over the catalog row, and a hydration that still names the store is refused
  until discovery runs again.

  ### Cursor editor database

  The Cursor app (the editor, not the `cursor-agent` CLI) keeps every Agent
  conversation, a "composer", in its global state database,
  `<user dir>/globalStorage/state.vscdb`, where the user directory is
  `~/Library/Application Support/Cursor/User` on macOS, `~/.config/Cursor/User`
  on Linux and `%APPDATA%\Cursor\User` on Windows (resolved under the home
  RelayHistory is given). It often creates `agent-transcripts/<id>/` and never
  writes the `.jsonl`. A composer with no transcript and no chat store is read
  from this database, under the `cursor` source with the composer id as the
  session id and `cursor-editor:<db path>#<composer id>` as its locator and
  `raw_path`. A transcript, then a chat store, always comes first, so no
  conversation is cataloged twice; when one appears it takes the catalog row
  over, the editor stamp is dropped, and a hydration that still names the
  editor locator is refused until discovery runs again.

  Characterized from Cursor 2.x editor builds (November 2026; composer `_v` 14
  and 18, bubble `_v` 3); Cursor publishes no schema. The tests build
  synthetic databases (`src/ingest/cursor_store/editor/test_support.rs`).

  * SQLite in WAL mode. `cursorDiskKV(key TEXT UNIQUE ON CONFLICT REPLACE,
    value BLOB)` holds the conversations beside VS Code's `ItemTable`; a
    rewritten key is a replace and gets a new rowid.
  * `composerData:<id>` is JSON: `name`, `createdAt` and `lastUpdatedAt`
    (epoch ms), `workspaceIdentifier` (`id`, and `uri.fsPath` for a folder),
    `headerLog`, `fullConversationHeadersOnly` (often empty) and, on the
    oldest builds, whole bubbles in `conversation`.
  * `composerConvHeaders:<id>:<chunk>` holds the ordered headers
    (`bubbleId`, `type`, `createdAt`) in chunks of 256.
  * `bubbleId:<id>:<bubbleId>` is one message: `type` 1 the person, 2 the
    assistant; `text`, `createdAt` (ISO 8601), `thinking.text`, and
    `toolFormerData` for a tool call (`name` such as `run_terminal_command_v2`,
    `read_file_v2` or `edit_file_v2`, `toolCallId`, `params` and `result` as
    JSON strings, `status`). Cursor stores more bubbles than the conversation
    lists (abandoned branches); only listed ones are read.
  * `workspaceStorage/<workspaceIdentifier.id>/workspace.json` names the
    folder (`folder`, a `file://` URI) when the composer records none; a
    multi-root workspace names no folder and gets no cwd.

  The conversation's order is the header chunks, else the inline headers,
  else the inline bubbles, else every bubble row by creation time. A
  `headerLog` with `chunkCount` and `count` declares the extent: exactly
  chunks `000000` up to `chunkCount` are read (a chunk past it is an older
  generation and is ignored) and the first `count` headers in them. A
  declared chunk that is missing or not a header array, fewer headers than
  `count`, or a listed bubble that is missing or unreadable makes the read
  **incomplete**: what was readable is indexed, but sync saves no stamp for
  it and tells the sweep it did not read everything (so it is read again next
  pass), and hydration reports `CURSOR_EDITOR_CONVERSATION_INCOMPLETE`. A
  composer with no header log reads every chunk it has. The headerless layout
  is ordered by SQLite from each payload's `createdAt`, so only rowids leave
  SQLite and each payload is brought into memory once as it is rendered; a
  shallow preview of that layout renders nothing and leaves it to the full
  read. Each bubble
  is rendered as a transcript record and parsed by the transcript parser:
  person text as a user `text` block, thinking as `thinking`, a tool call as
  `tool_use` with its real id followed by a user-role `tool_result` when the
  bubble holds a result (`is_error` when `status` is `error`). Each record
  carries the bubble's creation time as its `timestamp` and
  `message.id = cursor-bubble:<bubbleId>`. A bubble the conversation lists
  that is missing or not JSON is skipped and reported as
  `CURSOR_EDITOR_BUBBLE_UNREADABLE` by hydration. The composer `name` is the
  session title.

  The database is shared by every composer and written constantly while
  Cursor runs, so its file stamp says nothing about one conversation. Each
  composer is stamped from its own rows, through the key index alone: the
  `composerData` rowid and a hash of its value, and the count, highest rowid
  and rowid total of its `bubbleId:` and `composerConvHeaders:` rows. Sync
  (state key `cursor_editor_composers_v1`) and discovery re-read a composer
  only when its stamp moves, then rebuild its session whole; a composer with
  no bubbles is not a session. Sync reads, rebuilds and commits one composer
  at a time, so a first import holds one conversation in memory, and an
  interrupted pass keeps what it committed and leaves the rest unstamped. The database is opened read-only with a 2 s
  busy timeout, inside one read transaction; with Cursor closed (no `-wal`)
  it is opened `immutable=1` so nothing is created beside it, and a read that
  raced a writer is dropped for that pass. The watcher follows
  `state.vscdb` and its sidecars only, not the rest of `globalStorage`.

  ### Cursor record shapes

  Cursor publishes no schema for this file, so the shapes below were
  characterized from public descriptions of real transcript corpora rather than
  from Cursor's documentation. **Sources are cited per field, and nothing here
  was verified against a real Cursor install on the machine this was written
  on** — see "Verification status" at the end of this section.

  A record is a bare object with the role at the **top level**:

  ```jsonl
  {"role":"user","message":{"content":[{"type":"text","text":"<timestamp>Wednesday, Sep 16, 2026, 3:37 PM (UTC-4)</timestamp>\n<user_query>ship it</user_query>"}]}}
  {"role":"assistant","message":{"content":[{"type":"text","text":"Reading the file."},{"type":"tool_use","name":"Read","input":{"path":"CHANGELOG.md"}}]}}
  {"role":"assistant","message":{"content":[{"type":"turn_ended","status":"success"}]}}
  ```

  There is no `message.role` and no record `type` — reading the role from the
  Claude Code nesting finds nothing and labels every turn as unknown. Older
  rows carry `message.content` as a bare string with no framing at all.

  | Field | Status | What RelayHistory does |
  |---|---|---|
  | top-level `role` | **Corroborated** by several independent adapters | Drives `session_events.role`; `user` turns also become `history` rows |
  | `message.content` as an array of blocks | **Corroborated** | Each block becomes one `session_events` row |
  | `message.content` as a bare string | **Corroborated** (the shape the pre-existing parser was written against) | Normalized into one synthetic `text` block |
  | `{"type":"text","text"}` | **Corroborated** | `session_events.kind = 'text'` |
  | `{"type":"tool_use","name","input"}`, **no `id`** | **Corroborated**; one report of `"id": null` in the CLI | `session_events.kind = 'tool_use'` plus a `tool_calls` row, keyed on the record's byte offset because there is no provider id |
  | `{"type":"turn_ended","status"}` | **Corroborated** | Skipped: it is a marker, and no `session_events.kind` honestly fits it |
  | `<timestamp>…</timestamp>` in the human turn's text | **Corroborated**; a localized human string, e.g. `Wednesday, Sep 16, 2026, 3:37 PM (UTC-4)` | Parsed explicitly (English month, 12- or 24-hour clock, required `(UTC±H[:MM])`), **only out of a human turn's own `text` blocks**. The records answering that turn inherit it |
  | `<user_query>…</user_query>` in the human turn's text | **Corroborated** | Stripped, so the stored prompt is what the person typed |
  | `message.model` | **Not written** by any reported build | Recorded if a build ever writes it; otherwise `models` is empty and the matrix says unavailable |
  | `message.usage` | **Not written** by any reported build | Same: recorded when present, never synthesized |
  | `{"type":"tool_result",…}` | **Not written** — "not one line of tool output is persisted" | Parsed when present; the observed corpus produces none |
  | `{"type":"thinking",…}` | **Not written** by any reported build | Parsed when present |
  | record `timestamp` field | **Not written** | Preferred over the injected tag when present |
  | `sessionId`, `cwd`, `gitBranch` inside the file | **Not written** | Taken from the path layout instead; `git_branch` stays null |
  | `parentMessageId`, `isSidechain`, `message.id` | **Not written** (an early adapter assumed these and was rejected against a real corpus) | `message.id` is used if present; the rest are not read |

  Tool names come in three dialects across Cursor versions and served models,
  and all three are classified: the unprefixed set (`Read`, `Grep`, `Glob`,
  `Shell`, `AwaitShell`, `Write`, `StrReplace`, `Delete`, `EditNotebook`,
  `ReadLints`, `TodoWrite`, `Task`, `SwitchMode`, `WebSearch`, `WebFetch`,
  `GetMcpTools`, `CallMcpTool`, `FetchMcpResource`, `GenerateImage`), the
  `functions.*` namespaced set used by GPT-served models (including
  `functions.ApplyPatch`, `functions.rg` and `functions.Subagent`), and an older
  snake_case set (`edit_file`, `search_replace`, `run_terminal_cmd`,
  `codebase_search`). `Write`, `StrReplace`, `ApplyPatch`, `Delete` and
  `EditNotebook` (plus their namespaced and snake_case spellings) produce
  `file_edits` rows. `ApplyPatch` is the awkward one: its `input` is the patch
  **text**, not an object, so the file paths come out of the patch headers and
  the line counts come from the same `count_patch_text` the Claude parser uses.
  One patch routinely rewrites several files, so it produces **one `file_edits`
  row per file**, each keyed `<tool_use_id>#<path>` and carrying only that
  file's slice of the patch — the same shape the Codex `patch_apply_end` path
  uses — under a single `tool_calls` row whose `target` names the first file.
  `StrReplace` carries old/new strings rather than a diff, so its edit is
  recorded with no line counts rather than guessed ones. `Shell` records only
  the command string, so no file is attributed to it.

  ### Identity and re-reads

  Because Cursor writes no record uuid and no `tool_use` id, every
  `session_events.event_uid`, `tool_calls.tool_use_id` and
  `file_edits.tool_use_id` is derived from the record's **byte offset** in the
  file. An offset is stable across an incremental read, a whole-file re-parse
  and a re-hydration, and it resets exactly when Cursor rewrites the file —
  which is also when the byte cursor resets. This is what makes a repeat read
  upsert in place instead of duplicating.

  Stability *within* a generation is not enough, though, because a rewrite
  reuses those offsets for different records. Any read that starts at offset 0
  — a first sight of the file, a Cursor rewrite, or the one re-read a retired
  state key forces after a parser upgrade — is therefore a **rebuild**: it
  clears the session's `history`, `session_events`, `tool_calls` and
  `file_edits` together, inside the writing transaction, before indexing.
  Upserting on top would leave every row the previous, longer generation wrote
  past the new end of the file, so the session would keep tool calls and edits
  it never made. Targeted hydration always re-reads the whole transcript, so it
  always rebuilds.

  `history` additionally cannot be upserted even within a generation: a
  prompt's identity is `(source, timestamp_ms, prompt)`, and a turn with no
  readable time is stamped with a file mtime that moves on every append. Plain
  `sync` therefore inserts prompts only for records at or after the offset it
  resumed from, except on a rebuild, where it re-inserts all of them.

  Only newline-terminated records are indexed, matching `CompleteJsonlReader`
  and `complete_jsonl_records`. A record Cursor has flushed but not yet
  terminated is left alone: publishing it would put evidence at a byte offset
  the checkpoint does not consider consumed.

  For the same reason, indexing stops at the byte position the scan consumed
  through. Cursor writes continuously, so it can append between the scan and
  the whole-file read; those bytes are past the checkpoint this run commits, so
  indexing them would publish evidence the next sync reads again from the
  checkpoint — and an untimed prompt re-read after the mtime moved is a
  duplicate, not an upsert. The append is picked up by the next sync instead,
  from the offset that still points at it.

  An incremental read also leaves the timestamps of records it is merely
  re-reading alone. The mtime moves on every append, and it is the fallback
  stamp for a record with no recorded time, so re-deriving it for an older
  record would silently redate evidence stored under a different one — and
  since `history` rows before the resumed offset are deliberately not
  rewritten, the event would end up disagreeing with the prompt of its own
  turn. Only records at or past the resumed offset take the current mtime;
  earlier untimed records keep the stamp they already have.

  A transcript that cannot be read — it vanished between the scan and the
  index, or it is not valid UTF-8 — **fails** the sync. It is not indexed as an
  empty session. That matters because the rebuild has already deleted the rows
  it is about to recreate: swallowing the read error would commit an empty
  session and advance the byte checkpoint past content nobody read. The error
  rolls the whole transaction back, including the checkpoint, so the next sync
  retries the same offset.

  A rebuild also **replaces** both ends of `sessions.first_activity_ms` /
  `last_activity_ms`, and `sessions.last_assistant_text`, rather than merging
  into them. The usual merge widens the window and keeps whatever prose it
  already had, which is right for an incremental read that saw only the tail —
  but a `MAX()` can never retract an endpoint an earlier, prompt-only parser
  derived from the file mtime, because a real recorded timestamp is almost
  always smaller than it; and a rebuild that has just re-read the whole source
  and found no assistant prose would otherwise leave the catalog quoting a
  reply the transcript no longer contains.

  ### Timestamps

  No prompt or event is stamped with the file mtime unless its turn carried no
  readable time. When that happens, targeted hydration reports a
  `CURSOR_TIMESTAMP_FROM_MTIME` diagnostic naming the fallback; it is never
  silent. Shallow discovery reports `first_activity_ms` from the first readable
  turn time and leaves it `null` when the build wrote none, and
  `last_activity_ms` falls back to the mtime.

  A **human turn** opens a new turn, so it replaces the inherited time even
  when it has none of its own; everything answering that turn inherits. An
  undated human turn that kept the previous turn's time would be dated to a
  conversation that had already ended, and — worse — would look dated, so the
  mtime fallback would never fire and the diagnostic would never be reported
  for a transcript that plainly needed it.

  The `role` alone does not identify a human turn. Cursor writes tool results
  back as **user-role** records, and a user record carrying only a
  `tool_result` — or only a marker such as `turn_ended` — answers the turn that
  is already open rather than starting a new one. A user record is treated as a
  human turn only when it carries a `text` block; the rest inherit, unless they
  carry a recorded time of their own. Treating every user record as a new turn
  sent tool results to the mtime, dating a result hours after the call it
  answers and putting the two halves of one exchange in disagreement.

  The tag is a clock only where Cursor's client puts it: in the text a person
  submitted. It is not a field, so the same characters can appear in an
  assistant reply — a model explaining this format, quoting the turn it is
  answering, or reading a log back — and that is prose. Scanning every role's
  blocks for it let such a reply supply a turn time, which re-dated that record
  and every record after it until the next turn, and suppressed the mtime
  fallback that should have fired. Shallow discovery ran the same scan, so the
  same prose also moved `first_activity_ms` and `last_activity_ms` and re-sorted
  the session in the catalog. Both paths now share one rule
  (`cursor::injected_turn_time`): the tag is read only from a `text` block of a
  **`user`** record. A record `timestamp` field, when a build writes one, is a
  real provider field and is believed whatever the role.

  What no rule can separate, because nothing in the record does, is a person
  who pastes a transcript containing the tag — the same ambiguity recorded
  below for Cursor's hooks and rules, which inject turns structurally identical
  to human prompts.

  The session's activity window covers every record a pass stamps **and stores
  evidence for**, not only the ones that carried a recorded time. An undated
  turn still produces events, at the mtime, so leaving it out of the window made
  `sessions.last_activity_ms` claim a recency older than the session's own
  newest event — and the session then sorted behind siblings that were
  genuinely older. Where a time was recorded it is still the one used, so a
  fully dated session reports its recorded times rather than the file mtime.

  Two kinds of record stay out of the window. One that stores nothing — a
  `turn_ended` marker is the whole record — has no event to be the recency
  *of*, and on a re-read it also has no stored event to recover its original
  time from, so it fell back to the *current* mtime and dragged the window to
  "now" on every single sync. And a record before the resumed offset whose
  original stamp cannot be recovered at all is stamped with a guess; a guess is
  not evidence of when anything happened, so it does not set the window either.

  ### Delegation

  Grok's `summary.json` may mark a session with `session_kind: "subagent"`
  without naming its parent. Discovery and full sync retain that native kind
  on the catalog row. Root-only listings (`exclude_delegated`) omit an
  explicitly marked Grok subagent even when no relationship edge can be
  established; unfiltered listings and direct session reads still include it.
  A summary without that marker remains a root unless an observed delegation
  edge says otherwise. The shallow reader takes this fact from `summary.json`
  and does not search transcript prose to guess a parent.

  Cursor writes each subagent's transcript at
  `agent-transcripts/<parent>/subagents/<child>.jsonl` (verified against Cursor
  IDE transcripts from October 2026). The full walk, path-scoped ticks and
  targeted hydration all list it as its own session under its file stem, with
  the parent's decoded project as its `cwd`, and record a `delegated` edge
  `<parent> → <child>` with `evidence_kind = "cursor_subagent_dir"`. A child
  transcript opens with the delegated prompt framed as a `<user_query>`, so
  that prompt is the child's `first_prompt` and `history` row. Hydrating a
  parent with `include_related` records an edge for every transcript under its
  `subagents/`. Neither file names the other: the child's records carry no
  parent id, and the parent's `Task` / `functions.Subagent` calls — recorded as
  ordinary `tool_calls` rows — carry **no child transcript id**, so a call is
  not matched to the transcript it started; targeted hydration still reports
  `CURSOR_SUBAGENT_SPAWN_UNLINKED` for those calls.

  ### Verification status

  Cursor was not installed on the machine this adapter was written on, so no
  real `~/.cursor/.../agent-transcripts/*.jsonl` was read. The fixtures under
  `crates/ai-hist/tests/fixtures/cursor/` reproduce the shapes described by the
  sources below; `extended-unverified.jsonl` is named so nobody mistakes it for
  evidence about Cursor.

  Sources consulted (all public, September 2026):

  - [agitHQ/agit PR #165](https://github.com/agitHQ/agit/pull/165) — the
    strongest source: an adapter built to a shape histogram over **104 real
    transcripts** (60 sessions + 44 subagents; 5,335 records, 11,162 content
    blocks) from **Cursor IDE 3.13.25**. Origin of "bare `{role, message}`,
    id-less `tool_use`, `turn_ended`, no `tool_result`/`thinking`/`timestamp`/
    `model`/`usage`", and of `ApplyPatch` taking patch text directly.
  - [agitHQ/agit PR #118](https://github.com/agitHQ/agit/pull/118) — the
    rejected predecessor. Useful as a negative result: it assumed an
    Anthropic-shaped `{role, type, message:{id, model, usage}, parentMessageId,
    isSidechain, timestamp}` record and was rejected because *none* of those
    fields exist in a real transcript.
  - [clickety-clacks/engram issue #19](https://github.com/clickety-clacks/engram/issues/19)
    — independent confirmation of `role` + `message.content[]` with `text` and
    `tool_use` blocks and no top-level `type`/`session_id`.
  - [ArcadeAI/safeword issue #4594](https://github.com/ArcadeAI/safeword/issues/4594)
    — independent confirmation that `role` is top-level and `message` has no
    `role`, measured against a real 564 KB transcript (76 user, 333 assistant).
  - [nixfred/infomarchy PR #34](https://github.com/nixfred/infomarchy/pull/34)
    — the `<timestamp>` tag, its exact wording
    (`Wednesday, Sep 16, 2026, 3:37 PM (UTC-4)`), the warning that `Date.parse`
    drops the offset on some builds, the `turn_ended` end-of-turn marker, and
    that hooks/rules inject turns indistinguishable from human prompts.
  - [entireio/cli `agent/cursor`](https://pkg.go.dev/github.com/entireio/cli/cmd/entire/cli/agent/cursor)
    — the `Write`/`StrReplace` file-modification pair, and that `Shell` records
    only a command string.
  - [fitchmultz/pi-cursor-sdk evidence, 2026-08-02](https://github.com/fitchmultz/pi-cursor-sdk/blob/main/docs/evidence/cursor-system-prompts-2026-08-02/README.md)
    — the full 19-tool inventory in both the unprefixed and `functions.*`
    dialects.
  - [cavi-ai/secure-agent PR #104](https://github.com/cavi-ai/secure-agent/pull/104)
    and [microsoft/AI-Engineering-Coach PR #264](https://github.com/microsoft/AI-Engineering-Coach/pull/264)
    — independent confirmation of "no timestamps, no tool results, no token
    usage, no model ID", and of the `subagents/` sidecar directory.
  - [kenn-io/agentsview issue #1627](https://github.com/kenn-io/agentsview/issues/1627)
    — reports `"id": null` on `tool_use` blocks in the CLI JSONL and absent
    tool results.

  **Checklist for a maintainer who has Cursor installed.** Run a short agent
  session, then against
  `~/.cursor/projects/*/agent-transcripts/<id>/<id>.jsonl`:

  1. `jq -r 'keys|join(",")' … | sort -u` — confirm the top-level key set is
     exactly `role,message` (and record any extra key).
  2. `jq -r '.message|keys|join(",")' … | sort -u` — confirm `content` is the
     only key, or capture `id`/`model`/`usage` if your build writes them.
  3. `jq -r '.message.content[]?.type' … | sort | uniq -c` — capture the real
     block-type histogram; confirm whether `tool_result` or `thinking` ever
     appear.
  4. `jq -r '.message.content[]? | select(.type=="tool_use") | .name' … | sort | uniq -c`
     — capture the real tool-name dialect for your model.
  5. `jq -r '.message.content[]? | select(.type=="tool_use") | .id' … | sort -u`
     — confirm ids are absent or null.
  6. `grep -c '<timestamp>' <file>` and eyeball one tag — confirm the wording
     and offset format in your locale.
  7. Delegate to a subagent and check whether
     `agent-transcripts/<id>/subagents/` exists and whether the parent's `Task`
     block names the child.

  Anything that comes back different should replace the matching row in the
  table above, move the fixture out of `extended-unverified.jsonl`, and update
  the capability matrix.
<a id="grok"></a>

- **grok** — `~/.grok/sessions/<encoded-path>/<id>/`. Identity, `cwd` and
  branch come from `summary.json`; the first prompt comes from the head of
  `chat_history.jsonl`, skipping synthetic reminder turns; both activity
  timestamps come from the first and last record of `updates.jsonl` when it is
  there, and from `summary.json`'s `created_at` / `updated_at` when it is not.
  Full hydration reads the whole directory — transcript, update stream,
  signals, compaction checkpoints and subagent metadata — plus whatever the
  Grok home's process-wide `logs/unified.jsonl` usage log gained since the last
  pass. Details below.

  ### What Grok writes, and where relayhistory reads it

  A Grok Build session directory holds `summary.json`, `updates.jsonl`,
  `chat_history.jsonl`, `system_prompt.txt`, `prompt_context.json`,
  `tool_definitions.json`, `plan.json`, `rewind_points.jsonl`, `signals.json`
  and `feedback.jsonl`, plus the directories `compaction_checkpoints/` and
  `subagents/`. Current builds also write `events.jsonl` beside
  `summary.json`. RelayHistory reads six of the session files, reads
  `events.jsonl` only when `summary.json` is absent,
  and ignores the rest. Outside the session directory, the Grok home
  (`GROK_HOME`, else `~/.grok`) holds `logs/unified.jsonl`, one append-only log
  every Grok process writes per-inference usage to; it is read as a second
  Grok source (see "Usage" below).

  **`chat_history.jsonl` has the content; `updates.jsonl` has the time.** Grok's
  own guide calls `updates.jsonl` "the authoritative conversation log that
  drives `/resume`", and `chat_history.jsonl` carries no timestamps at all, so
  the two are joined:

  1. A record that carries its own `timestamp` uses it. The documented Grok
     Build shape has none; an older layout does.
  2. Tool calls and results join **by id** — `tool_calls[].id` and
     `tool_result.tool_call_id` against `toolCallId` on a `tool_call` /
     `tool_call_update` row. Exact.
  3. Prose joins **by ordinal**: the *n*-th non-synthetic `user` record takes
     the time of the *n*-th `user_message_chunk` group, and likewise
     `assistant` prose against `agent_message_chunk` and `reasoning` summaries
     against `agent_thought_chunk`. Consecutive rows of one kind are one group,
     because Grok streams a message in chunks.
  4. What is left takes its turn's `turnStartMs`, then the nearest preceding
     record's time, then `summary.json`'s `created_at`. Every step below an
     exact match is counted and reported as a `GROK_TIMESTAMP_FROM_TURN`
     hydration diagnostic.

  An update kind this parser does not interpret (`plan`, `hook_execution`,
  `retry_state`) is **not** a boundary in that join. Grok interleaves those
  rows into a streaming message, and counting one as a break would split the
  message into two groups — after which every later ordinal join reads one
  group too far and hands the next message somebody else's timestamp. Such a
  row still bounds the session's activity; it just does not divide it.

  **No timestamp is derived from a record's position in the file.** Until this
  landed, Grok prompt *n* was stamped `created_at + n` milliseconds: a
  fabricated ordering, in a ledger whose value is that it does not fabricate.
  A session with no update stream and no record timestamps now gives its
  events the one time Grok did record, and says so, rather than spreading them
  a millisecond apart.

  ### Record shapes

  | Field | Status | What RelayHistory does |
  |---|---|---|
  | `chat_history.jsonl` line = `{"type", "content"}` | **Corroborated** by Grok's own user guide and three independent adapters | One `session_events` row per record |
  | types `system`, `user`, `assistant`, `tool_result`, `backend_tool_call`, `reasoning` | **Corroborated** | `user` → user/text + `history`; `assistant` → assistant/text; `reasoning` → assistant/thinking; `tool_result` → tool_result; `system` → a `system` marker |
  | `user` prompt wrapped in `<user_query>…</user_query>` | **Corroborated** | Stripped, so the stored prompt is what the person typed |
  | `synthetic_reason` on a `user` record | **Corroborated** | Kept out of `history` (unchanged) **and** out of `session_events`; recorded as a `synthetic_turn` marker carrying the reason, because nobody typed it |
  | `assistant.model_id` | **Corroborated** | `session_events.model`, and `sessions.models_json` |
  | `assistant.tool_calls[] = {id, name, arguments}` | **Corroborated**; explicitly *not* an OpenAI `function` wrapper | One assistant/tool_use event and one `tool_calls` row each, keyed on the provider's `id` |
  | `tool_result = {tool_call_id, content}` | **Corroborated** | A tool_result event paired to the call by id |
  | `tool_result.is_error` | **Inferred** — the failure signal is documented on the ACP `tool_call_update` `status` | Both are read; either marks `tool_calls.is_error` |
  | `reasoning.summary` / `reasoning.encrypted_content` | **Corroborated** ("reasoning is encrypted_content") | The summary is the thinking text; an encrypted-only record becomes an `encrypted_reasoning` marker and is never given invented text |
  | `updates.jsonl` envelope `{timestamp, method, params:{sessionId, update:{sessionUpdate,…}, _meta:{eventId, agentTimestampMs}}}` | **Corroborated** by three independent adapters | The timing source for the join; `eventId` also becomes the event's identity |
  | `params._meta.eventId` is **not unique** | **Stated by tokscale** ("Grok reuses it across usage records", `sessions/grok.rs`) | The first message group carrying an id keeps `ev:<id>`; each later one is `ev:<id>#<n>` (`#1`, `#2`, …), so two messages never share an identity and an append never renames a stored one |
  | `params.update._meta.modelId` | **Read by tokscale** (`extract_model_id`); not seen in a public sample | The turn's model: written as `model` in the turn's `token_json` and added to `sessions.models_json` |
  | `turn_completed.usage.modelUsage` with one key | **Read by tokscale** | The turn's model when no row carried `_meta.modelId`; a map with several keys names no single model |
  | envelope `method` `session/update` **or** `_x.ai/session/update` | **Corroborated** | Both read; the method is not required to be either |
  | kinds `user_message_chunk`, `agent_message_chunk`, `agent_thought_chunk`, `tool_call`, `tool_call_update`, `plan`, `turn_completed`, `hook_execution`, `retry_state` | **Corroborated** | The first five and `turn_completed` are read; the rest are counted and reported as `GROK_UPDATES_ROWS_UNREAD` |
  | `timestamp` in epoch **seconds**, `agentTimestampMs` in **milliseconds** | **Corroborated** | A field named `…Ms` is read as milliseconds; a bare `timestamp` is scaled if it is below 10¹² |
  | `turnStartMs` | **Stated in [#167](https://github.com/AgentWorkforce/relayhistory/issues/167)** from burn #489; not seen in a public sample | Read from `params.update`, `params._meta` or the envelope; the turn's fallback time |
  | `turn_completed.totalTokens` | **Stated in #167**, and corroborated as a `turn_completed`-borne total | `token_json = {"context_total_tokens": n, "source": "updates.jsonl"}` on the turn's last assistant message |
  | `turn_completed.usage.{inputTokens, outputTokens, cachedReadTokens, reasoningTokens, costUsdTicks, modelUsage}` | **Observed** on a Grok Build install: `cachedReadTokens` is less than `inputTokens`, `reasoningTokens` is less than `outputTokens`, and `totalTokens` equals `inputTokens + outputTokens` (input includes cache reads, output includes reasoning) | Stored verbatim under `usage` in the turn's `token_json`, beside the context snapshot; normalized as `per-request` usage. See "Usage" below |
  | `summary.json` `info.id`, `info.cwd`, `info.model`, `git_root_dir`, `head_branch`, `created_at`, `updated_at` | **Corroborated** | Identity, project, branch, model and the fallback timestamps |
  | `summary.json` `current_model_id`, `model_id` | **Observed**: `current_model_id` is a top-level key, not under `info` (`info` is `id` and `cwd`). These summaries do not write `model_id` | The session's model when no transcript record or turn named one, after `info.model`. The top level and `info` are both still tried |
  | `events.jsonl` `model_id`, `session_id`, `ts`, `type`, `phase`, `turn_number`, `session_relationship` (first 500 lines) | **Observed**: the file sits beside `summary.json` in current session directories. `turn_started` rows carry `model_id`, `session_id`, `turn_number`, and `session_relationship` | Only when `summary.json` is absent: `model_id` is the model fallback and the earliest `ts` the `created_at` fallback. `session_id` is **not** taken as identity — the directory name already is the session id, and a file appearing later must not rename the session. Lines that do not parse are skipped: this is a metadata fallback, not evidence |
  | `summary.json` parent-session references for forked/restored sessions | **Observed**: `summary.json` has no key whose name contains parent, fork, resume, or origin. The relationship is `events.jsonl` `session_relationship` on `turn_started` rows, a string; the only value observed is `primary` | **Not read.** The summary file does not carry a parent id, and `primary` is not one |
  | `signals.json` `contextTokensUsed`, `turnCount`, `compactionCount` | **Stated in #167**; the guide says the file holds "token usage and tool/turn counters" | A `signals` marker whose `detail_json` is the file verbatim |
  | `signals.json` `totalTokensBeforeCompaction` | **Read by tokscale** (`effective_total_from_signals`) | Named in the `signals` marker's text beside `contextTokensUsed`, and kept verbatim in its payload. Not reconciled against anything: reconciling totals across a compaction is accounting, which is burn's. tokscale also reads a model id from this file, under a key nothing public names, so it is not read |
  | `<GROK_HOME>/logs/unified.jsonl` per-inference rows | **Observed** on a Grok Build install. A usage row is `msg` `shell.turn.inference_done`, with top-level `sid`, `ts` (ISO-8601, fractional seconds, `Z` offset), `pid`, and `ctx` counters `prompt_tokens`, `cached_prompt_tokens`, `completion_tokens`, `reasoning_tokens`. `sid` equals the session directory name and `summary.json` `info.id`. There is no model id; `ctx.model_elapsed_ms` is a duration. Other `msg` values are process logs | See "Usage" below |
  | `prompt_context.json` | **Corroborated** ("inputs the system prompt was rendered from") | A `prompt_context` marker with the path, SHA-256 and size. The AGENTS.md body is never copied into the database |
  | `compaction_checkpoints/<entry>` | **Corroborated** as a directory; the entry's own fields are **unverified** | One `compaction_boundary` marker per entry, timed from `created_at`/`timestamp`/`turnStartMs` or the entry's numeric file name, with the parsed file in `detail_json` |
  | `subagents/<entry>` | **Corroborated** as "per-subagent metadata; child sessions live in the normal sessions tree"; the entry's own fields are **unverified** | One `session_relationships` row per entry, `evidence_kind = "grok_subagent_dir"` |
  | `system_prompt.txt`, `tool_definitions.json`, `plan.json`, `rewind_points.jsonl`, `feedback.jsonl` | **Corroborated** as present | Not read |

  Tool names observed by burn #489 are `Shell`, `Read`, `Write`,
  `StrReplace`/`Edit`, `Grep`, `Glob`, `Task`, `WebSearch`/`WebFetch` and
  `CallMcpTool`. `Write`, `StrReplace`, `Edit` and their snake_case and
  `functions.`-namespaced spellings produce `file_edits` rows; the edit is
  recorded when the call is made, as it is for Claude, so a call that later
  failed is a `file_edits` row whose `tool_calls` row carries `is_error`.
  `Shell` records only its command, so no file is attributed to it.

  ### Usage: a context proxy, plus per-turn usage when the build writes it

  Older Grok builds log **no per-turn input/output token counts** (burn #489).
  The token fact every build records is `updates.jsonl`'s `totalTokens`, stored as
  `{"context_total_tokens": n, "source": "updates.jsonl"}` on that turn's last
  assistant event — its last message, or, for a turn answered entirely with
  tool calls, its last tool use — so a consumer can see both the number and
  what it is. It is a context-window snapshot: it
  **decreases** after a compaction, and summing it across turns is meaningless.
  A session with no turn carrying a breakdown therefore reports
  `GROK_USAGE_CONTEXT_PROXY_ONLY`. Nothing here estimates tokens — that is
  burn's job, from its own estimator and `xai` pricing.

  Recent builds *do* write a `turn_completed.usage` breakdown (`inputTokens`,
  `outputTokens`, `cachedReadTokens`, `reasoningTokens`, `totalTokens`,
  `costUsdTicks`, `modelUsage`). Two community adapters reported it and
  tokscale reads it in production, so it is recorded — verbatim, under `usage`
  in the same `token_json`, beside the snapshot and never added to it — and
  `crate::usage` normalizes it as `per-request` usage (see
  `docs/usage-accounting.md`). A `usage` object holding only `totalTokens` is
  still the snapshot under another name. A session where only some turns carry
  a breakdown reports `GROK_USAGE_PARTIAL` instead; one where every turn does
  reports no usage caveat.

  **Per-inference usage from `logs/unified.jsonl`
  ([#212](https://github.com/AgentWorkforce/relayhistory/issues/212)).**
  Recent builds write every inference's token breakdown to one process-wide,
  append-only log in the Grok home, `<GROK_HOME>/logs/unified.jsonl`
  (`~/.grok/logs/unified.jsonl` when `GROK_HOME` is unset). It is a second
  Grok source:

  - It is read **incrementally**, from a byte cursor in `transcript_cursors`
    (the machinery of #173), by every sweep after the session directories and
    by every Grok hydration — `unchanged` ones included — in an `IMMEDIATE`
    transaction of its own, before the hydration's stamp check (the session's
    stamp never moves when the log grows). An unchanged log reads zero bytes.
    A cursor saved before the Grok Build row shape is read once from the
    start; a row already stored keeps its digest key.
    A trailing line with no newline waits for one. The file is in the sweep's
    stat-only fingerprint and is a watch root of its own, so an append to it
    wakes live capture.
  - The log is every session's, so a log that cannot be read — unreadable, or
    replaced mid-read — never fails a session's hydration: it is reported as
    `GROK_UNIFIED_LOG_UNREADABLE` for that run (not checkpointed), the cursor
    stays put, and the next pass retries. A sweep notes it and keeps the
    source out of its cached fingerprint.
  - Each usage row is copied into `grok_unified_usage`, the durable copy —
    the bytes are never read again — and then **materialized** onto the
    session it names as one `role = "assistant"`, `kind = "text"` event with
    no text, `raw_kind = "unified_log_usage"`, its own `request_span`, the
    row's model, and `token_json = {"usage": <counters>, "source":
    "logs/unified.jsonl", "pid", "event_id"}`. One inference is one
    `per-request` record, normalized with the same counter lists as
    `turn_completed.usage`. `costUsdTicks` is kept verbatim and never read as
    a cost. Only rows with no event yet are inserted, so an append attaches
    its own rows and leaves every stored event — and the change feed —
    untouched. A row later than the session's `last_activity_ms` extends it.
    A later shallow rescan still replaces the directory's activity bound, so
    compaction can move that end backward; when the log's latest row is later
    than the directory, that time is restored, and a model only the log named
    is appended to the directory's list. A model the directory no longer
    names stays off the row.
  - Rows attach **by session id**. On a Grok Build install that id is
    top-level `sid`, and it equals the session directory name and
    `summary.json`'s `info.id`. A row for a session that is not in the catalog yet
    is **retained** and attached when that session is indexed; one that names
    no session at all is counted and not attached, because guessing a session
    from the pid would be invention.
  - **Retention.** `grok_unified_usage` keeps every row it is given, including
    rows whose session is not in the catalog — or no longer is. The log is
    never re-read, so a row deleted here is usage lost for good if the session
    is indexed (again) later. Each sweep that reads new bytes reports how many
    stored rows have no catalogued session ("retained for sessions not
    indexed"), so the backlog is visible; the rows are small (one counter
    object each).
  - A row is keyed on a digest of **the whole normalized row**, not on
    `eventId`: tokscale records that Grok reuses `eventId` across usage
    records, so an id key would collapse distinct inferences. The same row
    read twice (after a rotation) lands on the same key.
  - **Precedence per turn, never addition.** A turn's `turn_completed.usage`
    is stored with the turn's window (`turn_start_ms`, `turn_end_ms`). When a
    log row's time falls inside that window, the log has that turn's spend,
    so the breakdown is moved to `turn_usage`, which nothing normalizes —
    whether the session was indexed before or after the rows arrived. A turn
    the log does not reach (a log that started mid-session, or was rotated
    away) keeps its breakdown as `usage`, so it is neither counted twice nor
    dropped. A turn whose stream recorded no window cannot be placed either,
    so a timed log row never covers it and it keeps its own `usage`. A log
    row with no time cannot be placed in a turn, so its
    presence covers every turn: a demoted breakdown is still there as
    `turn_usage`, while an inference counted twice could not be told apart.
    The context snapshot is never usage in any case. Its turn window is stored
    beside it even when the turn wrote no breakdown, so a log row inside that
    window covers the turn.
  - Hydration's usage caveat for a session the log reaches is decided per
    turn: none when the log covers every turn; `GROK_USAGE_MIXED_SOURCES`
    when every turn has usage but some of it comes from `turn_completed.usage`
    (each turn still counted once); `GROK_USAGE_PARTIAL` when some turn has
    neither. A session the log does not reach keeps the caveat its
    `updates.jsonl` earns. Cached diagnostics are cleared when new rows
    attach, so an `unchanged` read rebuilds them from the stored rows and
    from the turn census the replacing read recorded. A turn that census
    counts and that left no token row still counts: it is covered when a
    timeless log row is stored, and otherwise it is one of the turns
    `GROK_USAGE_PARTIAL` names. `capability` stays `full` either way — usage
    is not an evidence kind (hydration contract 3).

  The usage row Grok Build writes is **observed**. `msg` is
  `shell.turn.inference_done`. The session id is top-level `sid` (also
  accepted: `session_id` / `sessionId`, at the top level or under `ctx`).
  `ts` is an ISO-8601 string with fractional seconds and a `Z` offset, read
  by `parse_iso_ms`. `pid` is the process. The counters live under `ctx`:
  `prompt_tokens`, `cached_prompt_tokens`, `completion_tokens`,
  `reasoning_tokens`. On the observed rows the cache counter is less than
  the prompt counter and the reasoning counter is less than the completion
  counter, the same inclusion `turn_completed.usage` has. They are stored as
  `inputTokens`, `cachedReadTokens`, `outputTokens` and `reasoningTokens` —
  the spellings `crate::usage` already counts once — and not also under the
  `ctx` names. There is no model id on the row; `ctx.model_elapsed_ms` is a
  duration and is not read as one. A `usage` object, or those counters at
  the top level in the `turn_completed.usage` spellings, is still accepted
  and projected down to the counter keys so the rest of the log line is
  never stored as usage. One source of counters is stored, never two merged.
  A row that names a pid and a model (`model_id`, `modelId`, or `model`) and
  carries no counters is a process model change; later usage from that pid
  with no model of its own takes it. Auth, startup, and tool rows
  (`AuthManager::new`, `startup timing`, `shell.tool.exec_done`, and the
  other process `msg` values) carry no counters and are not usage. The
  per-pid model memory rides in the cursor. tokscale's per-subagent scoping
  by `(pid, generation, session_id)`, with a conflict state when evidence
  disagrees, is **not** implemented: a row's own session id already scopes
  it. A terminated row that is not JSON is counted and passed over rather
  than holding the cursor — the log is Grok's process log, not a session's
  evidence, and one bad line must not stop every later inference being read.

  ### Identity and re-reads

  `chat_history.jsonl` writes no record id. An event that joined to an update
  is keyed on that update's ACP `eventId` (`ev:<id>`), which survives the
  rebuild Grok performs on a format upgrade; an event that did not is keyed on
  its record index (`r<n>`), which does not. Tool calls and results are keyed
  on the provider's own call id (`tool:<id>`, `result:<id>`). Grok reuses an
  `eventId` across records: the first message group in stream order to carry
  an id keeps `ev:<id>`, and each later one is suffixed with its repeat number
  (`ev:<id>#1`, `ev:<id>#2`, …). Keying both on `ev:<id>` upserted the second
  message over the first; suffixing only the repeats means an append that
  reuses an id never renames a message already stored. A session indexed
  before this is re-read once, by `sync` (the `grok_events_v4` state key) and
  by hydration (parser version 14). A `logs/unified.jsonl` usage event is
  keyed `unified:<digest>` and is rebuilt, not cleared, by each replacing
  read.

  **A Grok read is a replacement, not a merge.** Grok rewrites
  `chat_history.jsonl` in place on a format upgrade or a compaction, and prunes
  `compaction_checkpoints/` and `subagents/`, so the directory is a snapshot of
  what the session *currently* says happened. Every read therefore clears this
  session's Grok-owned evidence — `session_events`, `tool_calls`, `file_edits`,
  `session_markers`, `history` and the relationships whose evidence is this
  session's own `subagents/` directory — inside the same transaction that
  rebuilds it. Upserting alone would leave a tool call that is no longer in the
  transcript, a checkpoint whose file was deleted, and every row whose `r<n>`
  identity shifted when the file was rewritten, sitting in the database
  forever with nothing to distinguish them from live evidence. A relationship
  another session recorded about *this* one is not this session's to delete,
  and is left alone. "Clears" means the local share only: a row a remote
  observation also supplied stays, as the remote side's (see
  [evidence location](#evidence-location)).

  The change stamp covers **every file the read consumes**: the transcript, the
  summary and the update stream each keep a readable marker, and
  `signals.json`, `prompt_context.json` and the sorted contents of
  `compaction_checkpoints/` and `subagents/` are folded into one digest (so a
  session with many checkpoints does not grow an unbounded stamp).
  `events.jsonl` joins that digest only when `summary.json` is absent, which
  is also when its head is read. While the summary is present the file grows
  with the session and is not consumed, so an append to it leaves the stamp
  where it is. Discovery, plain `sync` and targeted hydration all take the
  same stamp from the same function, so none of them can call a session
  unchanged on evidence the others would have re-read — a new checkpoint
  written after the last update row is new evidence, and is read as such.

  Every read in this path answers in three states: **absent** (nothing to
  record), **malformed but present** (the file's existence is itself evidence,
  so the marker is written with no detail rather than deleted), and
  **unreadable** (an error). `summary.json` is the one exception to the middle
  state, because it carries **identity** rather than detail — see below. A file the read consumes and cannot read is never
  an absent one: an unreadable `updates.jsonl` taken as "no stream" would replace exact
  event times with fallbacks and drop the token snapshots, and an unreadable
  sidecar directory taken as "no entries" would delete the checkpoints already
  stored — both while the metadata stamp, still perfectly readable,
  checkpointed that loss as the session's settled state. Only `NotFound` is
  absence. Plain `sync` isolates such a session, names it, counts it, and
  fails the source outright when nothing in the store could be read.

  A hydration that parses nothing still reports what Grok does not record: the
  provider diagnostics are stored with the hydration checkpoint and replayed on
  an `unchanged` result. An `unchanged` reader is looking at exactly the rows a
  parsing reader saw, so it is told the same things about them — above all that
  a token count it can see is a context proxy and not billing usage. A
  checkpoint written before those were persisted has none stored, and the usage
  caveat is rebuilt from the stored `token_json` and, when `logs/unified.jsonl`
  reaches the session, from the turn census the replacing read recorded.

  Grok hydration reports `capability: "full"` because its parser covers every
  evidence kind. The usage caveat travels with it as
  `GROK_USAGE_CONTEXT_PROXY_ONLY` (no turn carried a breakdown) or
  `GROK_USAGE_PARTIAL` (some did) on parsed and cached reads alike:
  `updates.jsonl`'s running context total is stored as a labelled proxy, never
  as usage. Capability is defined by
  `coverage` (hydration contract 3); usage is not one of those kinds, so a
  `partial` result that covered every kind would be a contract mismatch the
  SDK rejects. The diagnostic is what tells a cost report not to add the
  proxy up.

  **A finished JSONL row that does not parse fails the read.** Grok ingestion
  *replaces* a session's evidence rather than appending to it, so a row that is
  silently skipped is a turn deleted from the stored transcript — and the
  change stamp saved after it would checkpoint that deletion as the session's
  settled state, so no later run would look again. Both `chat_history.jsonl`
  and `updates.jsonl` therefore treat a newline-terminated row that is not JSON
  as a scan error: the session is named and counted, its previous transaction
  stands untouched, and its stamp is left behind for the next run. The single
  exception is the last line of a file when it has no newline — a record still
  being written. That one is parsed if it parses (not every writer terminates
  its final line, and discarding a whole record over a missing newline loses
  evidence just as surely) and ignored if it does not. Discovery's bounded
  head/tail scans stay lenient by design: a bounded tail read can legitimately
  begin mid-record, and discovery never deletes evidence.

  **An unchanged stamp is not on its own proof a session is indexed.**
  `.sync-state.json` sits beside `history.db`, so deleting or rebuilding the
  database leaves the state file behind, and a stamp read alone would answer
  "already done" for a session with no rows at all — for a finished session,
  forever. Plain `sync` records the session id beside each stamp and re-reads
  the directory when the evidence is gone, the same guard the Codex and Claude
  walks apply. "The evidence" means what Grok actually writes, and that is
  every table this ingestion drives: not every session produces
  `session_events` — one made only of `system` lines, synthetic turns or
  encrypted reasoning is stored entirely as markers, and one whose transcript
  is empty but whose `subagents/` directory names a child has only a
  relationship. Asking about a subset re-reads such a session on every run for
  ever, which is the thing the guard exists to prevent. The state entry
  records whether the indexing run wrote any evidence at all; a session that
  wrote none is checked against its **catalog row**, which every ingestion
  writes and which for such a session is the whole of what indexing produced.
  Skipping it without asking anything is what let an empty session disappear
  permanently when `history.db` was rebuilt. The catalog row is deliberately
  *not* the check for a session that did write evidence — discovery writes
  catalog rows too, so it would stand over missing rows.

  **A malformed `summary.json` fails the read; only an absent one falls back
  to the directory name.** `info.id` becomes the session id, which keys every
  evidence row and scopes every delete a replacing read performs, so it is the
  one sidecar where "malformed but present is evidence" does not hold. A
  summary caught mid-write used to fall back to the encoded-cwd folder name:
  the transcript was stored under `local-folder`, and once the file was
  repaired the next read stored the same session under `grok-123`, leaving the
  first set of rows keyed to an id no read would ever name again — and so
  never deletable, because deletes are scoped by the id that produced them.
  Absence keeps the fallback: a session directory with no summary at all is a
  real shape, and its folder name is the only identity there is.

  **The shallow read strips the `<user_query>` envelope, because the full read
  does.** Discovery writes `sessions.first_prompt` and hydration writes
  `history.prompt` from the same typed prompt, so a wrapper stripped in one
  and kept in the other shows the XML envelope in the catalog and the typed
  text in the transcript, for one session, with nothing to say which is the
  prompt. Both go through `unwrap_user_query`.

  **Replacing one session never deletes another session's prompt.** Because
  `history` is keyed `(source, timestamp_ms, prompt)` with no `session_id`, a
  prompt two sessions both contain is one row, attributed to whichever was
  indexed first. Deleting the replaced session's rows outright took that
  shared row with it, so an unchanged session's prompt vanished from search —
  permanently, since its own files never change again. A row the replaced
  session no longer owns is therefore **re-attributed** to a session whose
  stored `session_events` still carry that prompt at that millisecond, and
  only what is left is deleted. Re-attribution rather than skipping: skipping
  would leave the row filed under a session that no longer contains the
  prompt, which is untrue and also undeletable, since the only session that
  could clean it up is the one that no longer evidences it.

  **Markers are exported like any other evidence.** `session_markers` is a
  change-feed kind and an export kind, so the feed and a local export of a
  Grok session carry its compaction boundaries alongside its events. The kind
  is `session_marker`, in `SUPPORTED_KINDS` and in the TypeScript
  `HistoryEvidenceKind`.

  **One rule decides what a JSONL row is, in `ingest::jsonl`.** Two passes read
  the same files — the parse, which turns rows into evidence, and the count,
  which reports `records_parsed` — and when they each decided for themselves
  they disagreed: the parse read a valid final record with no trailing
  newline, while the count stopped at the missing newline without testing it,
  so a transcript ending in an unterminated record reported one record fewer
  than had just been read, and that figure was checkpointed. Both now call
  `jsonl::classify`. The count still streams, because an `updates.jsonl` must
  not be held in memory; only the rule is shared.

  **Repeated prompts at one timestamp are one `history` row.** `history` is
  keyed `UNIQUE(source, timestamp_ms, prompt)`, without `session_id`, so two
  turns with the same text at the same millisecond collapse. Grok makes this
  visible rather than causing it: a session with no `updates.jsonl` and no
  per-record times has exactly one real timestamp, `created_at`, so two
  `continue` turns collide where another provider's per-record clock would
  separate them. Spacing them out by a millisecond each is the synthesized
  `first_ts + index` ladder this work deleted, and is not an option — a
  fabricated time is worse than a collapsed rollup. The transcript, keyed per
  record, keeps both turns; the prompt rollup keeps one. Widening that key is a
  change to a table every provider shares and is tracked separately.

  A hydration's `source_bytes` and `records_parsed` describe the whole
  directory, not the transcript: an `updates.jsonl` is routinely the largest
  file in a busy session, and reporting the transcript alone understates the
  read by orders of magnitude. Records are the complete JSONL records of
  `chat_history.jsonl` and `updates.jsonl`, plus **one per whole-file JSON
  sidecar** — `summary.json`, `signals.json`, `prompt_context.json` and each
  `compaction_checkpoints/` and `subagents/` entry — because a sidecar is one
  document, and counting it as zero would make a directory of fifty
  checkpoints look like no work at all. A `.jsonl` entry inside those
  directories is counted by record, as the older layout writes subagent
  transcripts that way. The same directory walk produces the numbers and the
  change stamp, so the two can never describe different sets of files.

  ### Delegation

  `relationship_capabilities("grok").stableChildIdentity` is **`sometimes`**,
  for the same reason as Claude's: a `subagents/` entry that records a child
  session id is a linked delegation, and the child session lives in the normal
  sessions tree; one that does not is stored as unlinked evidence, and the
  child id is never taken from the file name. A `Task`-style call in the
  transcript names no child at all — it is a `tool_calls` row, reported as
  `GROK_SUBAGENT_SPAWN_UNLINKED`, and it never invents a relationship row.

  A linked edge records whether the child is **addressable** —
  `child_has_events`, which `session_tree` reads rather than probing — and
  that is a fact about the child, read from its indexed events. Because a
  parent can be read before its child exists in the index at all, indexing a
  Grok session also refreshes the edges that point *at* it, in both
  directions.

  ### Verification status

  The `unified.jsonl` usage row, `events.jsonl` beside `summary.json`,
  `turn_completed.usage` inclusion, top-level `current_model_id`, and the
  absence of a parent id on `summary.json` were confirmed on one Grok Build
  install. The fixtures under `crates/ai-hist/tests/fixtures/grok/` still
  reproduce the shapes the sources below describe, including the
  `session_id` / `usage`-object spellings the unified parser also accepts.
  Everything marked **Corroborated** above is stated by at least one source
  that read a real session; everything marked **Stated in #167** comes from
  burn #489's format research, which this repo did not re-derive; everything
  still marked **unverified** is a shape nobody public has published.

  A maintainer with Grok Build installed can confirm or correct all of it in a
  few minutes:

  ```sh
  S=~/.grok/sessions/<encoded-cwd>/<session-id>

  # 1. Which record types and fields chat_history.jsonl really writes.
  jq -r '.type' "$S/chat_history.jsonl" | sort | uniq -c
  jq -r 'to_entries[].key' "$S/chat_history.jsonl" | sort | uniq -c
  # 2. Tool calls: {id, name, arguments}, or something else?
  jq -c 'select(.tool_calls) | .tool_calls[0]' "$S/chat_history.jsonl" | head -3
  # 3. Does a tool_result carry is_error?
  jq -c 'select(.type=="tool_result") | {keys: keys}' "$S/chat_history.jsonl" | head -3
  # 4. Which sessionUpdate kinds the stream carries, and how often.
  jq -r '.params.update.sessionUpdate' "$S/updates.jsonl" | sort | uniq -c
  # 5. Does turnStartMs exist, and where?
  jq -c 'select(.params._meta.turnStartMs or .params.update.turnStartMs) | {meta: .params._meta, update: .params.update}' "$S/updates.jsonl" | head -2
  # 6. THE IMPORTANT ONE: what a turn_completed actually carries.
  jq -c 'select(.params.update.sessionUpdate=="turn_completed") | .params.update' "$S/updates.jsonl" | head -3
  #    If that prints inputTokens/outputTokens, the build writes the per-turn
  #    breakdown this parser now records under `usage`. Check that inputTokens
  #    includes cachedReadTokens and totalTokens is input + output (#212).
  # 7. What signals.json, a compaction checkpoint and a subagent entry hold.
  jq -c . "$S/signals.json"
  jq -c . "$S/compaction_checkpoints/"* | head -2
  jq -c . "$S/subagents/"* | head -2
  # 8. Does summary.json name a parent for a forked or restored session?
  jq -c 'with_entries(select(.key|test("parent|fork|restore";"i")))' "$S/summary.json"
  # 9. Which model keys summary.json writes, and where (#212).
  jq -c '{current_model_id, model_id, info_keys: (.info | keys)}' "$S/summary.json"
  # 10. Does events.jsonl exist, and what does its head carry?
  head -3 "$S/events.jsonl" | jq -c 'keys'
  # 11. The unified log: usage rows are msg shell.turn.inference_done.
  #     sid equals the session directory and summary.json info.id.
  #     Counters are ctx.prompt_tokens, ctx.cached_prompt_tokens,
  #     ctx.completion_tokens, ctx.reasoning_tokens. ts is an ISO-8601 string.
  U=${GROK_HOME:-~/.grok}/logs/unified.jsonl
  jq -c 'select(.msg=="shell.turn.inference_done") | keys' "$U" | sort | uniq -c
  jq -r 'select(.msg=="shell.turn.inference_done") | .ctx | keys[]' "$U" | sort | uniq -c
  jq -r 'select(.msg=="shell.turn.inference_done") | .sid' "$U" | sort -u | head
  # 12. Does an update carry _meta.modelId inside params.update?
  jq -c 'select(.params.update._meta.modelId) | .params.update._meta' "$S/updates.jsonl" | head -2
  ```

  Sources consulted (all public, September 2026):

  - [`xai-org/grok-build`, `docs/user-guide/17-sessions.md`](https://github.com/xai-org/grok-build/blob/main/crates/codegen/xai-grok-pager/docs/user-guide/17-sessions.md)
    — the vendor's own description of the session directory: every file name
    above, `updates.jsonl` as "the authoritative conversation log that drives
    `/resume`", `prompt_context.json` as "inputs the system prompt was rendered
    from", `signals.json` as "token usage and tool/turn counters",
    `subagents/` as "per-subagent metadata; child sessions live in the normal
    sessions tree", and "per-turn token and cost totals are available through
    `grok usage`".
  - [tenequm/pond #171](https://github.com/tenequm/pond/issues/171) — an
    adapter built on `updates.jsonl` *because* `chat_history.jsonl` "lacks
    per-row timestamps and undergoes in-place rebuilds"; the envelope shape,
    the chunk-coalescing rule, and correlating tool calls by ACP id.
  - [DrazThan/hermon #105](https://github.com/DrazThan/hermon/issues/105) —
    `tool_calls` as `{id, name, arguments}` "not OpenAI-style wrappers",
    `tool_result` as `{type, tool_call_id, content}`, and percent-decoded
    project directories.
  - [ferraroroberto/app-launcher #1012](https://github.com/ferraroroberto/app-launcher/issues/1012)
    — the envelope verbatim, both `method` spellings, and the kind list
    `user_message_chunk` / `agent_thought_chunk` / `agent_message_chunk` /
    `turn_completed` / `hook_execution`.
  - [princess-pi/wtft #184](https://github.com/princess-pi/wtft/issues/184) —
    `updates.jsonl` as the authoritative parse source, one turn spanning many
    events, and `costUsdTicks` at 10¹⁰ ticks per USD.
  - [telemetry-dev/stats #8](https://github.com/telemetry-dev/stats/pull/8) and
    [BrokkAi/mjolnir #989](https://github.com/BrokkAi/mjolnir/issues/989) — the
    `turn_completed.usage` breakdown recent builds are reported to write.
  - [junhoyeo/tokscale](https://github.com/junhoyeo/tokscale) (commit
    `d8fd670`, `crates/tokscale-core/src/sessions/grok.rs`) — reads that
    breakdown in production and fixes its semantics (`inputTokens` includes
    `cachedReadTokens`, `outputTokens` includes `reasoningTokens`), which is
    what this parser's normalization follows.
  - [paperboytm/spool #512](https://github.com/paperboytm/spool/issues/512) and
    [Ishannaik/agent-sweep #219](https://github.com/Ishannaik/agent-sweep/pull/219)
    — independent confirmation of the directory layout and of
    `{type, content}` records, the latter verified against a real Windows
    install.
  - [AgentWorkforce/burn #489](https://github.com/AgentWorkforce/burn/issues/489),
    via [#167](https://github.com/AgentWorkforce/relayhistory/issues/167) — the
    original format research: no per-turn `input_tokens`/`output_tokens`, a
    `totalTokens` context proxy that decreases on compaction, the models
    `grok-composer-2.5-fast` and `grok-build`, and the tool-name list.

<a id="muse"></a>

- **muse** — Muse Code (Meta's `muse` CLI) keeps one append-only log per
  session at `$XDG_DATA_HOME/muse/sessions/YYYY/MM/DD/<session-id>/session.jsonl`
  (`~/.local/share/muse/sessions/…` when `XDG_DATA_HOME` is unset, on every
  platform). Record interpretation lives in `crates/ai-hist/src/ingest/muse.rs`
  so discovery, sync and hydration read it the same way.

  Every line is an envelope `{id, stream: {kind, id}, sequence, recorded_at,
  payload_type, payload}`, and `recorded_at` is **microseconds** on every
  record, so no time here is inferred. Identity is the `stream.id` of the
  `runtime.session.metadata` record — searched for rather than assumed to be
  line one, because a permission frame can precede it — never the directory
  name. That record also gives `workspace_root` (the `cwd`), `model_id` and
  `build.semver`.

  The conversation is `payload_type: "runtime.session"` with
  `payload.kind: "run"`, keyed by `payload.event.kind`: `started` (the typed
  prompt, one `history` row), `reasoning_committed`,
  `assistant_message_committed`, `assistant_tool_calls_committed` (`args` is a
  JSON *string*), `tool_result_batch_committed`, `model_completed` (per model
  step: `model`, `usage`, `finish_reason`) and `terminal`. `payload.kind:
  "task"` is execution bookkeeping and is not read. A call's outcome is the
  separate `tool_batch.effect.terminal` record, joined by call id; the result
  text carries no error flag of its own. Only records on the session's own
  stream are read: subagent and reminder task streams are mirrored into the
  parent file under a different `stream.id`, and reading them would present
  every child objective as a prompt somebody typed.

  Usage is recorded as Muse wrote it: each `model_completed.usage` object
  (`input_tokens` inclusive of the cached prefix, `cache_read_tokens` /
  `cached_tokens`, `cache_write_tokens`, `output_tokens`, `reasoning_tokens`)
  goes verbatim into `token_json` on the assistant row that step committed,
  with its `model` and `finish_reason`, and normalizes as `per-request`. Muse
  does not write the two in one order — a step that calls tools logs
  `model_completed` *before* its calls, a step that answers in prose logs it
  *after* the reply, and one step can commit readable reasoning and then its
  tool calls. A step is what lies between the model being called and the
  next `started`, `tool_result_batch_committed` or `terminal` in its run; its
  first assistant record owns its usage, in whichever direction the step
  wrote the two. A step that committed
  nothing keeps its usage off every row and is reported as
  `MUSE_USAGE_UNATTACHED`. Only newline-terminated records are read, so a
  live session's half-written last line waits for the next read, and Muse is
  one of the sources the sweep's destination marker guards: rows lost under
  an unchanged stamp are restored by the next `sync`.
  Reasoning Muse kept only encrypted is an `encrypted_reasoning` marker
  (`MUSE_REASONING_ENCRYPTED`).

  A sync or hydration reads the whole file and **replaces** the session's
  local evidence, so a re-read after the log grew adds exactly the new turns
  and duplicates nothing, while a row a remote observation also supplied is
  left to the remote side (see [evidence location](#evidence-location)).

  **Subagents.** Every child agent — a `subagent_spawn` worker, or a reminder
  child when Muse is set to save those — writes
  `subagent/<child-dir>/session.jsonl` beside its parent, and may nest its own
  `subagent/` below that. These are never enumerated as sessions. Reading a
  session reads its whole tree: each child is indexed under the session id
  its **own** metadata record names (never the directory name) and linked to
  its parent as `delegated`, with `spawn_depth`, the parent's
  `task_stream_linked` `display.role` (`worker`, `reminder`, …) as
  `child_agent_type`, its `display.label` as `child_agent_name`, a concrete
  `display.model` (else the child's own `model_id`) as `child_model`, and the
  task id as `evidence_ref`. As for a Codex subagent rollout, a child's
  `history` rows and catalog row are removed — its objective is not a prompt
  anybody typed — and its events stay addressable through the edge
  (`sessions tree`, `related_session_ids`). The change stamp covers every
  child log, so a background subagent that keeps writing after the parent's
  last record is still re-read; a child whose log disappears loses its edge
  and its evidence. A reminder linked by `memory_reminder_child_session_linked`
  but saved only in memory (Muse's default for reminders) has no log and no
  edge. `MUSE_SUBAGENT_LOG_MISSING` reports `subagent_spawn` calls with no log
  to link, and `MUSE_SUBAGENT_LOG_UNIDENTIFIED` a log with no session
  metadata. The shapes were characterized from a transcript
  the real CLI wrote (`tests/fixtures/muse/cli-capture`, from
  [xhluca/session-migrate](https://github.com/xhluca/session-migrate)) and
  cross-checked against the published [Muse Code
  SDK](https://github.com/meta-models/muse-code-sdk) and independent readers.

- **opencode** — **two storage layouts**, because both are in the field.
  RelayHistory prefers `opencode.db` when the host has it and falls back to the
  legacy JSON tree when it does not; it never reads both, because a host that
  upgraded has a stale tree sitting beside a live database.

  | Layout | Location | Environment override |
  |---|---|---|
  | SQLite (current releases) | `~/.local/share/opencode/opencode.db` and every channel database beside it (`opencode-stable.db`, `opencode-nightly.db`, ...) | `OPENCODE_DB` pins one file |
  | Legacy JSON tree (older installs) | `~/.local/share/opencode/storage` | `OPENCODE_STORAGE_DIR` |

  OpenCode writes one SQLite store per release channel: `latest` and `beta`
  use `opencode.db`, every other channel `opencode-<channel>.db` in the same
  directory, and all of them are read (`-wal`, `-shm` and `-journal` sidecars
  are not stores). A session present in more than one store is catalogued,
  synced and hydrated from the first that holds it — `opencode.db`, then the
  channel stores in name order — so it is one session with one `raw_path`.
  Ownership is decided over everything each store holds, including under a
  discovery limit, and hydration refuses a catalogued copy once an earlier
  store holds the session (`SESSION_SOURCE_MISMATCH`; rediscover). A store
  that cannot be opened, or a directory that cannot be listed, is a
  diagnostic against its path; the remaining stores are still read.
  Setting `OPENCODE_DB` names exactly one store and its channel siblings are
  not read; so does `ai-hist sync-opencode --opencode-db <path>`.

  A sweep reads only the OpenCode sessions that changed since the sweep that
  last wrote them. A SQLite store whose database and `-wal` file (device,
  inode, length, mtime) match the last sweep's is not opened at all; the
  `-shm` index is not compared, since every reader writes to it. In a store
  that moved, each session is stamped on its row's fields and, for `message`
  and `part`, the row count, newest `time_updated` and a sum of per-row hashes
  of id, `time_updated` and payload length (the payload itself where the table
  has no `time_updated`) — one aggregate pass over each table. A legacy-tree
  session is stamped on its files as discovery stamps it. Stamps carry the
  sweep generation, and a matching stamp is trusted only while the session
  still holds its catalog row and the events, markers and parent edge it held,
  and the destination marker does not name it short, so a forgotten or damaged
  session is read again. A session or store written within two seconds of the
  read is not stamped, and is read again by the next sweep. `ai-hist
  sync-opencode` reads every session.

  OpenCode 2 keeps the same `opencode.db` and adds its own tables,
  `session_v2` and `session_message`. The first OpenCode 2 start copies every
  session into them, messages and parts included, and from then on writes
  only there; `session`, `message` and `part` are left as they were. A
  session with a `session_v2` row is enumerated, stamped (row fields plus one
  `session_message` aggregate), synced and hydrated from the OpenCode 2
  tables; a session without one (a store whose migration has not finished) is
  still read from `session`. The OpenCode reader makes that choice once per
  session, so discovery, hydration and the sweep never decide it themselves.
  Each `session_message` row is rewritten into the V1 message and part
  payloads, so the one normalizer parses it: a `user` row's `text`, an
  `assistant` row's `content` items (`text`, `reasoning`, and `tool` with its
  result text as `state.output`), `synthetic` rows as synthetic text and
  `compaction` rows as the compaction marker. `system` and `idle` rows are not
  transcript. OpenCode 2's `shell` and `subagent` tools take the targets of
  `bash` and `task`.

  An OpenCode 2 session can carry less than its V1 original: OpenCode's
  migration replaces attachments with "Attachment unavailable after
  migration", and only `text`, `reasoning` and `tool` content items are read,
  so V1 part kinds with no OpenCode 2 counterpart are not in the evidence.

  The JSON tree is laid out as `session/<scope>/<sessionId>.json`,
  `message/<sessionId>/<messageId>.json` and `part/<messageId>/<partId>.json`.
  The *payloads* are identical to the `data` columns in the SQLite tables, so
  one normalizer parses both and the evidence a session produces does not
  depend on how it was stored. `crates/ai-hist/tests/opencode_parity.rs`
  asserts that by deriving a JSON tree from the SQLite fixture and comparing
  every row apart from the provenance path.

  A hydrated OpenCode session yields, per assistant message: `session_events`
  of kind `thinking` for each `reasoning` part with text (`event_uid`
  `reasoning:<partId>`; an encrypted-only one, blank text with a non-empty
  encrypted or redacted payload in its provider `metadata`, is an
  `encrypted_reasoning` marker instead), `text` for
  each non-synthetic `text` part, `tool_use` plus a `tool_calls` row for each
  `tool` part (`tool_use_id` = `callID`, `is_error` from
  `state.status == "error"` or `state.metadata.exit != 0`), a `tool_result`
  event from `state.output`, and a `file_edits` row for `write`/`edit`/`patch`.
  Every assistant message is a request whatever its parts: one that yields none
  of these — only `step-start` / `step-finish` parts, or encrypted reasoning —
  is carried by one `text` event with no text (`event_uid`
  `message:<messageId>`). Each event carries `model` as
  `"<providerID>/<modelID>"`, `provider` as the bare `providerID`, `token_json`
  as the message's `tokens` object verbatim
  (`{input, output, reasoning, cache:{read, write}}`), and `stop_reason` from
  the message's final `step-finish` part's `reason`, else the message's own
  `finish`.
  Per user message: a `text` event for each `text` part, those flagged
  `synthetic: true` with `control_kind = "synthetic"` and kept out of
  `history`. A `compaction` part records a `session_markers` row of kind
  `compaction_boundary`.

  Global sync reads the live store with session-keyed queries and copies
  nothing. The old whole-database `Connection::backup` is now opt-in at both
  compile time (the `opencode-backup` feature) *and* run time
  (`AI_HIST_OPENCODE_BACKUP=1`); on a large store it is hundreds of megabytes
  of I/O for evidence the default path already reads, so it exists only as an
  escape hatch for a provider schema whose indexes make the bounded path slow.

  For the SQLite layout, discovery opens the live store with
  SQLite read-only and `query_only` enforcement, then holds one deferred read
  transaction for the run. Candidate enumeration and every selected-session
  query therefore share one committed SQLite snapshot. In WAL mode OpenCode's
  writer continues normally. Cross-process `SQLITE_BUSY` uses the repository's
  bounded, jittered retry policy (roughly 30 seconds); non-retryable
  `SQLITE_LOCKED` conflicts remain distinct diagnostics. RelayHistory never
  backs up the database or WAL, creates a temporary database, issues provider
  DDL, adds indexes, or runs provider migrations.

  With `--limit N`, one indexed query returns at most N candidate sessions.
  Selected candidates then use the provider's existing `message(session_id,
  …)`, `part(session_id, …)`, or `part(message_id, …)` indexes for prompt and
  model extraction. If those indexes or optional tables/columns are absent,
  discovery still returns session metadata but omits the affected prompt/model
  field rather than scanning a historical table.

  Exact newest-*updated* enumeration uses an existing index ordered by
  `session.time_updated DESC, id ASC`, so the global deterministic tie-break is
  applied before `LIMIT`. Some supported OpenCode schemas do not ship that
  index. On those schemas the bounded safe fallback reads `session` through its
  primary key in ascending order, which matches OpenCode's descending,
  time-encoded generated session IDs and therefore finds newest-created
  sessions. The limitation is that a much older session resumed recently can
  be delayed until OpenCode provides the compound recency index; RelayHistory
  will not mutate the provider database to repair that gap.
<a id="devin"></a>
- **devin** — the Devin CLI's local store at
  `$XDG_DATA_HOME/devin/cli/sessions.db` (default
  `~/.local/share/devin/cli/sessions.db`), plus its per-session transcript
  exports at `transcripts/<session-id>.json`. There is no provider-specific
  override variable; `XDG_DATA_HOME` is the documented mechanism and moves the
  whole data directory. Optional transcript filenames must stay within that
  store's transcript directory; path-like identities and escaping symlinks
  contribute no transcript metadata. Hidden or deleted sessions retire their
  local evidence and catalog projection atomically.

  Shallow prompt previews accept both strings and text-parts arrays, using the
  same text filtering, trimming and ordering as ingestion, with a bounded SQL
  excerpt. In-place changes from strings to arrays refresh cached previews.

  The database is the authoritative record. `sessions` carries the identity
  (`id`, a stable string like `curved-headlight`), `working_directory`,
  `workspace_dirs`, `backend_type`, `model`, `agent_mode`, `title` and two
  timestamps in **epoch seconds**, which are converted to milliseconds on the
  way in. `message_nodes` holds one `chat_message` JSON document per node
  (`role` of `system`/`user`/`assistant`/`tool`/`final_answer`), and
  `tool_call_state` holds the ACP-shaped call and its latest update
  (`kind`, `title`, `rawInput`, `locations`, `status`).

  A hydrated Devin session yields: a user/text event and `history` row for
  each `user` node with `is_user_input` not false (an explicit
  `is_user_input: false` records a `synthetic_turn` marker instead);
  assistant/thinking and assistant/text events for `assistant` and
  `final_answer` nodes; one assistant/tool_use event and `tool_calls` row per
  `tool_calls[]` entry, keyed on the provider's call `id`; one
  tool_result event per `tool` node, joined to its call by `tool_call_id` and
  carrying a canonical `result_status` mapped from
  `tool_call_state.status` (`completed` → `completed`, `failed` → `errored`,
  `running`/`in_progress` → `running`); and a `file_edits` row only where the
  provider exposes the file — `kind: "edit"` with a `locations`/`content`
  path, or an edit-named tool carrying a path argument. `role:"system"` nodes
  become `system` markers; node `metadata.summarized_from` becomes a
  `compaction_boundary` marker; a `tool_call_state` row no message references
  is still indexed as an orphan tool_use event and `tool_calls` row.

  What the normalized schema has no column for rides along as bounded
  markers: `sessions.title` becomes a `session_title` marker,
  `backend_type`/`agent_mode`/`model`/`workspace_dirs` and the numeric fields
  of `sessions.metadata` a `session_meta` marker, and the transcript's
  `agent` envelope (`name`, `version`, `model_name`) plus numeric
  `final_metrics` an `agent_manifest` marker. The JSON parser traverses the
  transcript's `steps`, but they are not materialized or indexed — they
  duplicate `message_nodes` in poorer form.

  Sessions the CLI marks `hidden` are never enumerated or ingested.
  `chat_message` or tool-state JSON that does not parse is skipped per record
  and counted, never fatal to the session or the sweep. `main_chain_id`,
  `shell_last_seen_index`, `cogs_json`, `rendered_commits`, `app_state`,
  `prompt_history` and `subagent_heads` are not read: they either duplicate
  what `message_nodes` already says or carry UI state, not session evidence.
  Devin records no parent/child session link, so `relationship` capability is
  `never` rather than unwritten-this-time.

  Discovery and sync share the OpenCode read contract for the provider's
  WAL-mode database: a read-only, `query_only` connection under one deferred
  transaction pins a coherent snapshot per run, the filesystem generation is
  checked across the open so a replaced store is re-opened rather than
  misread, and the busy handler follows the repository's bounded retry
  policy. RelayHistory never writes to, backs up, or migrates the provider
  database.

  Incremental sync stamps each session on
  `last_activity_at`, a session-metadata checksum, the message-node
  count/row-id/content checksum, the tool-state count/row-id/payload checksum,
  and the transcript file's own stamp — an unchanged session is not re-read,
  and a session whose rows vanished underneath a matching stamp is rebuilt
  rather than skipped.

---

## Ordering and limits

The ordering and the limit are **global**, not per provider:

1. Every selected provider adapter in the requested scope enumerates its
   candidates **cheaply** — a directory walk plus `stat`, or one indexed query.
   Database providers may cap their own candidate page at the global limit:
   no single provider can contribute more than that many winners. No file
   content is read.
2. Candidates from all providers are merged and sorted by recency hint,
   descending. Candidates with no recency signal sort last; ties break on
   `(source, locator)` so a run is reproducible.
3. The global `--limit` truncates that merged list.
4. Only the survivors get a bounded shallow read.

So `--limit 3` across two providers returns the three newest sessions
*overall*, not three from whichever provider happened to be enumerated first —
and the cost of a limited request is set by the limit, not by the size of the
archive.

Read budgets per source, so one enormous transcript cannot dominate a run:

| Budget | Value |
|---|---|
| head read | ≤ 256 KB and ≤ 400 complete JSONL records |
| tail read | ≤ 64 KB |
| text excerpt (`first_prompt`) | ≤ 4096 characters |

Files inside the head budget are read once and serve as their own tail. Only
newline-terminated records are parsed: a transcript being appended to right now
has a partial trailing line, and that line is not yet a record.

<a id="pagination"></a>

`sessions list` paginates by recency instead. The catalog's total order is

```sql
ORDER BY last_activity_ms DESC, source ASC, session_id ASC
```

with rows of unknown recency (`last_activity_ms IS NULL`, e.g. a cursor session
whose file has no mtime) last. Recency alone is not a key — one discovery pass
stamps many sessions with the same mtime-derived millisecond — so the cursor
carries the identity columns too:

```jsonc
{"last_activity_ms": 1782039603000, "source": "codex", "session_id": "0198c2ad-codex"}
```

Feed it back as `--after-ms` / `--after-source` / `--after-session-id` (the two
identity flags are required together; omit `--after-ms` to continue through the
undated tail). `--before-ms` still works as a coarse "older than" cutoff, but it
cannot separate rows that share a millisecond, so it is not a paging key; it is
ignored when a cursor is given.

The whole order is carried by `idx_sessions_recency`, or
`idx_sessions_source_recency` when `--source` is given, so a page is an indexed
read with no sort.

---

## Rescans and source stamps

Each connector presence stores a `source_stamp` —
`v{scanner version}:{provider change marker}`:

| Source | Change marker |
|---|---|
| claude, codex, cursor | `{mtime nanoseconds}:{file length}` |
| grok | the chat file's marker, `\|`, the `summary.json` marker, `\|`, the `updates.jsonl` marker, `\|x:`, a digest over `signals.json`, `prompt_context.json` and the sorted entries of `compaction_checkpoints/` and `subagents/` |
| opencode (SQLite) | `{database identity}:{schema version}:{time_created}:{time_updated}` |
| opencode (JSON tree) | `{total bytes}:{file count}:{newest mtime nanoseconds}:{digest}` over the session file, its messages and their parts |

The OpenCode JSON-tree marker is an aggregate for a reason: the provider
appends a turn by writing *new* files under `message/` and `part/` and does
not touch the session JSON, so a marker over that file alone reports an active
session as unchanged forever. All four components earn their place —
modification time because a birth time cannot see an in-place rewrite, the
file count because a coarse filesystem clock can give an appended turn the
same mtime as the read before it, and the byte total because an in-place edit
can preserve the count. The digest folds each file's name, length and mtime
together with the contents of recently modified files, catching same-length
rewrites that land in the same filesystem clock tick. Discovery and hydration compute it with the same
function, so the catalog and the checkpoint cannot disagree about whether a
session has moved.

On a rescan, a candidate whose stamp matches the stamp for that same location
in `session_presences` is served straight from the catalog: no read, no parse,
`skipped_unchanged` incremented, `from_cache: true` on the emitted row. The
top-level catalog row retains a canonical `source_stamp` summary for backward
compatibility, but connector change detection never relies on that merged
copy. In the benchmark below, a rescan of 450 unchanged sessions performs
**zero** shallow reads.

The `v{N}` prefix is the *scanner* version (`SHALLOW_SCANNER_VERSION`), separate
from `parser_version` (the full-ingest parser generation). Bumping it
invalidates every stored stamp, so a scanner taught to extract a new field
re-reads sources whose bytes never changed. It is at **8**: version 3 shipped
the prompt-only Cursor reader, 4 added that provider's injected turn times,
models and last assistant reply, 5 qualifies OpenCode model IDs with their
provider, 6 derives Claude's `first_prompt` from `ingest::control`, 7
classifies a Codex `guardian_review` thread with a parent as a subagent, and 8
keeps a Codex fork's replayed parent prompt out of its `first_prompt`. Without
these bumps, unchanged sources would keep serving the older
cached shape forever. The cost is one re-read per source, once.

### Transcript byte cursors

Stamps answer *whether* a file changed. They cannot answer *where*, so any
change meant re-reading the whole file — a live Claude session that appends two
kilobytes made relayhistory re-parse every byte written before it, and a fleet
machine's multi-hundred-megabyte transcript made that unaffordable.

Every transcript now carries a **byte cursor**: the offset through which its
database work has committed, the file generation that offset belongs to, and
whatever per-source parser state a resumed pass cannot re-derive from the bytes
it is about to read.

| Where | Key | What it covers |
|---|---|---|
| `session_hydration_checkpoints` / `observation_hydration_checkpoints` | `(source, session_id, location)` | the session's own primary transcript |
| `transcript_cursors` | `(source, locator)` | subagent sidecars, their `agent-*.meta.json`, child Codex rollouts, and the files the global sync walk meets |

Both carry the same four columns. `parser_state_json` is the cursor document
and the source of truth; `committed_offset`, `prefix_hash` and `dev_ino` are
projections of it written in the same statement, so a cursor can be inspected
without parsing JSON. A transcript reached from both directions — hydrated as a
session and also walked by a global sync — holds two independent cursors over
the same bytes. That is deliberate: each is one consumer's own committed
position, and every insert on the path is an idempotent upsert keyed by
provider-native identity, so a region read twice writes the same rows.

A cursor is discarded and the file re-read from zero when

```text
inode changed || mtime < cursor.mtime || size < committed_offset
  || prefix_hash mismatch
```

and the hydration result then carries a `HYDRATION_SOURCE_ROTATED` diagnostic.

`prefix_hash` is **not** the hash of every byte before the offset. It is
SHA-256 over a domain-separated header, the offset itself, the first 64 KiB of
the file and the last 64 KiB before the offset. Hashing the whole prefix would
be stronger, but it costs a read of the entire committed region on every open —
a 200 MB read to discover that one kilobyte arrived, which is the cost cursors
exist to remove. The window catches truncation and regrowth, replacement, a
rewritten head and a rewritten tail. It does not catch an edit strictly between
the two windows that preserves the total length and leaves mtime at or above
the recorded one; no provider in this catalog rewrites a transcript's middle in
place.

### Messages that are still being written

A Claude assistant message is written as several JSONL records over time, one
per content block. A message is finished when one of its records carries a
filled-in `stop_reason`, **or when any later record follows it** — another
message, a tool result, a system row. A `stop_reason` of `null` alone is no
signal: Claude Code's subagent sidecars write `null` on nearly every record of
every message, finished or not. So only the transcript's trailing message can
still be streaming, and only its records at the end of the file — the ones no
other record has followed yet — are **held and not indexed**. The committed
offset backs up to the first of them, and the next pass reads them again and
releases them once any complete record follows them (even one that is
malformed or oversized) or their own record says the message is done. The held
message is reported as `HYDRATION_IN_PROGRESS_MESSAGES`, and while any
transcript holds one, `sync` does not skip a sweep on an unchanged source
fingerprint.

Claude can write a record between two blocks of one message (the result of a
parallel tool call). The block that arrives after it is indexed as one more row
of the same request under its own record identity, and the request's usage
settles across every copy, so an early release never double-counts.

A record with **no** `stop_reason` key at all is treated as finished: older
record shapes omit the field.

A record that stores no event row of its own and opens with a `thinking`
block with no text — typically the signed, empty block Claude streams first
in a response — is held for the record after it whatever its `stop_reason` says,
together with any later records of its message that store no event either
(empty content, or only blocks the event model drops). A later record of its
message that stores rows takes the response, and the opening record is its
`thinking_signature` marker alone. Anything else following it, the file going
quiet after it, or the held run passing 8 MiB means it **stands alone**: it
stores its thinking event (empty text, the record's usage), so the response is
a request like any other. That event lasts only while it is its message's only
row: a later record of the message that stores rows — after an interleaved
record, or in a later pass over bytes an earlier pass (a hook's snapshot) ended
on — retires it before settling its own usage. Every reader — incremental,
whole-file, hook bytes — makes the same decision, so a from-zero read stores
what the incremental passes stored.

A held message the file stops writing — a session killed mid-response — is
released by the first pass after the file has been still for the two-minute
grace window (`QUIESCENT_GRACE_MS`). Holding is bounded at 8 MiB, and past
that the message is indexed as it stands, reported as
`HYDRATION_IN_PROGRESS_OVERFLOW`; the blocks that arrive later land as further
rows under their own record identity rather than as corrections.

Codex has no per-message completion marker, so its cursor commits only at turn
boundaries: the committed offset and parser state advance only at a
`task_complete` record. A turn's token accounting is not final until
the turn is, and committing inside an open turn would freeze a cumulative
baseline mid-turn. The open turn's events are still indexed as they are read —
this is an evidence store, and a live session should be visible before its turn
ends — and re-derived on the next pass from the last committed boundary.

### A record that never got its newline

A transcript's last line may have no `\n`, and nothing in the bytes says
whether that is a record the writer has finished or half of one it is still
writing. The reader used to withhold every such line, which is right for the
second case and silently drops the last record of a complete transcript in the
first — the plugin SDK's 525-record fixture is built with `join('\n')` and
indexed 524.

The rule now: an unterminated trailing record is **indexed if it parses as
complete JSON**, because a half-written line does not. The cursor still
commits past it, so a file nobody has touched compares equal to its cursor and
is skipped outright; `resume_from` in the cursor remembers where that record
began, and if the file later grows the next pass rewinds there and reads it
again rather than resuming after a record it only half saw. Re-reading is
harmless — the row is an idempotent upsert under the same identity.

Codex keeps the older rule and withholds an unterminated line: its rollouts are
newline-terminated, and its cursor already advances only at `task_complete`.

### A message the writer abandoned

Holding a message back is a bet that the provider will finish it. If the file
stops changing the bet has lost, and holding it again on every pass would turn
"deferred" into "lost". A pass that finds the file still where its cursor
left it — same size, same mtime, and a committed prefix that still hashes to
what the cursor recorded — stops deferring and indexes what it held. The hash
is not decoration: a matching size and mtime are not a claim that these are
the same bytes, and a writer that restores timestamps produces a rewrite that
passes the first test and fails the second. A session with records still held is never reported `unchanged`, which is
what lets that pass run at all.

### Identity and metadata resume too

A Claude transcript is walked twice: once for identity and metadata
(`ClaudeMetaFold`), once to index its records. Both resume from the same
cursor document, under separate positions, because the record walk holds
records back for a message still being written and the metadata walk has no
reason to.

They have to resume together. While the metadata walk read the whole file, a
kilobyte appended to a 200 MB transcript still cost a 200 MB read, and
`bytesRead` reported the kilobyte — the shape of a success, computed over one
of the two walks. `bytesRead` is now the total across both.

The same trap caught three more reads, all of them a whole file behind a call
that looked bounded:

| Read | Was | Is |
|---|---|---|
| Codex rollout identity | `read_to_string`, then `lines().next()` | one record from the head |
| Claude sidecar enumeration | every sidecar scanned from byte zero, every hydration | each sidecar's metadata walk resumes from its own cursor |
| A sidecar's first record | `read_to_string`, then `find_map` | a bounded head read |

**Every provider read a hydration cannot avoid is in `bytesRead`.** A counter
that omits one is worse than no counter: it reports the work that was
optimised instead of the work that was done, and the omitted read is exactly
the one nobody is watching. That includes the reads that *find* the related
sessions — each Codex sibling rollout's head record during enumeration, and a
Claude sidecar's head record and metadata document while its evidence is built.

A bounded head read is bounded by a limit on the reader, not by a check
between lines: `read_until` appends until a newline or EOF, so a budget
consulted only before starting another line lets one record the size of the
file allocate the size of the file.

A record is read under a ceiling of its own. `read_until` extends its buffer
until a newline or EOF, so any cap checked *around* the call — the 8 MiB
deferral budget, for instance — can only ever notice an allocation that
already happened. One record over `MAX_RECORD_BYTES` (16 MiB) is drained past
in fixed-size chunks, never held, and reported as
`HYDRATION_OVERSIZED_RECORDS`; a record that large is evidence of corruption
rather than of a long turn.

Record bytes are decoded strictly. `from_utf8_lossy` turns an invalid byte
inside a JSON string into U+FFFD and leaves the syntax valid, so a corrupted
record parsed cleanly and was indexed as though the replacement character were
what the provider wrote. A record that is not valid UTF-8 now takes the same
path as one that is not valid JSON: skipped.

**Releasing deferred records waits out a grace window, not one observation.**
A model pauses between streamed records constantly — thinking, running a tool,
waiting on a network call — and those pauses are routinely longer than the
interval between two hydrations. Releasing on the first pass that sees an
unchanged file therefore fires during ordinary operation and publishes half a
message that nothing will retract. The cursor carries `unchanged_since_ms`,
and records are released only once the file has been still for
`QUIESCENT_GRACE_MS` (two minutes). The asymmetry justifies erring long:
releasing late costs latency on a genuinely abandoned message, releasing early
publishes a partial one.

A cheap "has this changed?" check that compares only size, mtime and inode is
not enough to skip a file. A writer that restores timestamps, or a filesystem
whose clock puts both writes in one tick, produces a rewrite with an identical
stat; the bounded prefix window is validated before a file is skipped, which
costs two seeks and at most 128 KiB and only on files that were about to be
skipped anyway.

A record the reader did not commit does not consume its line index either. The
fallback identity for a record with neither `uuid` nor `message.id` is derived
from that index, so advancing it past a half-written record gave the record a
different identity once it completed than a re-parse from zero would derive —
and the record then existed twice.

### One deferral state machine

Three separate defects turned out to be the same state machine seen from three
sides, so it is written down once:

- **A cursor at offset 0 is still a cursor.** It records the file's identity,
  size and mtime, which is what says whether anything has been appended.
  Reading "offset is zero" as "there is no cursor" meant a pass that held back
  a file's *first* record could never see the file go quiet, and deferred the
  same record forever.
- **An unterminated trailing record goes through the same deferral decision as
  any other record.** Indexing it because it parsed skipped deferral precisely
  at the tail, where a file is most likely to be mid-write.
- **Every transcript that defers gets a pass to release what it held.** The
  session's own cursor is not the only one: each Claude sidecar keeps its
  parser state in its own locator-keyed cursor, and the unchanged shortcut
  consults all of them.

A transcript's two walks share one cursor row, and the record walk never
touches the metadata walk's state — including when the record walk restarts
from zero, because rotation is something the metadata walk detects for
itself.

### What an existing install does on the first sync after upgrading

`HYDRATION_PARSER_VERSION` is 3. A checkpoint written by an earlier generation
has no cursor, and the `claude_sessions*` path → stamp maps that the global sync
walk used are dropped from the sync state file. So the first sync or hydration
after upgrading **reads every transcript once, in full, from offset 0** —
exactly what a stamp-map generation bump always did. From the second pass on,
each file is either skipped on a `stat` and one indexed point query, or resumed
from its cursor.

`codex_rollouts_v5` is deliberately **not** retired. It is the marker for the
selective user-message repair, which is a statement about the parser rather
than about file positions, and it keeps working unchanged beside the cursors.

### `bytesRead`

`hydrateSession` now returns `bytesRead`: what that call actually read from
provider files, across every walk and every file it touched — and, when more
than one source contributed, summed across them rather than taken from
whichever one won the capability rank. About the size of the append for an
incremental pass, the whole file when a cursor was rejected or the parser
generation changed, and small but **not zero** for an `unchanged` one. It is
the number a watch loop reads to tell "the tail grew" from "the whole file was
re-read". `HydrateSessionResult`'s contract version is 3.

Deciding a session is unchanged is not free and does not report as though it
were. Building the stamp reads the Codex root's `session_meta`, one head record
from every sibling rollout, and each Claude sidecar's head and metadata
document; validating the cursors reads two bounded windows per file. Those
bytes are in `bytesRead` on the unchanged path exactly as they are on every
other. A counter that omits the reads a pass could not avoid reports the work
that was optimised instead of the work that was done — and a well-formed zero
is indistinguishable from a pass that really read nothing.

### Skipping a file without reading it

Two places skip a transcript on its stat: the sync walk's
`transcript_unchanged` and targeted hydration's stamp shortcut. Both ask the
same question through `committed_prefix_matches` — are the bytes behind the
cursor still the bytes on disk? — because size, mtime and inode do not prove
byte equality, and a writer that restores timestamps produced a rewrite that
was skipped forever. Neither path advances parser state to answer it, and
hydration pays the window only when the stamp was about to skip the file: a
pass that is going to read the transcript anyway validates the same cursor
inside `TranscriptReader::open`.

### Validating costs provider reads, and they are counted

A pass hashes bounded windows to satisfy itself that the file is the one its
cursor describes: the saved cursor's window and the file's own at `open`, and
the opened region again at `commit` (reused as the stored cursor's hash when
the pass consumed exactly the file it opened). Those are provider reads, so
they are in `bytesRead` like every other — counted inside the digest function,
which is the only place they are spent, rather than added by hand at each call
site. Internally a pass also reports `validation_bytes`, so "how much of this
transcript did we read" and "what did checking it cost" are not one number
hiding the other.

The cost is **bounded by the window, not by the file**: a fixed handful of
digests per walk, each at most 128 KiB, whatever the transcript's size. On the
200 MB transcripts this work exists for it is noise; on a small transcript the
windows can add up to more than the file, which is the accepted trade for a
constant-cost check. A hydration of an unchanged 200 MB transcript reads
kilobytes, not megabytes, and never the file.

### The window is compared on every commit

Not only when the stat moved. A rewrite that preserves length and restores
mtime is exactly the rewrite a stat cannot see — the skip path already assumes
writers do that — so gating the comparison on a moved stat left the one case
nothing else catches free to publish a cursor over stale rows.

### A transcript that moved under any walk is reported

`HYDRATION_SOURCE_REWRITTEN` covers the session's own transcript, its sidecars,
their metadata documents and Codex children, and it covers the metadata walk as
well as the record walk. A pass that recorded no cursor is news; which of the
two walks noticed is an implementation detail.

### The quiescence clock

`unchanged_since_ms` is stamped from the same instant as the size and mtime it
is compared against. A pass stamps it at `open` and re-stats at `commit`, so a
stat that moved during the walk restarts the clock: otherwise the grace window
covered the walk as well, and a full re-parse of a large live transcript — on
its own longer than the window — let the next pass treat a tail that settled
seconds ago as abandoned and release a message that was still streaming.

---

## Concurrency

Discovery deliberately does **not** take the `sync` advisory lock, so a session
picker refreshing itself never has to wait behind a 60-second background sync.

That is safe because every write discovery performs is an idempotent,
stamp-guarded upsert into `sessions`:

- the shallow upsert never nulls a value the catalog already holds, never
  raises `first_activity_ms` above what a fuller pass observed, and never
  downgrades a fully indexed row to `'shallow'` — including a row from a
  database that predates `discovery_state`, whose `NULL` readers interpret as
  `'full'`;
- the full-sync path only ever upgrades a row to `'full'`;
- writes go through the normal busy-retry connection, and the opencode
  provider reads one coherent snapshot from a live read-only connection.

A concurrent `sync` and `discover` therefore converge on the same row rather
than fighting over it.

`sessions list` is classified read-only, so it takes a read-only handle when
the schema is current: it cannot block the writer and cannot be blocked by it.

### Schema

The catalog lives in the existing `sessions` table, extended with
`first_prompt`, `models_json`, `originator`, `agent_version`, `repo_url`,
`initial_commit`, `workspace_roots_json`, `source_stamp` and `discovery_state`,
plus the `idx_sessions_raw_path`, `idx_sessions_recency` and
`idx_sessions_source_recency` indexes — every extra index on `sessions` is one
more btree a discovery upsert must update, so only indexes a query actually
reads exist. The `observation_discovery_skips` table stores a stamp for each
non-session candidate, such as a Codex subagent thread or Claude subagent
sidecar. A rescan looks up the stamp by
`(source, location, connector_id, connector_instance, locator)` and skips
re-reading the candidate if the stamp still matches.

On a writable open, `init_db` migrates older databases in place and drops the
obsolete skip table. Read-only opens leave that table alone. A read-only
`SessionStore` still requires a writable upgrade if the database lacks columns
needed to read session evidence.

<a id="evidence-location"></a>

**Evidence location.** Local and remote evidence for one session share its
`(source, session_id)` identity and each table's unique key, so one record is
one row whichever side supplied it. `session_events`, `tool_calls`,
`file_edits` and `session_markers` therefore carry a per-row `location`:
`local`, `remote`, or `both`. A local parser's rows default to `local`, remote
intake (`EvidenceRecord::write`) stamps the observation's location, and an
upsert that meets the other side's row makes it `both`. A side that retires
its evidence — a local whole-session re-read, a remote observation dropping a
record — deletes only the rows it alone backs and hands `both` rows to the
other side, so neither side can remove what the other still evidences. The
column is this database's own bookkeeping: it is not part of any adapter
projection, and is ensured on every open. The `evidence_location_v1` migration
backfills rows written before it existed: a session known *only* remotely was
supplied by remote intake and its rows become `remote`; every other row stays
`local`, which is what a local re-read already assumed of it.

`session_presences` is the location child table. It is keyed by
`(source, session_id, location)`, where `location` is `local` or `remote`, and
is joined to the corresponding `sessions` row by `(source, session_id)`.
Each presence also keeps its connector-specific `raw_locator`, `source_stamp`,
and `discovery_state`, so local and cloud change detection cannot overwrite
one another. Existing identities found in local catalog and evidence tables
are backfilled with a local presence during migration. Scope queries use this
table to select sessions and aggregate their `locations`; they do not duplicate
the session or its events.

`session_events` carries the per-tool-result fidelity columns `tool_use_id`,
`payload_bytes`, `payload_truncated`, `payload_hash`, `call_index`,
`event_index`, `result_status`, `event_source`, `error_signal`,
`subagent_session_id` and `agent_id`, and `session_hydration_checkpoints`
carries `last_tool_result_index`. They are not all TEXT, so they are added by
the `session_events_tool_result_fidelity_v1` marker migration rather than by
the missing-column check that serves the catalog's TEXT columns. The marker is
required, so a database written before this shape is routed through the
writable open instead of being read as current and failing with
`no such column`. Rows indexed before the migration keep their text and report
no measurement.

`session_relationships` is the delegation table, keyed by
`(source, parent_session_id, relationship_uid)`. `relationship_uid` is
`child:<child_session_id>` for an observed child and
`evidence:<evidence_kind>:<evidence_locator>` for unlinked evidence, which
makes repeated ingestion idempotent and gives each unlinked sidecar its own
row. Beside the identity columns (`child_session_id`, nullable, and
`identity_status`) it stores `relationship`, `child_agent_type`,
`child_agent_name`, `child_model`, `spawn_depth`, `evidence_kind`,
`evidence_locator`, `evidence_ref`, `child_has_events`, `spawned_at_ms`,
`created_ms`, and `updated_ms`; re-ingestion refreshes mutable fields and
preserves first-observation time. It is read through
`idx_session_relationships_parent` and `idx_session_relationships_child`;
the sync walk's per-transcript sidecar probe uses
`idx_session_relationships_locator` (`source, evidence_locator`).
Databases written before this shape are rebuilt in place by the
`session_relationships_v2` marker migration, which copies every existing edge
forward as an observed `legacy_hydration` row; the marker is required, so an
unmigrated database is routed through the writable open instead of being read
as current.

---

## GitHub Copilot in VS Code

The **Copilot** harness in VS Code uses the native Copilot runtime and persists
`$COPILOT_HOME/session-state/<id>/events.jsonl` (default `~/.copilot`). The
`copilot` provider discovers and hydrates those sessions with the same stable
native identity as Copilot CLI. No additional API key, export, or parser is
required. Messages, tool calls/results, models and raw usage markers are
available; only counters actually recorded per message become message usage.
Desktop consumers retain their normal history sharing controls and upload
schedule.

The older **Local** harness stores `workspaceStorage/*/chatSessions` mutation
logs. Those files are a different format and are not ingested by `copilot`.
Selecting Copilot rather than Local for new editor chats uses the supported
native journal. See [the live writer provenance](../crates/ai-hist/src/providers/copilot/vscode-provenance.json).

## Adding a provider

Providers are added **here and nowhere else**. RelayHistory is the single owner
of acquiring, parsing and storing session evidence for every harness;
downstream consumers read it through the `ai-hist` crate's `SessionStore`
facade rather than writing a second parser. See [ADR: relayhistory owns session
sourcing](decisions/2026-09-19-relayhistory-owns-session-sourcing.md). That
matrix has record types as rows and sources as columns, so a new or extended
provider must add or update its capture cells in the same change (new sources
use the generated provider-owned matrix section), and satisfy
the record types in [`sourcing-contract.md`](sourcing-contract.md).

### Provider-owned registration

Follow [the provider intake contract](provider-intake.md) and its checked-in
file template. The existing `LocalSource` registry remains the acquisition
registry; admitted provider shards generate its entries, Rust/TypeScript source
vocabulary, usage registration, fixture manifests and capture documentation.
Each adapter owns its roots, discovery, immutable acquisition, selected parser,
full sweep, watch roots, evidence declarations and accounting implementation.
Adding Pi, Hermes or another source requires no shared handwritten switch edits.

Local JS/Rust source plugins remain supported for stores outside the built-in
adapters. See [local source plugins](source-plugins.md#local-source-plugins).

### Add a fixture and a snapshot

A provider is not added until its log shape is in the checked-in corpus. Add at
least one fixture under `crates/ai-hist/tests/fixtures/<source>/` (the
directory the descriptor's `fixtures` names), register it in its provider-owned `providers/history-sources/<source>.json`
fixture manifest with the quirk it encodes, run `npm run providers:generate`
to update the corpus and README, and commit the generated
snapshot under `crates/ai-hist/tests/snapshots/<source>/`:

```sh
UPDATE_SNAPSHOTS=1 cargo test -p ai-hist --all-features --test fixture_corpus
```

`every_source_choice_has_a_fixture_or_an_exemption` is the registry test: every
`SOURCE_CHOICES` value is a descriptor, and every descriptor either names a
fixture directory holding at least one staged fixture with a committed
snapshot, or carries a fixture exemption for a source that has no provider log
on disk (no built-in source does today). `corpus_manifest_covers_every_fixture_file`
and `corpus_readme_lists_every_fixture_and_quirk` stop a fixture from being
added without being described, and `no_orphaned_snapshots` stops a snapshot
from outliving its fixture.

The snapshots are the *current* extraction, gaps included — they are the
review artifact for a parser change, not a statement of intent. Facts a
provider's logs contain that relayhistory does not capture yet are written as
`#[ignore = "closed by #<issue>"]` tests in the same file.

---

## Programmatic access

- **Native (napi)** — `listSessionCatalogPage(options?)` returns
  `{contractVersion, scope, sessions, nextCursor}`;
  `discoverSessions(options?)` runs a shallow scan and returns the rows plus
  the summary. The CLI renders the same collected
  result as JSONL when line-oriented records are more convenient. Both run on
  a blocking worker thread and accept `scope` / `sources` / `limit`, with `beforeMs` and
  `after` (the previous page's `nextCursor`) on the listing.
- **Native (napi), tool-result fidelity** — `getSessionEventsPage(...)` carries
  the columns above on every event; `getSessionUserTurnsPage(source,
  sessionId, options?)` returns one keyset page of user turns, each with the
  ordered `[{kind, toolUseId, byteLen, isError}]` blocks its message carried.
  A block's `isError` collapses five statuses into three states, and keeps
  "known" apart from "not yet known": `true` for `errored` and `cancelled`
  (both terminal, both stated by the provider), `false` for `completed`, and
  `null` only for `running`, `unknown` and rows indexed before the column
  existed. `null` is not "no error" — it is "no answer", and the full
  `result_status` stays on the event for a consumer that needs to tell a
  cancellation from a failure.
  Both are cache-only and derived from `session_events`, so they cannot
  disagree with the transcript. Both reads a page makes — the turn headers and
  each turn's blocks — run inside one deferred read transaction, so a sync
  writing concurrently cannot hand back a header whose blocks have moved or
  vanished behind a cursor that already advanced past it.
  A turn is what arrived on one user message. Each one also names its
  `precedingMessageId` and `followingMessageId` — the nearest messages recorded
  either side of it, from either side of the conversation — so a consumer can
  stitch a turn back into the message stream without re-reading the events.
  Both are `null` only when the session recorded no named message on that
  side; an event the provider left unnamed is passed over rather than nulling
  the field, since it is not a message a consumer could reference and the named
  message behind it still borders the turn. A later block of the same turn is
  never reported as the message that follows it.
  Membership is asserted through `event_source`, never inferred from `role`:
  only `tool_result` means "a block inside a message". A Claude subagent
  notification and a Codex `function_call_output` are both stored with
  `role = 'tool_result'` and both carry their own `message_id`, so grouping on
  role invented turns that never happened — a Codex rollout with one prompt and
  three outputs reported four. Codex has no in-message grouping at all: a Codex
  turn is the prompt alone, and its tool results are read through the event
  APIs, where a standalone result belongs. `approxTokens` is deliberately absent: every
  estimate available here is a bytes-per-token heuristic, and a heuristic
  served beside measured values is indistinguishable from a measurement at the
  call site.
- **Native (napi), markers and capabilities** — through the
  `sessionStoreCall` JSON dispatcher (see
  [architecture](architecture.md)), the SDK reads one keyset page of a
  session's markers — the records the event model cannot carry: compaction
  and summary boundaries, provider `system` rows, non-text content blocks,
  agent lifecycle events — with `getSessionMarkersPage(source, sessionId,
  options?)`, on the same `(tsMs IS NULL, tsMs, id)` order as tool calls and
  file edits, so an undated marker pages last through a null-timestamp
  cursor. `kind` is the classified vocabulary and `subkind` the provider's own
  type; a record no classifier knows is `unknown` with its type intact.
  `getSourceCapabilities(source)` answers, from the provider tables alone,
  the evidence kinds a hydration of that source covers, whether it can ever
  report `full`, and what its records establish about delegation — the same
  table `getSessionRelationships` returns as `capabilities` — so a consumer
  can ask before a first sync.
- **Native (napi), delegation** — `getSessionRelationships(options)` returns one
  session's edges in both directions plus the provider's capabilities;
  `getSessionTree(options)` returns the pre-order descendant tree bounded by
  `maxDepth` / `maxNodes`; `getSessionChildrenPage(options)` returns one keyset
  page of direct children. All three are cache-only, and a missing database is
  an empty result rather than an error — for the tree, the root-only result a
  session with no recorded delegation also returns.
- **TypeScript SDK** — `listSessionCatalog()` / `discoverSessions()` wrap the
  same contract for Node consumers, as do `getSessionRelationships()`,
  `getSessionTree()`, `getSessionChildrenPage()`,
  `getSessionUserTurnsPage()` / `getSessionUserTurns()` / `sessionUserTurns()`,
  `getSessionMarkersPage()` / `getSessionMarkers()` / `sessionMarkers()`,
  `getSourceCapabilities()`, and the `sessionDescendants()`
  / `sessionEventsIncludingDescendants()` iterators; see the SDK's own
  documentation for the exact signatures.
- **MCP** — the stdio server exposes the cache-only listing as a `list_sessions`
  tool, so an agent can enumerate recent sessions without triggering any
  provider I/O, delegation topology as the read-only
  `get_session_relationships` and `get_session_tree` tools, markers as
  `get_session_markers`, and the provider tables as
  `get_source_capabilities`. See the MCP package's documentation for their
  arguments.

Whatever the surface, `contract_version` means the same thing: check it, and
fail loudly on a version you do not know.

---

## Performance validation

The claims above are validated by a benchmark harness rather than by wall-clock
assertions in the test suite:

```bash
cargo test -p ai-hist-cli --test discovery_bench -- --ignored --nocapture
```

It builds a synthetic multi-provider archive in a temp directory, runs both
catalog operations plus a full `ai-hist sync` against it, and prints a
measurement table. Every assertion it makes is an *operation count* — bytes
read, files opened, shallow reads, rows returned — because those hold on any
machine; timings are printed for the reader and never asserted.

Representative multi-provider numbers from one run (debug build,
450-session archive, 14.7 MB):

| Measurement | Result |
|---|---|
| Cached listing, `--limit 20` at 1 000 catalog rows | 0.13 ms |
| Cached listing, `--limit 20` at 20 000 catalog rows + 100 000 history/event rows | 0.13 ms |
| Cached listing, `--limit 2000` at 20 000 rows | 8.6 ms |
| `discover --limit 5` over a 90-session / 6.2 MB archive | 5 shallow reads, 1.6 MB read (26% of the archive) |
| `discover --limit 5` over the same archive grown to 450 sessions / 14.7 MB | 5 shallow reads, **the same 1.6 MB** (11%) |
| `sessions discover` (cold, whole archive) | 11.9 MB read, 450 rows, ~1.7 s |
| `sessions discover` (rescan, nothing changed) | 0 file-backed shallow reads, ~0.08 s |
| `ai-hist sync` (full ingest, same archive) | reads all 14.7 MB, writes 62 451 history/event rows, ~46 s |
| Cached listing after the entire archive is deleted | same 50 rows, 0.41 ms |

The shape is what matters, not the absolute numbers: the cached listing tracks
the rows you asked for and ignores both catalog size and event volume; a
bounded request's cost is fixed by its limit; and a shallow refresh of a whole
archive cost roughly 1/27th of a full ingest of the same archive. OpenCode's
fixed-limit benchmark is documented separately in `benchmarks.md`; its
operation counters stay at 20 candidates, 41 queries, 60 returned records, and
zero claimed bytes for both 1,000- and 10,000-session stores.

Complementary structural coverage lives in the unit tests:
`the_catalog_listing_is_served_by_an_index_not_a_table_scan` (EXPLAIN QUERY
PLAN), `the_catalog_query_reads_only_the_sessions_table`,
`bounded_reads_do_not_grow_with_the_size_of_the_archive`, and
`a_head_read_stays_inside_its_budget_on_a_very_large_transcript`. OpenCode adds
`opencode_selected_session_queries_use_provider_indexes` and the ignored
`opencode_fixed_limit_scaling_report` benchmark.

---

See also: [`getting-started.md`](getting-started.md) (human setup) ·
[`agent-integration.md`](agent-integration.md) (agent-facing surfaces) ·
the `Schema` section of the top-level `README.md`.


### Limited discovery and connector aliases

A limited discovery run is a bounded preview, not a complete inventory of every
connector observation. After its session budget is filled, it may reconcile
additional candidates that explicitly identify an already emitted session. It
does not read every remaining opaque path to discover whether it aliases that
session: doing so would turn a small preview into a full archive scan. Unread
candidates do not withdraw or delete observations from previous scans.

To collect observations from another connector that enumerates opaque paths,
select that connector in a separate discovery call, or run discovery without a
limit. Its observation is then retained independently alongside existing
connectors. The read-budget and source-registry tests cover both behaviors.

---

## Lifecycle facts

`lifecycle` holds what a harness's own store says about a thread. Each fact
is read from one named place; nothing is inferred from a transcript, and a
source with no row below has none of these facts in the stores this crate
reads, so its `lifecycle` is `{}`.

| Source | Fact | Read from |
|---|---|---|
| `codex` | `archived`, `archived_at_ms` | `state_5.sqlite` `threads.archived` (0/1), `threads.archived_at` (Unix seconds) |
| `codex` | `pinned` | `threads.is_pinned` (0/1), on builds that have the column |
| `codex` | `parent_session_id` | `threads.source` JSON, `$.subagent.thread_spawn.parent_thread_id` |
| `codex` | `reasoning_effort` | `threads.reasoning_effort` |
| `opencode` | `archived`, `archived_at_ms` | `opencode*.db` `session_v2.time_archived` (Unix ms; null is not archived) |
| `opencode` | `parent_session_id` | `session_v2.parent_id`; `session.parent_id` on an OpenCode 1 store |
| `opencode` | `forked_from_session_id` | `session_v2.fork_session_id` |
| `opencode` | `shared` | `session_v2.share_url` set |
| `claude` | `archived`, `archived_at_ms` | the Claude desktop app's `claude-code-sessions/<account>/<organization>/<id>.json`: `isArchived`, `archiveSetAtMs`, matched to the session by `cliSessionId` |
| `claude` | `parent_session_id` | the same file's `spawnedFrom.sessionId`, resolved to that app session's `cliSessionId` |
| `claude` | `reasoning_effort` | the same file's `effort` |
| `cursor` | `archived` | the editor's `globalStorage/state.vscdb`, `composerHeaders.isArchived` (0/1) by `composerId` |
| `grok` | `compaction_count` | the session directory's `signals.json` `compactionCount` |
| `grok` | `reasoning_effort` | the session directory's `summary.json` `reasoning_effort` |
| `antigravity` | `parent_session_id` | `conversation_summaries.db` `conversation_summaries.parent_conversation_id` |
| `antigravity` | `archived` | the same database's search index, `conversations_fts.archived` (0/1), when every indexed chunk of the conversation agrees |
| `kilo` | `parent_session_id` | `kilo.db` `session.parent_id` |
| `goose` | `parent_session_id` | `sessions.db` `sessions.parent_session_id` |
| `kimi` | `archived`, `renamed` | the session's `state.json`: `archived`, `isCustomTitle` |
| `droid` | `renamed` | the transcript's `session_start` record, `isSessionTitleManuallySet` |
| `omp` | `renamed` | the title slot's `source`: `user` is renamed, `auto` is not |
| `qwen-code` | `renamed` | the latest `custom_title` record's `systemPayload.titleSource` being `manual` |
| `grok-bot` | `pinned` | the companion roster row's `pinned` |
| `mistral-vibe` | `reasoning_effort` | `runtime-state.json` `session_metadata.reasoning_effort` |

Claude Code itself records no archive state, so a `claude` session the desktop
app never ran has none. Codex's `threads.name` is written for generated names
as well as renames and so does not set `renamed`.

Codex, OpenCode, Cursor and the Claude desktop app keep these facts in a
store that moves without the transcript moving. `sync` reads each in a pass of
its own after the source's sessions are catalogued, skips a store that has not
changed, and counts those stores in the fingerprint that decides whether a
sweep runs at all -- so archiving a thread is picked up by the next `sync` even
when no transcript changed. Watch coverage varies by provider. Codex also watches its
[SQLite directory](../crates/ai-hist/src/providers/codex/mod.rs) for
`state_<digits>.sqlite` and `thread_history_<digits>.sqlite` files and their
`-wal`, `-shm` and `-journal` sidecars. Changes outside a provider's watch
roots or filters depend on a subsequent sweep.

The Cursor editor rewrites `state.vscdb` for everything it remembers, so the
fingerprint counts a digest of its `composerHeaders` archive flags rather than
the file: only a composer archived, unarchived, added or removed runs a sweep.

A store that is there and cannot be read -- a locked database, a session file
or sidecar the process may not open -- is not "says nothing". What could be
read is applied, the sweep is not counted as complete, and the next `sync`
reads the store again. A file that is missing, or is not JSON, has no facts.

Unarchiving clears `archived_at_ms`: a session whose store says it is not
archived carries `archived: false` and no archive time. An OpenCode session
held in more than one `opencode*.db` takes its facts from the first store that
holds it, the one its catalog row is indexed from.

Droid, OMP and Grok Bot skip a session whose source has not changed; their
parser generations moved with this contract, so sessions catalogued before it
are read once more and gain their facts on the next `sync`.

The session change feed carries the column as stored, `lifecycle_json`: the
same object as text, or null.
