# Embedding relayhistory from Rust — the sourcing SDK

The `ai-hist` crate is the supported way for another Rust program to read
coding-agent session evidence without parsing harness logs itself. This guide
is for that program's author: the surface the crate exposes on its **default
features**, and the rules that surface is governed by.

Everything a consumer needs is one type, `ai_hist::SessionStore`, its operations,
and the typed structs they return. Nothing on this surface names a
`rusqlite` type, and no JSON column reaches a consumer as a string. This is the
surface [`docs/sourcing-contract.md`](sourcing-contract.md) is delivered
through and the ADR
[relayhistory owns session sourcing](decisions/2026-09-19-relayhistory-owns-session-sourcing.md)
decided on.

The companion example is [`examples/rust-consumer`](../examples/rust-consumer):
a standalone Cargo project outside this workspace that depends on the published
crate, syncs a corpus into a throwaway `HOME`, walks the catalog, prints usage
totals by model and drains the change feed. It is built on every pull request
against this checkout and, nightly, against the crate crates.io serves.

For a provider's current local profile, call `store.session_profile(&reference)`.
Grok Bot returns its roster name and recorded avatar shape/color, plus an inline
raster image when available. This optional read uses only the companion metadata
in that session's account slot. It works on read-only stores, does not hydrate
the transcript, and never fetches network images or credentials. Consumers render
and animate the observed avatar settings; missing metadata returns `None`.

```toml
[dependencies]
ai-hist = "0.24"
```

```rust,no_run
use ai_hist::{CatalogQuery, SessionQuery, SessionStore, StoreOptions, SyncOptions};

fn main() -> Result<(), ai_hist::Error> {
    let store = SessionStore::open(StoreOptions::default())?;
    let report = store.sync(SyncOptions::default())?;
    println!("swept={} changed={}", report.swept, report.changed.len());
    for row in store.sessions(CatalogQuery::default()) {
        let row = row?;
        let Some(evidence) = store.session(&row.session_ref(), SessionQuery::default())? else {
            continue;
        };
        for message in &evidence.messages {
            if let Some(usage) = &message.usage {
                println!("{} {:?} in={} out={}", row.session_id, message.request_id, usage.input_tokens, usage.output_tokens);
            }
        }
    }
    Ok(())
}
```

## What `SessionStore` is for

RelayHistory is the single owner of acquiring, parsing and storing session
evidence for every harness ([ADR](decisions/2026-09-19-relayhistory-owns-session-sourcing.md)).
`SessionStore` is the one public entry point to that store from Rust: it opens
`ai-history.db`, runs the local sweep that fills it, and reads evidence back as
typed rows. Everything else the crate can do — search, statistics, local
export, remote connectors — is workspace surface behind the `unstable-internal` feature
and is not part of the contract.

The store is an **in-process** library, not a daemon. A handle you open
read-write is a writer in your process; the crate makes every writer go through
its own schema, migrations, sync lock and WAL busy handler, but it cannot make
your process not be one. Open with `read_only: true` when you only read (see
[Store shape](decisions/2026-09-19-relayhistory-owns-session-sourcing.md#store-shape-one-writer-implementation-not-one-writer-process)).

What the facade owes you, and what it asks in return:

- **Typed rows, never a connection.** No method takes or returns a `rusqlite`
  type; the public-API snapshot (below) fails CI if one appears. The schema is
  explicitly not a contract, and a query you write against it can break on any
  release.
- **One session, one snapshot.** `session()` reads every table for a session
  inside one deferred read transaction, so the parts cannot disagree with each
  other, and `SessionQuery { include_text, kinds }` is how a consumer bounds
  what that costs. The catalog walk pages internally on a keyset and holds one
  snapshot for the life of the iterator, so drain or drop it promptly.
- **Grouped requests.** One API request is several stored rows for every
  provider, by a different rule for each. The facade groups them into
  `SessionEvidence::requests`; counting messages yourself over-reports a
  session by its block count.
- **Facts, not estimates.** A counter the provider did not write is `None`, a
  measurement the provider destroyed is a diagnostic, and no number is ever
  clamped, estimated or priced.
- **Nothing is a silent no-op.** A sweep turned away by another process's lock
  is `Error::SyncLocked`, a read-only handle asked to write is
  `Error::UnsupportedOperation`, and a watermark the store cannot serve is
  `Error::WatermarkAheadOfStore`.

## The nineteen operations

| Method                                           | Provider I/O                                | Database work                                                             | Lock                                             |
| ------------------------------------------------ | ------------------------------------------- | ------------------------------------------------------------------------- | ------------------------------------------------ |
| `SessionStore::open(StoreOptions)`               | none                                        | creates and migrates the schema (writable); checks it (read-only)         | none                                             |
| `discover(DiscoveryOptions)`                     | provider metadata only, stamp-gated         | shallow catalog upserts                                                   | none (SQLite serializes writes)                  |
| `sync(SyncOptions)`                              | full local sweep, fingerprint-gated         | migrations + ingestion + shallow discovery                                | `SyncRunLock`, whole run                         |
| `hydrate(&SessionRef, HydrateOptions)`           | one session and its bounded related files   | transactional evidence + checkpoint upsert                                | per-session hydration lock                       |
| `source_observation(&ObservationKey)`            | none                                        | one observation, checkpoint and revision read                             | none (one read snapshot)                         |
| `apply_source_observations(SourceObservationBatch)` | none — the connector already enumerated | shallow catalog upserts under the connector identity                      | none (SQLite serializes writes)                  |
| `apply_source_evidence(SourceEvidenceSubmission)` | none — the connector already acquired    | atomic evidence reconcile against the observation's records               | the snapshot's expected observation revision     |
| `watch(WatchOptions) -> WatchHandle`             | fs-event or polling driven ticks            | a `sync` per tick, or a shallow `discover` when `kind` is `Discover`      | `SyncRunLock` on a sync tick; none on discover   |
| `sessions(CatalogQuery) -> CatalogIter`          | none                                        | keyset-paged reads over `sessions`                                        | none (WAL reader)                                |
| `session(&SessionRef, SessionQuery)`             | none                                        | every table for one session, on one snapshot                              | none (one deferred read transaction)             |
| `session_identities(IdentityQuery)`              | none                                        | one covering index seek per identity per table that holds it              | none (one read snapshot per page)                |
| `has_session(&SessionIdentity)`                  | none                                        | one indexed existence probe per table                                     | none (one read snapshot)                         |
| `delegated_descendants(&[SessionIdentity])`      | none                                        | one indexed lookup by parent per session reached                          | none (one read snapshot)                         |
| `delegated_by(&SessionIdentity)`                 | none                                        | one indexed lookup by child                                               | none (one read snapshot)                         |
| `changes_since(Watermark, ChangeQuery)`          | none                                        | one indexed revision-range read per kind per page, plus tombstones; a session drain seeks that session's index instead | none (one read snapshot per page) |
| `head_revision() -> Watermark`                   | none                                        | one read of the feed head                                                 | none                                             |
| `forget_evidence(ForgetScope, ForgetOptions)`    | none                                        | batched deletes of the named sessions' evidence; catalog rows to shallow  | `SyncRunLock`, whole run                         |
| `compact(CompactOptions)`                        | none                                        | FTS segment merge, `VACUUM`, WAL truncate                                 | `SyncRunLock`, whole run                         |
| `Source::capabilities() -> SourceCapabilities`   | none                                        | none — static                                                             | none                                             |

### `open`

```rust
pub struct StoreOptions {           // #[non_exhaustive]
    pub db_path: Option<PathBuf>,
    pub home: Option<PathBuf>,
    pub roots: Option<ProviderRoots>,
    pub read_only: bool,
}
```

`StoreOptions` is `#[non_exhaustive]`: build it from `default()` with the
chainable setter named after each field, not with a struct literal.
`DiscoveryOptions`, `SyncOptions`, `HydrateOptions` and `ForgetOptions` have
the same setters.

```rust
let store = SessionStore::open(
    StoreOptions::default()
        .db_path("/srv/history/ai-history.db")
        .home("/home/agent")
        .read_only(true),
)?;
```

| Field | Meaning |
| --- | --- |
| `db_path: Some(path)` | Open exactly this file. Created (with its parent directory) unless `read_only`. |
| `db_path: None`, `home: Some(dir)` | `<dir>/.local/share/ai-hist/ai-history.db`. |
| `db_path: None`, `home: None` | The CLI's database: `$AI_HIST_DB` if set, else `$XDG_DATA_HOME/ai-hist/ai-history.db` if `XDG_DATA_HOME` is set, else `~/.local/share/ai-hist/ai-history.db` (`HOME`, or `USERPROFILE` on Windows). |
| `home` | Also the directory the providers are rooted at when `roots` is `None`: `<home>/.claude`, `<home>/.codex`, `<home>/.grok`, `<home>/.local/share/opencode/`. `None` means the process `HOME`. Ignored when `roots` is set. |
| `roots: Some(ProviderRoots)` | Exactly where each provider keeps its sessions, resolved by the caller. |
| `read_only` | Open without creating or migrating. `discover`, `sync`, `hydrate`, `watch`, `forget_evidence`, `compact`, `apply_source_observations` and `apply_source_evidence` are `Error::UnsupportedOperation`; `source_observation` still reads. |

**Provider roots.** `ProviderRoots::from_env(home)` is the CLI's resolution —
`CLAUDE_CONFIG_DIR`, `CODEX_HOME`, `GROK_HOME`, `OPENCODE_DB` and
`OPENCODE_STORAGE_DIR`, each replacing one provider's
root when set to a non-empty value, read once at construction and stored — and
is what `roots: None` derives from `home`. `ProviderRoots::from_home(home,
opencode_db)` reads nothing from the environment at all, and is what a test or
an embedder with its own layout passes: an embedder that stages its own `HOME`
and runs under a shell exporting `CODEX_HOME` would otherwise sweep the user's
real rollouts into its store. Whichever way they are resolved, the store
resolves them **once** at `open` (`SessionStore::roots()`), and `sync`,
`hydrate`, `watch` and `SourceCapabilities::watch_roots` all read that one
value, so a session the sweep catalogued is always hydrated from the same tree.
A nonblank `CODEX_SQLITE_HOME` selects the directory containing the Codex SQLite
databases. When it is unset or blank, the databases use the configured Codex root.
Embedders can set a mapped guest SQLite directory with
`ProviderRoots::from_home(home, opencode_db).with_codex_sqlite_home(sqlite_dir)`
and assign the guest rollout directory to `roots.codex`.
Nothing on those paths reads the environment afterwards.

**Schema and read-only opens.** A **writable** open migrates the database to
the shape this crate version reads. A **read-only** open cannot, so it checks
the catalog, marker, relationship, per-request usage and change-feed schema and
refuses at `open` with `Error::StaleSchema` (`DATABASE_STALE_SCHEMA`), naming
the remedy — open it writable once, or run a sync — rather than handing back a
handle whose first read dies inside a query. `Error::is_stale_schema()` is the
predicate a caller that *may* write uses to decide to reopen writable; it is
the wrong answer to every other failure, which is why it is its own variant. A
read-only handle truly adds no writer to the machine — the integration the ADR
prefers when freshness is somebody else's job. Migrations are forward-only: a
database written by a newer crate is not guaranteed readable by an older one.

### `discover`

The shallow catalog sweep, without the full parse: every local provider's
sessions read from metadata and upserted as `DiscoveryState::Shallow` rows. A
session whose source stamp has not moved is served from the catalog unread.
Nothing is hydrated; a caller that indexes only the sessions it picks runs
`discover` for the catalog and `hydrate` for each pick. It takes no
`SyncRunLock`, so it never waits behind a sweep.

`DiscoveryOptions { sources, limit, stop, skip_protected_folder_identity }`:
`sources: None` reads every local source and `Some(vec![])` reads none;
`limit` caps the rows read, newest first across providers — leave it `None`
for a catalog a caller repeats, or every run sees only the same newest
sessions. `skip_protected_folder_identity` (default `false`) keeps a working
directory whose first component under the user home is `Desktop`,
`Documents`, or `Downloads` as that raw path: discovery does not canonicalize
it, probe `.git`, or read Git config. A provider `repo_url` is still preferred
and does not read the directory. On macOS those three names match
case-insensitively. A source-plugin observation submitted with
`discoverSessions`, and a `SourceObservationBatch` that calls
`skip_protected_folder_identity`, use the same flag. Sync and hydrate do not
take the option
and still resolve every directory. `DiscoveryReport { discovered, skipped_unchanged,
diagnostics }`: one provider failing is a `DISCOVERY_FAILED` diagnostic, never
an error for the rest.

### Stopping and progress

`discover`, `sync` and `hydrate` each take an optional `StopToken` in their
options (`stop`). Clones share one flag: stop it from any thread and the call
returns `Error::Cancelled` at the next provider, file or record boundary. A
`sync` waiting for the `SyncRunLock` stops waiting too. Committed chunks stay;
the unfinished transaction rolls back and the next call resumes from its
checkpoint.

`SyncOptions::progress` takes a `ProgressObserver`, called on the sweeping
thread with a content-free `CaptureProgress { source, processed_files,
total_files }` as each provider's files are read — no paths, no session text.
Unchanged files count as processed. OpenCode counts its SQLite database as
one file, or one session file per session in the legacy JSON tree. Codex's
SQLite fallback reports its bounded thread batch as `source: "codex-sqlite"`.

### `sync`

The sweep `ai-hist sync` runs: every local provider, the stat-only source
fingerprint fast path unless `SyncOptions::force`, shallow discovery at the end.
It takes the same `SyncRunLock` (an exclusive advisory lock on
`<db>.sync.lock`) the CLI, the napi addon and every plugin take. When another
process holds it, `sync` waits up to `SyncOptions::lock_timeout_ms`, re-trying
every 100 ms, and then returns `Error::SyncLocked { path, waited_ms }`. The
default timeout is `0`: one try; a budget above seven days is treated as seven
days, the same ceiling the watch intervals have. **It is never a silent no-op**; a caller that
asked for a sweep and got none is told.

`SyncOptions::sources` scopes the sweep to the named sources. A scoped sweep
always reads them, whatever `force` says, and neither consults nor stores the
source fingerprint or the destination marker: both are statements about every
source, so the next unforced full sweep still compares against the last full
one and sees whatever moved in the sources a scoped sweep left out. Each
source's own cursors and stamps are written as usual. `Some(vec![])` reads
nothing and reports `swept: false`.

Codex SQLite recovery is a bounded backstop for threads whose rollout was
pruned or truncated: a sweep reads at most 50 threads, newest first, and saves
a cursor so later sweeps continue the backlog before the all-source
fingerprint can skip it. By default only threads updated in the last 30 days
are eligible. `SyncOptions::codex_sqlite_max_age_days` overrides that window;
`Some(0)` disables it. When the option is `None`,
`AI_HIST_CODEX_SQLITE_MAX_AGE_DAYS` is read, then the 30-day default is used.
Threads with a complete rollout are never projected from SQLite.

`SyncReport { swept, changed, head_revision, diagnostics }`: `swept` is false when the fingerprint matched
and nothing was opened. `changed` lists the `SessionRef`s whose catalog row was
created or changed while the call held the lock — swept or not — derived from
a per-row digest of the `sessions` table taken after the lock was acquired and
again before it was released, not from the provider walk. A row another
process wrote while this call was still waiting for the lock is not counted;
another sync cannot land inside the window (it needs the same lock); a
hydration writes the catalog outside it, so one that lands inside the window is
included even when the sweep itself opened nothing. `watch` reports a
hydration between ticks once, on the next tick; per-row attribution to one
writer is what the change feed's `revision` stamp is for. `head_revision` is
the feed head's revision after the sweep; `changes_since` is what judges a
stored watermark, epoch and revision, when the consumer resumes. Every catalog
column takes part except the two bounded text excerpts (`first_prompt`,
`last_assistant_text`): a new session, new activity, a moved source stamp or
discovery state, a re-resolved or inherited `project_key`, a metadata field the
shallow read filled in. Once every catalog write stamps a revision (the change
feed's `revision`), the digest can become a read of that one column.

`diagnostics` lists what providers skipped and carried on without, as
`SyncDiagnostic { source, code, message, subject }`: a Codex SQLite store pair
that is missing, unsupported or unreadable is `SESSION_SOURCE_UNAVAILABLE`
(the rollouts are still read); one thread or related child that could not be
captured is `EVIDENCE_PARTIAL` with the thread as `subject`. The facade is
quiet — no progress on stdout, no skip on stderr — so the report is where a
host learns that a pass left history out; `ai-hist sync` prints the same
skips on stderr. A `watch` tick carries them as `TickReport::diagnostics`, and
a hydration folds its own into `HydrateReport::diagnostics`.

### `hydrate`

`SessionRef::Id { source, session_id }` hydrates a catalogued session the way the npm
CLI's `ai-hist sessions hydrate` does (a session never discovered is `Error::SessionNotFound`).
`SessionRef::Path { source, path }` is the hook fast path: the transcript is
read by locator before any catalog row exists, and it is accepted only for
sources whose `SourceCapabilities::hydrates_by_path` is true (Claude Code
today); the rest answer `Error::HydrationUnsupported`. `session()` applies the
same rule to a path reference: a path names one session only where the
provider keeps one session per file, and OpenCode's rows all carry the provider
database as their locator, so a lookup by it would answer with an arbitrary
session rather than the one meant. `HydrateOptions {
include_related }` (default `true`) also hydrates the bounded related
transcripts beside the session — Claude subagent sidecars, Codex child rollouts
— and never walks the rest of the provider root.

`HydrateReport` carries the resolved `session`, a `HydrateStatus`
(`Hydrated` for a first ingestion, `Updated` when a changed source was read on
top of an existing checkpoint, `Unchanged`, `CapabilityLimited`, and for the
path form `Missing`, `Unidentified`, `Mismatched`), the engine's `Capability`
classification (`Full`, `Partial`, `ShallowOnly`), the `coverage` kinds — the
source's `SourceCapabilities::evidence_kinds`, the same set `session()` reports,
narrowed by the request (no `Relationship` when `include_related` is off) —
`related` sessions, `bytes_read` and diagnostics. A missing transcript is a status, not an error: a
hook fires inside the harness's tool call, and a file that was cleaned up
before the hook ran is an answer.

Capture progress output is scoped to the current operation and thread.
Facade sync, discovery and hydration suppress optional progress and quiet-aware
skip diagnostics;
explicit CLI progress calls restore the caller's prior policy when they finish,
including on errors or unwind. Shallow-read workers inherit the operation's
policy without changing concurrent callers.

### Source connector intake

The three `*_source_*` operations are how a host composes an external source
connector — a plugin helper process, an embedded adapter — into this store.
They are the same transport-free boundary `ai-hist-napi` exposes to the
TypeScript SDK's plugin loader; the provider's network calls, credentials and
transports stay outside the engine, in the connector the host runs.

A driver runs one enumerate/apply cycle per connector:

1. The connector enumerates its sessions into `SourceObservation` rows (a
   `ShallowSession` plus an opaque `raw_locator` it gets back at hydration)
   and the host lands them with
   `apply_source_observations(SourceObservationBatch)`, keyed by
   `connector_id` + `connector_instance` + `location`. Rows enter the normal
   shallow catalog; a remote observation never merges with or overwrites the
   same session's local provenance.
2. Before acquiring evidence for one session the host reads
   `source_observation(&ObservationKey)`: the stored observation, its
   checkpoint and the `revision` it must fence the apply with.
3. The connector acquires and normalizes evidence into
   `NormalizedSourceEvidence` — the kinds it covers and the records it holds
   — and the host applies it with
   `apply_source_evidence(SourceEvidenceSubmission)`, carrying the revision
   from step 2. Intake validates every record's identity and columns and
   reconciles the snapshot atomically: a covered kind's records replace, an
   omitted kind's stay. A concurrent writer that moved the observation
   forward makes the revision stale, and the apply is refused
   (`SOURCE_REVISION_CONFLICT`) rather than replacing newer evidence.
   `include_related: Some(false)` scopes coverage to the one thread, exactly
   as `HydrateOptions::include_related` does.

When a direct local source is retired, the store compares retained remote
records against the canonical payload before deleting local evidence. Only exact
matches gain remote ownership; conflicting snapshots remain stored and protected
from overwriting local evidence, including on replay after retirement. This
handoff uses separate local ownership metadata, so it does not modify acquired
connector snapshots or invalidate their revision fences. Matching connectors can
withdraw their own shares independently. Legacy snapshots without normalized
per-record evidence cannot prove support and remain conservative.

`ObservationKey`, `SessionObservation`, `ObservationCheckpoint`,
`ObservationState`, `NormalizedSourceEvidence`, `SourceObservation`,
`SourceObservationBatch`, `SourceEvidenceSubmission`, `DiscoverySummary` and
`HydrateSessionResult` are part of the default surface for this.

Ordering is an optional source fact on session-event payloads:
`source_order` is a nonnegative integer within `(source, session_id, ts_ms)`;
public `Block::source_order` exposes it. Preserve it verbatim through exports,
including paged exports; do not derive it from array position, record identity
or destination row IDs. The record array may be shuffled without changing
conversation order. Absent/null means unknown. Mixed known/unknown buckets
have deterministic rendering but no claimed order for unknown events. An
incremental append to a legacy bucket leaves new ranks unknown until a full
source read establishes its order.

Known order conflicts across retained observations fail atomically with
`SOURCE_ORDER_CONFLICT`. A partial-kind submission does not withdraw the prior
event snapshot. A legacy observation cannot clear known canonical order, even
when it is the remaining support after local retirement. Native
rewrites preserve event row IDs and change only ranks when order changes.
Event cursors retain `{ts_ms,id}`: reads resolve the current rank through that
stable row, reject a row belonging to another source/session or ordered
timestamp, and
return `STALE_EVENT_CURSOR` when a deleted row cannot be positioned safely in
an ordered timestamp bucket. A cursor is not a snapshot across mutations;
restart the read after an order-changing revision. New user-turn cursors use the
first event row in the turn, keeping its timestamp and row ID together even
when no block has recorded source order. Old user-turn cursors whose
`MIN(timestamp)` and `MIN(id)` came from different rows require a fresh read:
they return `STALE_EVENT_CURSOR` because translating them to the new ordering
could silently repeat or skip turns. Old cursors that identify an actual row
continue to work. Evidence contract 5 covers these ordering semantics.

Full Claude sweeps release SQLite's writer lock between chunks when the
captured scope contains only local evidence with dense, known ranks. A
source-wide file lock protects Claude evidence across those commits;
competing Claude acquisition, forget and retention operations yield or
report busy, while unrelated database writes can proceed. Reads that may
reconcile legacy, shared or sparse ranks retain a single transaction so an
ordering conflict rolls back the whole read. Unattributed transcripts can
contain multiple session IDs, so their eligibility check covers all Claude
sessions. In-memory databases also retain single-transaction staging.

### `watch`

The `ai-hist watch` loop on its own thread, as an iterator of `TickReport`s.
Filesystem events over the providers' roots drive it when the crate is built
with the `fs-events` feature and `WatchOptions::use_fs_events` is on; it polls
at `poll_interval_ms` otherwise, with a `slow_poll_ms` backstop either way.
With `WatchOptions::leading_edge` (the default), a filesystem event that
finds the loop quiet is swept after a 10 ms settle, not after `debounce_ms`.
Events inside the window that sweep opens coalesce into one trailing tick
when the window closes, so a burst costs at most two sweeps, and sustained
writes tick once per `debounce_ms`. A filesystem-event tick sweeps only the
sources whose watched roots fired inside its window, and only the transcripts
under the paths that changed. A Claude append reads that transcript.
`TickReport::sources` names the sources. Startup, backstop and manual ticks,
and an event the loop cannot place under a root (a rescan notice), are full
sweeps with `sources: None`. An event placed under a root but not under the
path that root walks reads that source's whole tree. A tick is the same
locked `sync` when `WatchOptions::kind` is `WatchTick::Sync` (the default,
including options serialized before the field existed); one that finds the
lock held reports
`contended` and is retried by the loop rather than counted as done.
`WatchTick::Discover` (`SessionStore::watch_discover`) runs a shallow
discover instead and does not parse transcripts or write evidence. A
filesystem event discovers only the sources whose roots it landed under. A
startup, poll or backstop tick discovers every configured source. An event
under no watched root discovers nothing on that tick (`sources` is an empty
list) rather than falling open into a capture; the backstop covers the rest.
The loop's entry filter, including OpenCode's, still drops a write that is
not evidence, so that write does not discover. A discover tick leaves
`swept`, `skipped_unchanged`, `contended` and `changed` clear.
`TickReport::kind` says which tick ran. A failed
sweep arrives as an `Err` and the loop keeps running; the rolling catalog
baseline survives it, so rows a failed sweep had already committed are
reported by the next tick that succeeds rather than lost. `WatchHandle::stopper()`
hands another thread a `WatchStop`; iteration ends once the loop has stopped
and every reported tick has been read, and dropping the handle stops it.
Stopping cancels the sweep in flight at its next provider, file or record
boundary rather than waiting it out; `WatchOptions::stop` takes a caller's
`StopToken` for the same purpose (and `WatchStop::stop` stops it too). A
cancelled tick arrives as a `TickReport` with `cancelled` set — neither swept
nor an error — and the loop ends after it. `next()` blocks on the report
channel itself, so an idle watch costs its consumer no wakeups;
`next_timeout(timeout)` waits at most `timeout` for a tick, and a `timeout`
too large to name an instant simply waits without one. Each report carries
`elapsed_ms`, the sweep's wall time, and, for a filesystem-event tick,
`first_event_age_ms`: how long before the report the first event behind it
arrived, so capture lag splits into the debounce window, the sweep and the
hand-off. It counts from the oldest change the tick covers, so it also
includes any time that change spent deferred behind a sweep already in
flight and waiting out contention retries for the sync lock; it is not just
the debounce window plus `elapsed_ms`. A cancelled tick's `changed` still
lists what its sweep committed before the stop.

### `sessions`

The catalog, newest first, paged internally on
`(last_activity_ms DESC, source ASC, session_id ASC)` so a page boundary inside
one millisecond neither drops nor repeats a row. Every page is read on one
SQLite snapshot, taken at the first row and held until the iterator is dropped
— the order key is `last_activity_ms`, which a concurrent sync moves, and pages
on separate snapshots would skip or repeat a session that moved across the
cursor. A WAL reader blocks no writer but pins the WAL while it lives, so drain
or drop the iterator promptly. (A sweep that ends while it is open checkpoints
passively; only a WAL past 4 MiB whose frames are all copied is truncated, and
that waits on a reader for at most 100 ms, holding other writers back no
longer than that — #336.) `CatalogQuery { scope,
sources, project_key, before_ms, page_size }` — `sources: None` is every
source, `Some(vec![])` an allowlist that admits none and yields no rows. `CatalogSession` is the typed
catalog row — `source: Source`, `project_key`, `discovery_state`, the
provider-observed metadata — and `session_ref()` turns it into the reference
`session` takes.

### `session_identities`

Every session the store holds evidence for, catalogued or not:
`session_identities(IdentityQuery { after, limit })` returns up to `limit`
distinct `SessionIdentity { source_name, session_id }` after `after`, in
`(source_name, session_id)` byte order; continue with the last one returned,
and an empty page is the end. `limit` is clamped to `1..=10_000`, and zero
means 1,000. A session counts when any evidence table stores a row under it:
`sessions`, `history`, `session_events`, `tool_calls`, `file_edits`,
`session_markers`, `session_relationships` (under the parent),
`session_presences`, `session_commit_links`, `session_observations` and
`observation_evidence`. The catalog alone misses evidence that arrives without a catalog row — a
subagent sidechain's events, a prompt-log entry, a connector's observation — so
this is the read for anything that decides which sessions exist, such as a
consent baseline. A prompt that names no session is under none, an empty
source or session id names no session, and a child session that only a relationship
names is not an identity until something is stored under it; every identity
listed is one `ChangeQuery::session` accepts. These are exactly the non-empty `(source_name, session_id)`
pairs the change feed reports. `source_name` is the stored text;
`SessionIdentity::source()` parses it, and is `None` for a source this build
does not know.

No payload is read. Each table offers its next identity after the cursor
through a covering index that leads with `(source, session)`, one seek
however many rows the session holds, and the smallest offer is the next
identity:

```text
SEARCH session_events USING COVERING INDEX idx_session_events_session ((source,session_id)>(?,?))
SEARCH sessions USING COVERING INDEX idx_sessions_identity ((source,session_id)>(?,?))
```

`has_session(&SessionIdentity)` answers whether one identity exists, by the
same tables and rule: true exactly when the listing would name it, so every
session an embedder counts is one it can select, and false for an empty source
or session id. It is one indexed existence probe per table, all on one
snapshot.

`delegated_descendants(&[SessionIdentity])` lists every session reached from
the given ones through delegation — the subagents and child threads they
delegated work to, and those children's own delegations, plus the local
transcript a remote Claude session was materialized as — whether or not the
catalog holds them, in identity order and never including the given sessions.
It returns the whole reachable work, never a truncated part of it.
Continuity (a fork, resume or continuation) is not followed: those are
conversations of their own. An embedder sharing a session's work shares these
with it. `delegated_by(&SessionIdentity)` is the other direction: the sessions
that delegated work to one, empty for a session of its own. Each descendant's
evidence is read with `session()` by its id; see
[delegated children](#delegated-children).

A delegated child is part of its parent's work, not a session to offer apart
from it. Setting `CatalogQuery { exclude_delegated: true, .. }` or calling
`IdentityQuery::exclude_delegated()` leaves delegated children out of
`sessions` and `session_identities`, so a listing names only conversations of
their own; forks, resumes, continuations and materialized local transcripts
stay listed.

Every seek of a page reads one snapshot, so a page is the store at one
moment; an identity written between pages is seen only if it sorts after the
cursor. The catalog's arm needs `idx_sessions_identity`, which a writable open
adds; a read-only store over a database without it answers
`session_identities` with `StaleSchema`, and keeps every other read.

### `session`

Everything the store holds about one session, on one SQLite snapshot:

```rust
pub struct SessionEvidence {
    pub session: CatalogSession,
    pub prompts: Vec<Prompt>,                 // history rows; every source
    pub messages: Vec<Message>,               // one per message_id, with typed blocks
    pub tool_calls: Vec<ToolCall>,            // args: Option<serde_json::Value>
    pub tool_results: Vec<ToolResult>,        // payload_bytes / hash / status / event_source …
    pub file_edits: Vec<FileEdit>,            // structured_patch: Option<Value>
    pub markers: Vec<Marker>,                 // compaction, summary, system rows, lifecycle
    pub relationships: Vec<Relationship>,     // delegated | materialized_local | fork | resume | continuation
    pub requests: Vec<SessionRequest>,        // one per API request, usage normalized
    pub usage: Option<SessionUsageSummary>,   // whole-session rollup
    pub user_turns: Vec<SessionUserTurn>,     // human turns with per-block byte accounting
    pub coverage: Vec<EvidenceKind>,          // what the source's parser can produce
    pub loaded: Vec<EvidenceKind>,            // coverage ∩ the query's kinds, in coverage order
    pub include_text: bool,
    pub diagnostics: Vec<Diagnostic>,
}
```

`SessionQuery { include_text, kinds }`. `include_text: false` is burn's
hash-only / off content mode: every transcript string is `None`, byte lengths
(`text_bytes`, `payload_bytes`, `prompt_bytes`) and hashes stay, and none of
the text columns — event text, prompt bodies, marker text, the catalog's
`first_prompt` / `last_assistant_text` excerpts and its `title` — is moved out of SQLite at
all; `Prompt::prompt_hash` is then the ledger's stored hash (`None` only for a
row written without one). `kinds` skips the tables a consumer does not need:
`SessionEvent` loads messages, tool results, user turns, requests and the usage
summary together; `History` the prompts; the other kinds their own table. What
is read is `coverage ∩ kinds`, reported back as `loaded`, so a kind the source
cannot produce is never fetched and never listed. `CommitLink` is not carried
by `session()`.

#### Delegated children

A Claude subagent sidecar or a Codex child thread is kept out of the catalog —
it is part of its parent's work — but its evidence is stored under its own id,
and `session(&SessionRef::id(source, child_id), ..)` reads it like any
session: messages with `raw_usage()`, requests and the usage rollup, tool
calls and results, markers. Its `session` is `DiscoveryState::Delegated`,
described from the child's own rows — `cwd`, `git_branch`, `agent_version`,
`models`, the activity window and `project_key` its events recorded, and
`raw_path` the transcript its delegation edge names; `first_prompt`,
`last_assistant_text`, `title` and `source_stamp` are `None` and `locations` is empty,
because a child has no catalog row or presence of its own. Its
`relationships` carry the `RelationshipSide::Child` edge whose
`parent_session_id` is the session that spawned it — for a nested Claude
subagent, the subagent whose tool use started it — and the `Parent` edges of
anything it spawned in turn. An id no session delegated to, or one nothing is
stored under, is `None`, and a child is named by id, never by path.

Every child of a session, for a consumer accounting for its delegated spend:

```rust
let root = SessionIdentity::new("claude", session_id);
for child in store.delegated_descendants(&[root])? {
    let Some(source) = child.source() else { continue };
    let Some(evidence) = store.session(&SessionRef::id(source, &child.session_id), SessionQuery::default())? else {
        continue; // named by an edge, nothing stored under it
    };
    // evidence.messages[..].raw_usage(), evidence.requests, evidence.tool_calls …
}
```

Each read is one session's evidence, so a child's usage is never folded into
its parent's rollup and nothing is counted twice; `sessions()` and
`session_identities` with `exclude_delegated` still list only the root.

A `Block` carries `control: Option<ControlKind>`: why a block in the user role
is not a human prompt — a slash-command caveat, invocation or output, a task
notification, hook output, bash pass-through, a `<system-reminder>`, a Codex
context wrapper, a meta record, a bare resume marker. It is `None` on a genuine
prompt and on every model-output block, and the vocabulary is closed and
validated where evidence enters the store, so a stored spelling always parses.
`prompts` and `user_turns` already exclude control rows; `messages` reports
them classified rather than dropping them.

Every value type the facade returns — `SessionEvidence` and its parts,
`CatalogSession`, `SyncReport`, `HydrateReport`, `TickReport`, the option
structs, `SourceCapabilities`, `Error` — is `#[non_exhaustive]`, `Clone`,
`Serialize`, `Deserialize` and `PartialEq`, so a consumer can persist and
round-trip it. `CatalogIter` and `WatchHandle` are deliberately not value
types: one holds a read snapshot, the other a running thread, and neither is
cloned or serialized. JSON columns arrive
parsed (`ToolCall::args`, `FileEdit::structured_patch`, `Marker::payload`,
`Message::usage` as `NormalizedUsage`); the stored string is reachable through
`raw_args()`, `raw_structured_patch()`, `raw_payload()` and `raw_usage()`, and
is never a public field.

Two facts about identity a consumer must not paper over:

- A `Message` is one ledger `message_id`, which is the *record* identity.
  Claude writes one API response as several records with distinct `uuid`s
  sharing `provider_message_id` and `request_id`; those are several `Message`s
  and **one** entry in `requests`. Sum `requests`, not `messages`.
- `SourceCapabilities::message_ids` says whether a source's ids are the
  provider's (`Provider`: claude, opencode), synthesized from record position
  (`Synthesized`: codex, grok) or `Mixed` (cursor, muse, devin); `None` (the
  source records no messages) is reserved and no built-in source reports it.

### `changes_since`

The revision-stamped change feed: every row of `sessions`, `session_events`,
`tool_calls`, `file_edits`, `session_markers`, `session_relationships`,
`history`, `session_presences`, `session_commit_links`,
`session_observations` and `observation_evidence` carries a `revision` drawn
from the database-wide `observation_clock` and stamped by a trigger on every
insert and on every update that changes a column the row carries (below), so no
write site can forget one: an update that rewrites a row unchanged, or changes
only `raw_facts_version`, keeps its revision and the feed reports nothing for
it. A deleted row leaves a
tombstone at its own revision, which a later insert of the same key clears.
`changes_since(from, ChangeQuery)` drains
`Change { kind, source, source_name, session_id, record_key, key, revision, op, columns }`
in `(revision, kind, record_key)` order, bounded to the head at open, in
`batch`-sized indexed reads of at most `MAX_CHANGE_BATCH`; `op` is
`Upsert(Box<EvidenceRow>)` — the typed row, so no second read is needed, or
`EvidenceRow::Untyped` for a kind with none — or `Delete`. A re-seen key is a
replace, never a duplicate.

| `ChangeKind`          | Table                   | `key` after the kind                                                  | Typed row             |
| --------------------- | ----------------------- | --------------------------------------------------------------------- | --------------------- |
| `Session`             | `sessions`              | `source, session_id`                                                  | `ShallowSession`      |
| `SessionEvent`        | `session_events`        | `source, session_id, event_uid`                                       | `Box<SessionEvent>`   |
| `ToolCall`            | `tool_calls`            | `source, session_id, tool_use_id`                                     | `SessionToolCall`     |
| `FileEdit`            | `file_edits`            | `source, session_id, tool_use_id`                                     | `SessionFileEdit`     |
| `SessionMarker`       | `session_markers`       | `source, session_id, marker_uid`                                      | `SessionMarker`       |
| `Relationship`        | `session_relationships` | `source, parent_session_id, relationship_uid`                         | `SessionRelationship` |
| `History`             | `history`               | legacy: `source, timestamp_ms, prompt`; identified: `source, "event", session_id, event_uid` | `HistoryEntry`        |
| `Presence`            | `session_presences`     | `source, session_id, location`                                        | —                     |
| `CommitLink`          | `session_commit_links`  | `source, session_id, commit_sha, match_method`                        | —                     |
| `SourceObservation`   | `session_observations`  | `source, session_id, location, connector_id, connector_instance`      | —                     |
| `ObservationEvidence` | `observation_evidence`  | `source, session_id, location, connector_id, connector_instance, evidence_uid` | —            |

`columns` is the row as stored, on every upsert: a `StoredRow` of every column
but `revision` and `session_events.raw_facts_version` (the local parser
generation, which a generation bump rewrites on every row without changing any
evidence), in table order, each value as SQLite holds it — JSON text stays
text, integers stay integers, NULL stays `null` — read from the live table, so
a column a migration adds is carried without a code change. It serializes as a
JSON object in column order. `key` is the record's identity: the kind's wire
name, then the stored values of the table's uniqueness columns, identical on an
upsert and on the delete that retracts it — `["history", "claude",
1756634400000, "ship the feed"]`. `record_key` is
the part of `key` inside a session: the one identity column's text, or a JSON
array of several (`[1756634400000,"ship the feed"]` for a prompt).
`session_id` is the parent session for a relationship. Native prompt keys
include their source, session and `event_uid`, so their tombstones retain the
session and a session move produces a delete for the old identity plus an
upsert for the new one. Legacy anonymous prompts use timestamp/text identity:
their tombstones carry no session, and gaining a session is only an upsert. `source` is `None` for a source
this build does not know — a row written by a newer release — and
`source_name` is the stored name either way, so such a row is carried rather
than failing the drain. The feed applies no consent or exclusion rule: an
embedder that uploads applies its own selection.

`ChangeQuery::session(source, session_id)` restricts a drain to one session:
exactly the changes whose `source_name` and `session_id` are those, with the
same rows, keys, revisions and tombstones the unfiltered drain reports for it,
bounded to the head at open. `source` is the stored name, so a source this
build does not know works. It covers every kind that stores a session,
and relationships under their parent. Native prompt deletions and moves out
of that session appear in its drain. Anonymous prompts without a session and
legacy prompt tombstones are absent because those tombstones carry no session.
A session drain is a one-shot read,
such as the backfill of a session an embedder has just started following. It
cannot name a consumer, and it has nothing to commit; either is
`Error::InvalidArgument`, as is an empty source or session id. Keep the named
cursor for the whole feed and drain an added session from `Watermark::START`.
Each page reads through the table's session index, never the revision index,
and sorts only that session's rows:

```text
SEARCH session_events USING INDEX idx_session_events_source_page (source=? AND session_id=?)
USE TEMP B-TREE FOR ORDER BY
```

Each page seeks the session again, so a long session drains fastest with a
large `batch`.

`from` is `Watermark::START` to replay everything, an explicit watermark to
resume from one a consumer stored itself, or `Watermark::CONSUMER` with
`ChangeQuery::consumer` to resume from a named cursor kept in `consumer_cursors`
inside the store. The cursor moves only on `Changes::commit()` and only
forward, so a drain that fails mid-page re-reads rather than skips, and a stale
commit cannot rewind it. A named cursor is bound to the kind set it was first
committed for: draining or committing it under another filter is
`Error::ConsumerKindsMismatch`. A `Watermark` carries the `epoch` of the
database that issued it; one from another database, or one past the head, is
`Error::WatermarkAheadOfStore` — the store was reset or replaced, and the only
recovery is a resync from `Watermark::START`, which names no store. An exported
column-name or declared-type change restamps only rows of the affected kind
above the old head, preserving the epoch and named cursors; an appended column
restamps only the rows holding a value in it; a row holding NULL there keeps
its revision and, re-read, carries the column as `null`, so a consumer reads a
column a row was delivered without as NULL. A newly fed kind is
backfilled above the old head and records its fingerprint without replay; a named
cursor past the head names no revision of this store, so that resync's commit
replaces it. Retiring a fed kind rotates the epoch because no live table
remains whose rows can be restamped to communicate the removal: a drain over
every current kind (`kinds: None` or all of them listed), which may hold the
retired kind's rows, resyncs, while a drain that leaves out a current kind
keeps resuming from a watermark issued before the retirement, and named
cursors not bound to every kind or to the retired one keep their positions. A
consumer that listed the retired kind itself drops its rows on its own. Nothing is
renumbered. `resumes_from(watermark, &query)` says which applies before a
drain.
`head_revision()` reports
the head on its own, and `SyncReport::head_revision` reports it after a sweep.
A read-only handle drains the feed but cannot commit a cursor, and a commit
writes only into the database the drain read: one whose path now holds another
database is `Error::WatermarkAheadOfStore`.

### `forget_evidence` and `compact`

`forget_evidence(scope, ForgetOptions { lock_timeout_ms, stop,
include_unrecoverable })` drops the evidence of the sessions `scope` names and
keeps their catalog rows. It is an eviction, not a deletion: by default it
touches only sessions whose evidence a local `hydrate` can read back.

```rust
use ai_hist::{CompactOptions, ForgetOptions, ForgetScope};

// Keep evidence for the selected sessions only.
let report = store.forget_evidence(ForgetScope::AllExcept(selected), ForgetOptions::default())?;
if report.sessions > 0 {
    store.compact(CompactOptions::default())?;
}
```

- `ForgetScope::Sessions(refs)` forgets those sessions and the catalog-less
  delegated descendants reached from them without passing through a
  catalogued session (Claude subagents, Codex child threads): those have no
  catalog row to be named by and are re-read through the hydration of the
  session that delegated to them. A catalogued child is a session of its own,
  forgotten only when named; its own catalog-less descendants go with it.
  `ForgetScope::AllExcept(refs)` forgets every session holding evidence except
  those and all their delegated descendants, including evidence whose session
  has no catalog row. References are by id; `SessionRef::Path` is
  `Error::InvalidArgument`.
- Which sessions come back is decided by the snapshot `hydrate` itself takes,
  not by a separate heuristic. A catalogued session is forgotten only when
  hydration would accept it (its transcript is there, an OpenCode or Devin
  store still holds it and does not hide it, its layout is the configured
  one, its source has a local parser), none of its evidence came from a
  connector other than the builtin local one (remote sync, plugin intake),
  and every transcript a sweep indexed under its id is one hydration reads (a
  Claude conversation forked into branch files keeps its id in each; a sweep
  indexes all of them, hydration only the catalogued one). The Grok Bot app
  keeps only a bounded tail of each transcript, so a Grok Bot session is
  forgotten only while that tail still holds every entry stored for it, checked
  when the call starts and again just before the session is deleted. The app
  takes no lock of this store, so the second check narrows the time in which it
  can drop an entry unseen but cannot close it. The tail keeps moving
  afterwards: an entry the app drops before the bot is next
  captured is lost, so hydrate a Grok Bot session soon after forgetting it if
  its history matters. A catalog-less
  child is forgotten only when one catalogued ancestor that passes the same
  test -- its nearest, through any catalog-less intermediaries -- reads every
  transcript its relationships name for it, the child's own, not an
  intermediary's. Everything else is
  **unrecoverable**: left exactly as it was, never treated as a kept parent,
  and counted in `ForgetReport::skipped_unrecoverable` when it holds evidence.
  `include_unrecoverable: true` forgets it anyway: its catalog row stays and a
  later `sync` can capture what its source still has, but entries hydration
  cannot read back may be lost.
- Removed: `session_events` and their full-text rows, `tool_calls`,
  `file_edits`, `session_markers`, `observation_evidence`, both hydration
  checkpoint tables, the transcript cursors of the session's transcript, its
  sidecar directory and its child transcripts, and the Grok turn census.
  `session_relationships.child_has_events` drops to 0 for a forgotten child.
  Every surviving catalogued ancestor whose hydration re-reads a forgotten
  child, through any catalog-less intermediaries, loses its hydration
  checkpoints, gets new observation revisions and is marked `shallow` too,
  so its next hydration re-reads the child. Kept: the catalog (`sessions`, `session_presences`,
  `session_observations`, set to `discovery_state = 'shallow'`),
  relationships, continuity and identity evidence, tags, session tags, commit
  links, and the provider-wide logs (`history`, `grok_unified_usage`), which a
  session's hydration does not re-read.
- A forgotten session's catalog row stays listed by `sessions()`, now as
  `Shallow`, and `session()` returns it with no evidence; a catalog-less child
  had no catalog row and gains none. `hydrate()` reports `Hydrated` and
  restores the session; its catalog-less children come back only with
  `HydrateOptions::include_related` on (the default). An embedder that
  hydrates with `include_related: false` restores a forgotten family by
  hydrating each `Shallow` parent once with `include_related: true`.
- The change feed carries no tombstones for removed records: a durable
  receiver keeps what it was sent, and a later hydration reports the same
  keys as upserts. What it does report is each row this writes and changes:
  the `sessions`, `session_presences` and `session_observations` rows of a
  forgotten session or kept parent that were not already `shallow`, and a
  forgotten child's `session_relationships` row when its `child_has_events`
  was 1. A catalog-less child has no catalog row, so a child already at
  `child_has_events = 0` changes nothing the feed reports.
- It holds the `SyncRunLock` for the run (waiting up to `lock_timeout_ms`, then
  `Error::SyncLocked`) and commits in batches of about 4,000 rows or 200 ms,
  never splitting a session, so a hydration or discovery running beside it
  waits for one batch. A hydration that commits after a session's batch
  restores that session, as any hydration would. `stop` cancels between
  batches; committed batches stay forgotten, and the next call works out the
  remaining sessions again.
- A later `sync` or `watch` captures every session again, forgotten ones
  included: forgetting suits an embedder that discovers the catalog and
  hydrates only the sessions it keeps.
- `ForgetReport` counts the sessions and rows removed and the sessions
  skipped, and reports `reclaimable_bytes` (the freelist) and `db_bytes`. A
  session named explicitly is skipped by the same rule, so when
  `skipped_unrecoverable` is not zero, tell the person, for example: "2
  sessions were kept because their local evidence cannot be fully restored.
  Forget them with `include_unrecoverable` to remove that local evidence;
  entries their source no longer has may be lost."

Freed pages stay in the file for later writes to reuse, and the full-text
index keeps its delete markers until its segments merge. `compact(CompactOptions
{ lock_timeout_ms })` returns both to the volume: it merges the full-text
indexes, rewrites the file with `VACUUM` and truncates the WAL. It deletes
nothing and migrates nothing: the space check is the first thing it does
after taking the lock, so a refusal comes before any write. It holds the
`SyncRunLock` for the rewrite, so a `sync` in that time
returns `Error::SyncLocked` once its own `lock_timeout_ms` runs out and a
`watch` tick reports `contended` and retries; `hydrate` and `discover` wait in
SQLite's busy handler. Run it when a pause in writes is acceptable. It needs
about twice the live data plus 512 MiB free on the database's volume, and
returns `Error::InsufficientSpace` before writing anything when that is not
there.

### `Source::capabilities()`

Static, per source: `evidence_kinds` (the parser's ceiling — a kind absent here
is one the source never reports; a kind present with no rows means the session
has none), `relationships` (`RelationshipCapabilities`: `always` / `sometimes`
/ `never` stable child identity and which delegation facts are recorded),
`usage_accounting` (`per-request`, `per-message`, `cumulative-delta`,
`context-proxy`, or `None`), `message_ids`, `hydrates_by_path`, and
`watch_roots(&roots)` — every path the watcher covers for that source under a
`ProviderRoots`, as `Vec<WatchedPath { path, scope }>` from the same builder
`watch` registers with: the transcript tree, and for Claude and Codex the flat
`history.jsonl` prompt log as a `File` scope (register its parent, filter to
the one name — never watch the parent as a tree). `WatchedPath::admits(name)`
is the filter the watcher applies to an entry directly inside the directory it
registers: the file's own name for `File`; for a `Directory`, OpenCode's SQLite
stores and their sidecars in its database directory and every entry of any
other; everything for `Tree`. An event naming a `Directory` path itself always
counts. An embedder running its own watcher filters with it instead of
restating the rules. The filter is serialized with the path as `entries`, and
a payload without it does not deserialize.

## Errors

One `#[non_exhaustive] enum Error`. `Error::code()` is the stable
`SCREAMING_SNAKE_CASE` code, identical to the TypeScript SDK's native error
codes where both sides have the failure; `Display` renders `CODE: message`.

| Variant                    | Code                         | When                                                                   |
| -------------------------- | ---------------------------- | ---------------------------------------------------------------------- |
| `DatabaseOpen`             | `DATABASE_OPEN_FAILED`       | cannot open, create or migrate                                         |
| `StaleSchema`              | `DATABASE_STALE_SCHEMA`      | read-only open of a database older than the shape this version reads   |
| `InvalidArgument`          | `INVALID_ARGUMENT`           | a caller value was rejected before anything was read                   |
| `UnsupportedOperation`     | `UNSUPPORTED_OPERATION`      | `discover` / `sync` / `hydrate` / `watch` / `forget_evidence` / `compact` on a read-only handle |
| `SessionNotFound`          | `SESSION_NOT_FOUND`          | `hydrate` of a session the catalog does not hold                       |
| `SessionSourceUnavailable` | `SESSION_SOURCE_UNAVAILABLE` | catalogued, but the provider source is gone                            |
| `SourceMismatch`           | `SESSION_SOURCE_MISMATCH`    | the provider data and the claimed session disagree                     |
| `HydrationUnsupported`     | `HYDRATION_UNSUPPORTED`      | no full-evidence path for the source, or `Path` on a hookless source   |
| `HydrationFailed`          | `HYDRATION_FAILED`           | hydration failed with no narrower code                                 |
| `ConnectorNotConfigured`   | `CONNECTOR_NOT_CONFIGURED`   | remote scope with no connector                                         |
| `AuthenticationExpired`    | `AUTHENTICATION_EXPIRED`     | a remote connector's credentials lapsed                                |
| `EvidencePartial`          | `EVIDENCE_PARTIAL`           | a connector returned less than it declared                             |
| `ConnectorFailure`         | `CONNECTOR_FAILURE`          | a remote connector failed outright                                     |
| `Query`                    | `QUERY_FAILED`               | a read failed inside SQLite                                            |
| `Discovery`                | `DISCOVERY_FAILED`           | shallow discovery failed during a sweep                                |
| `SyncFailed`               | `SYNC_FAILED`                | a sweep failed with no narrower code                                   |
| `SyncLocked`               | `SYNC_LOCKED`                | another process holds the `SyncRunLock` past the caller's timeout      |
| `WatermarkAheadOfStore`    | `WATERMARK_AHEAD_OF_STORE`   | a `changes_since` watermark this store did not issue (epoch or revision) |
| `ConsumerKindsMismatch`    | `CONSUMER_KINDS_MISMATCH`    | a named cursor was drained under a different kind set than it holds     |
| `InsufficientSpace`        | `INSUFFICIENT_SPACE`         | `compact` refused: the volume cannot hold the rewrite, or its free space is unknown |
| `Cancelled`                | `CANCELLED`                  | the caller's `StopToken` stopped `discover`, `sync`, `hydrate` or `forget_evidence` |

The four Node-only classes (`UNSUPPORTED_PLATFORM`, `NATIVE_PACKAGE_MISSING`,
`NATIVE_LOAD_FAILED`, `NATIVE_CONTRACT_MISMATCH`) have no Rust counterpart.

## The evidence model

`SessionEvidence` above is the shape of a whole session; this section is one
per struct whose fields are worth spelling out. Field lists are the published
ones; `#[non_exhaustive]` structs can gain fields in a minor release, so
destructure them by name, never positionally.

### `SessionUserTurn` and `SessionUserTurnBlock`

`SessionEvidence::user_turns`: one human-side message and the ordered blocks it
carried. Control rows are not turns — a Codex context wrapper, a task
notification or a split `<system-reminder>` is classified (`Block::control`)
and left out here.

| Field | Meaning |
| --- | --- |
| `id` | Row id of the turn's first event |
| `source`, `session_id` | Which session |
| `message_id` | Provider message id the blocks share, when there is one |
| `preceding_message_id`, `following_message_id` | The nearest *named* message on either side. `None` only when the session recorded no named message on that side; an unnamed event is passed over rather than nulling the field |
| `ts_ms` | Unix milliseconds |
| `blocks` | `SessionUserTurnBlock`s in transcript order |

A block is `kind` (`text` or `tool_result`), `tool_use_id` (the call it answers;
`None` on text and on a result whose provider recorded no id), `byte_len` (the
provider's raw payload bytes when the parser measured them, else the UTF-8
length of the stored text) and `is_error` (`Some(1)` known failed, `Some(0)`
known succeeded, `None` not said). There is deliberately no `approx_tokens`: a
bytes-per-token heuristic served next to measured values reads as a measurement.
Bring a tokenizer and apply it to `byte_len`.

### `Marker`

`SessionEvidence::markers`: a provider record the normalized event model cannot
carry, kept rather than dropped — compaction and summary boundaries, provider
`system` rows, non-text content blocks (`image`, `document`,
`redacted_thinking`, thinking signatures), tool-replacement metadata, Codex
lifecycle events, Codex `turn_context` settings and `token_count` usage
snapshots, and the folded slash-command triad.

| Field | Meaning |
| --- | --- |
| `id`, `marker_uid` | Row id and the stable per-session marker identity |
| `ts_ms` | `Option` — some markers are undated |
| `message_id`, `parent_id`, `turn_id` | Where in the conversation it sits, as far as the provider said |
| `kind` | The parser's classified vocabulary — `compaction_boundary`, `system`, `synthetic_turn`, `encrypted_reasoning`, `usage_snapshot`, `turn_context`, `slash_command`, `unknown`, … — stable per source once written |
| `subkind` | The provider-native type, verbatim — so a record no classifier knows still lands with its real name |
| `text` | The provider's own readable text, when it wrote one. `None` under `include_text: false` |
| `payload` | `Option<serde_json::Value>`: a bounded projection, parsed — strings cut at 128 characters, containers at 32 entries, recursively; numbers are never altered. Where this parser classifies the record it keeps an allowlist of fields; where the payload is the provider's own document (Codex `turn_context`, Grok `signals`, a compaction checkpoint) the document is bounded whole. Never the bytes of an image. `raw_payload()` is the stored string. `None` for a `usage_snapshot` |
| `usage_snapshot` | `Option<Box<UsageSnapshot>>`: a Codex `usage_snapshot`'s `info` object, bounded the same way, typed — `total_token_usage` / `last_token_usage` as `TokenUsage` (each counter the value as written, so `u64` above `i64::MAX` and a malformed fractional or negative counter are exact; `None` absent, `Some(Null)` written as `null`; other keys in `other`), `model_context_window`, and every other key in `other`. Nothing is parsed into a `Value` to read it, and `UsageSnapshot::to_value()` is the object as written. Stored in `payload_json` positionally (`[total, last, window, other]`, see the crate's `usage_snapshot` module). `None` for the `info: null` snapshot and for every other kind |

A Codex `turn_context` marker is stored only where the configuration changes:
Codex restates its whole configuration on every turn, and a record that repeats
the previous one apart from the fields naming its turn stores nothing. **The
configuration of a turn is the latest `turn_context` marker at or before that
turn's start in rollout order** — the marker carrying the turn's `turn_id` when
there is one, else the latest earlier one. Rollout order is the record's line:
every Codex `marker_uid` and `event_uid` is `<line>:<suffix>`, `<line>` the
record's zero-based line in the rollout. `markers` is read in timestamp order,
which agrees with it whenever the rollout's timestamps do.

Every stored marker is the record whole. Its `turn_id` is the turn it took
effect at. `root_turn_id` — the turn of the root thread that the delegated
thread is working for — is left out of the comparison when the turn's own
`task_started` wrote the same value, and that `task_started` marker carries it
as `payload.root_turn_id`; older Codex writes it on `turn_context` alone, and
there it is compared like any other field. Every other field — `model`,
`effort`, `cwd`, `current_date`, the approval and sandbox policy — is the
configuration of each turn up to the next marker.

A session's first `turn_context` is always stored. In a fork, the parent history
the child replays is one `fork_replay_boundary` marker and writes no
`turn_context` markers under the child; the comparison starts at the child's
first own `turn_context`, which is always stored, so a child's own markers
configure every child turn.

```rust
// turn id -> the turn_context payload it ran under, in rollout order.
let line = |uid: &str| uid.split_once(':').and_then(|(n, _)| n.parse::<u64>().ok());
let mut markers: Vec<&Marker> = evidence.markers.iter().collect();
markers.sort_by_key(|m| line(&m.marker_uid));
let mut current: Option<&serde_json::Value> = None;
let mut configs: HashMap<&str, Option<&serde_json::Value>> = HashMap::new();
for marker in markers {
    if marker.kind == "turn_context" {
        current = marker.payload.as_ref();
    }
    let Some(turn) = marker.turn_id.as_deref() else { continue };
    if marker.kind == "turn_context" {
        configs.insert(turn, current);
    } else {
        configs.entry(turn).or_insert(current);
    }
}
```

A compaction marker is where a session's token baseline resets. Cost attribution
across one without it is wrong, which is why the table exists. A slash command's
caveat, invocation and output records are folded into one `slash_command` marker
whose payload carries `command_name`, `command_message`, `command_args`,
`command_mode`, `origin_kind`, the three rows' event uids and `stdout_bytes` —
the whole of what an activity classifier reads, with no raw JSON.

### `SessionRequest`

`SessionEvidence::requests`: one model request, as grouped by the facade from
the provider's several rows.

| Field | Meaning |
| --- | --- |
| `id`, `request_key`, `request_key_source` | The group's row id, its grouping key, and where the key came from — `RequestKeySource::RequestId` (Claude's `requestId`), `ProviderMessageId` (Claude's `message.id`, no request id), `RequestSpan` (Codex: the rows between two cumulative `token_count` snapshots, which is one API call, not one turn; takes precedence over output-item `provider_message_id` values), `RecordId` (the stored message id, a *record* identity that may be finer than a request). `is_request_identity()` says whether the key is a real upstream identity or a fallback |
| `message_ids` | Every message id folded into this request |
| `model`, `provider` | As the harness recorded them; `None` when it did not |
| `first_ts_ms`, `last_ts_ms` | Span of the request's rows |
| `usage` | `Option<NormalizedUsage>` — `None` when the request's usage could not be established |
| `usage_error` | The stable normalization error code when it could not |
| `tool_use_ids`, `has_thinking`, `event_count` | What the request contained |
| `diagnostics` | `UsageDiagnostic`s explaining any gap |

### `SessionUsageSummary`

`SessionEvidence::usage`: the whole-session rollup. It is `None` when the
session has **no requests at all**; a session whose requests exist but whose
usage could not be established is `Some` with `usage: None` and diagnostics.
The two are different answers and are kept apart.

| Field | Meaning |
| --- | --- |
| `usage` | `Option<NormalizedUsage>`: the checked sum over measured requests |
| `request_count`, `total_request_count` | Measured requests, and all requests recorded |
| `accounting` | Every `UsageAccounting` mode present. More than one means the totals mix units — read them per mode |
| `models` | Distinct models seen |
| `first_ts_ms`, `last_ts_ms` | Session span |
| `diagnostics` | Per-session `UsageDiagnostic`s |
| `overflowed` | The sum exceeded `u64` and was refused rather than clamped |

### `NormalizedUsage`

The one shape every provider's token payload is normalized into, and the
contract [`docs/usage-accounting.md`](usage-accounting.md) spells out: `input_tokens`
(always excluding cache reads), `output_tokens`, `reasoning_tokens: Option`,
`cache_read_tokens`, `cache_write_tokens` and the Anthropic `5m`/`1h` split as
`Option`s, `provider_total_tokens` (as reported, never recomputed),
`reported_cost_usd` (only when the source carried one), `accounting` and a
`coverage` block saying which counters the provider actually wrote.
`checked_add` sums two records and returns `None` on overflow; the example uses
it to fold requests by model.

### Row shapes exported beside the facade

`HistoryEntry`, `SessionEvent`, `SessionToolCall`, `SessionFileEdit`,
`ShallowSession`, `SessionRelationship`, `SessionLocation` and `SessionScope`
are re-exported on the default features because the change feed's
`EvidenceRow` carries them: a `Change` hands back the typed row it is about,
so a consumer needs no second read. `StoredRow` carries every kind's row as
stored. `session()` returns the facade's own
structs (`Prompt`, `Message` and its `Block`s, `ToolCall`, `ToolResult`,
`FileEdit`, `Marker`, `Relationship`) — those are the read-side shapes, with
JSON columns parsed. `CommitLink` is carried by neither.

### What each source populates

Generated over `Source::ALL` from what each provider adapter declares
(`ai_hist::declared_evidence_kinds`) and the crate's accounting table
(`ai_hist::source_accounting`); `crates/ai-hist/tests/sourcing_sdk_doc.rs`
fails when this table and the code disagree, and `ALL` is checked
exhaustively against the enum and the ledger's source registry inside the
crate, so a new source cannot be added without this table gaining a row. A `—` means the source *cannot*
report that kind — different from a session that happens to have none. Markers
are parser-derived and are written for every source the crate's own parsers
handle.

<!-- sourcing-sdk-population-table:start -->
| Source | history | session_event | tool_call | file_edit | relationship | usage accounting |
| --- | --- | --- | --- | --- | --- | --- |
| antigravity | ✓ | ✓ | — | — | ✓ | none |
| aside | ✓ | ✓ | ✓ | — | — | per-message |
| capy | — | — | — | — | — | none |
| claude | ✓ | ✓ | ✓ | ✓ | ✓ | per-message |
| claude-cowork | ✓ | ✓ | ✓ | — | — | none |
| cline | ✓ | ✓ | ✓ | — | — | none |
| codebuddy | ✓ | ✓ | ✓ | — | — | per-message |
| codex | ✓ | ✓ | ✓ | ✓ | ✓ | cumulative-delta |
| copilot | ✓ | ✓ | ✓ | — | — | per-message |
| cortex | ✓ | ✓ | ✓ | — | — | none |
| cursor | ✓ | ✓ | ✓ | ✓ | ✓ | none |
| deepagents | ✓ | ✓ | ✓ | — | — | none |
| devin | ✓ | ✓ | ✓ | ✓ | — | none |
| droid | ✓ | ✓ | ✓ | — | — | none |
| goose | ✓ | ✓ | ✓ | — | — | none |
| grok | ✓ | ✓ | ✓ | ✓ | ✓ | per-request |
| grok-bot | ✓ | ✓ | — | — | ✓ | none |
| hermes | ✓ | ✓ | ✓ | — | — | none |
| junie | ✓ | ✓ | ✓ | — | — | none |
| kilo | ✓ | ✓ | ✓ | — | — | none |
| kimi | ✓ | ✓ | ✓ | — | — | none |
| mistral-vibe | ✓ | ✓ | ✓ | — | — | none |
| muse | ✓ | ✓ | ✓ | ✓ | ✓ | per-request |
| omp | ✓ | ✓ | ✓ | — | — | per-message |
| openclaw | ✓ | ✓ | ✓ | — | — | per-message |
| opencode | ✓ | ✓ | ✓ | ✓ | ✓ | per-message |
| pi | ✓ | ✓ | ✓ | — | — | per-message |
| qoder | ✓ | ✓ | ✓ | — | — | none |
| qwen-code | ✓ | ✓ | ✓ | — | — | per-message |
| vtcode | ✓ | ✓ | ✓ | — | — | per-request |
<!-- sourcing-sdk-population-table:end -->

The ADR's [capture matrix](decisions/2026-09-19-relayhistory-owns-session-sourcing.md#capture-matrix)
is the finer-grained, per-column view of the same question, and the place a
parser change has to move its cell.

## Accounting semantics

Read [`docs/usage-accounting.md`](usage-accounting.md) before summing anything.
The short version: `accounting` on a record says what one record *is*, which is
what decides whether adding records together is meaningful.

| Mode | Sources | Sum it? |
| --- | --- | --- |
| `per-request` | none yet | Yes, exactly |
| `per-message` | claude | Yes — the facade has already deduplicated the copies Claude writes onto every block |
| `cumulative-delta` | codex | Yes — deltas sum back to the provider's final cumulative total |
| `context-proxy` | none yet | **Never**; it is occupancy, not spend |

Cost is never estimated. `reported_cost_usd` is populated only when the source
data carried a cost. A counter that is negative, fractional or too large is a
diagnostic with a stable code, not a zero.

## Versioning: Cargo semver is the contract

There is no Rust contract-version constant. The crate's version on crates.io is
the contract, and it shares the npm version line (`sdk-ts-v0.24.0` is
`ai-hist@0.24.0`); see [`docs/releasing.md`](releasing.md).

**Pre-1.0**, a minor bump (`0.24 → 0.25`) may: add a field to a
`#[non_exhaustive]` struct or a variant to a `#[non_exhaustive]` enum, add a
method, change the semantics of a field a consumer observes, or remove an item.
A patch bump (`0.24.0 → 0.24.1`) changes no public item and no observable
behaviour of one. In Cargo's semver, `0.24.x` requirements never resolve to
`0.25.0`, so a consumer opts into every minor by bumping.

**The snapshot.** `crates/ai-hist/public-api.txt` is the crate's default-feature
public API as `cargo public-api` lists it (blanket, auto-trait and derived impls
omitted). CI regenerates it and fails on any difference, and fails separately if
any line names a `rusqlite` type. A pull request that changes the surface:

1. runs `node scripts/check-public-api.mjs --update` (needs
   `cargo install cargo-public-api --locked` and a nightly toolchain, which
   rustdoc's JSON output requires) and commits the snapshot;
2. adds a `### Rust API` entry to `CHANGELOG.md` under the unreleased section;
3. expects a minor bump at the next release.

The diff in review is the API change; the changelog entry is the sentence an
embedder reads before bumping.

## Feature flags

| Feature | Default | What it adds | For |
| --- | --- | --- | --- |
| *(none)* | ✓ | `SessionStore` and its nineteen operations, the change feed (`Change`, `ChangeQuery`, `Watermark`, `EvidenceRow`, `StoredRow`), `SessionIdentity` and `IdentityQuery`, `Source` and `SourceCapabilities`, `Error`, the evidence structs above, `NormalizedUsage` and the usage normalizers, `project_identity`, `declared_evidence_kinds` | Embedders |
| `fs-events` | — | The `notify` backend behind `watch`; without it `watch` polls at `poll_interval_ms`. `WatchOptions::use_fs_events` selects it when it is compiled in | The CLI, and an embedder that wants event-driven ticks |
| `export` | — | `ai_hist::export`: bounded, resumable NDJSON snapshots of the store's evidence, keyed like the change feed | napi (the SDK's `exportHistory`) |
| `opencode-backup` | — | Snapshot a live OpenCode SQLite store through `rusqlite`'s backup API before reading it | The CLI, napi |
| `git-hooks` | — | Git helpers and hook installation (`url`) | The CLI, napi |
| `unstable-internal` | — | Every workspace module, public: raw-connection APIs, the parsers, discovery, search, statistics, remote connectors, the connection-level sync and watch entry points. **Not covered by semver.** | This workspace and its plugins only |

An embedder enables nothing. If a feature other than the default is needed for
something a consumer legitimately does, that is a facade gap — file it.

## What relayhistory will never do

- **No cost and no pricing.** No price table, no model lookup, no per-token
  arithmetic; `reported_cost_usd` is only ever copied from the source.
- **No token estimation.** No `approx_tokens`, no bytes-per-token heuristic. A
  counter the provider did not write is `None`.
- **No activity classification.** What a turn *was* (coding, review, retry) is
  the consumer's.
- **No similarity-based session linking.** Relationships come from explicit
  provider fields, resume markers, parent-record chains and shared provider ids;
  never from content similarity.
- **No inference grouping, span trees or analytics.** The facade groups rows
  into requests because the provider's row shape demands it; everything above
  that is burn's.

These are ownership decisions, not roadmap gaps; a pull request adding one is
declined.

## Tests that hold this surface

- `crates/ai-hist/tests/sourcing_api.rs` builds on the crate's **default**
  features — no `unstable-internal`, no raw connection — and takes a corpus of
  fixtures through `open` → `sync` → `sessions` → `session`, comparing the
  `SessionEvidence` field for field with the parser characterization snapshot
  `tests/fixture_corpus.rs` commits for the same fixture, then round-trips it
  through `serde_json`. It also holds the lock (`SyncLocked` within the
  documented wait), the watch loop (startup tick, a session appearing between
  polls), hydration by id and by path, and the hash-only read.
- `crates/ai-hist/tests/public_marker_reads.rs`, likewise on default features.
- `crates/ai-hist/tests/sourcing_sdk_doc.rs` regenerates the population table
  above from `declared_evidence_kinds` and `source_accounting` and fails when
  this document and the crate disagree.
- `crates/ai-hist/public-api.txt` and `scripts/check-public-api.mjs` (the
  `public-api` CI job) hold the whole default-feature listing; see
  [Versioning](#versioning-cargo-semver-is-the-contract).
- `examples/rust-consumer` is the same surface exercised from outside the
  workspace, against the published crate nightly.

## Prompt history identity

`HistoryEntry::event_uid` and `SessionEvidence::prompts[].event_uid` carry an
optional stable session-event reference. An identified prompt is keyed by
`(source, session_id, event_uid)`; edits to its text/time update that row.
The change-feed/export key is `["history", source, "event", session_id,
event_uid]`. Anonymous rows retain the exact legacy key `["history", source,
timestamp_ms, prompt]`, including existing exported record IDs, ownership
snapshots and tombstones. Identity is never inferred from equal text/time.

Export schema version 3 advertises native history identity and source-order
evidence. New intake accepts old snapshots with absent identity fields; older
intake rejects unsupported new columns explicitly.

The schema upgrade preserves row IDs, revisions and the autoincrement sequence.
It does not assign event IDs retrospectively. DeepAgents' next authoritative
local read replaces its unowned anonymous projection with identified prompts;
a retained remote-owned anonymous prompt remains independent evidence. Old
snapshots lacking `event_uid` continue to use the legacy identity. Other
adapters remain anonymous until they supply a source-observed event reference.

## Appendix: who still needs `unstable-internal`, and why

The facade is the whole default surface. The workspace's own binaries and the
plugin crates enable `unstable-internal`, which re-exports the
connection-level modules, for the reasons below. Nothing outside this
repository should — each entry is a facade gap or a deliberate non-goal.

| Consumer | What it reaches for | Why the default surface does not cover it |
| --- | --- | --- |
| `crates/ai-hist-cli` | `open_db`, `open_db_readonly`, `init_db` | Every subcommand holds a raw connection; the CLI predates the facade |
| | `search`, `search_all`, `history_search::*`, `recent`, `sessions`, `session`, `session_events`, `session_tool_calls`, `session_file_edits`, `QueryFilter`, `ProjectGrouping`, statistics | Search, catalog grouping and statistics are product surface, not sourcing surface; unbounded reads are not offered to embedders |
| | `insert_history`, `prompt_hash`, `HistoryEntry`, `import_json` | The hook fast path and `ai-hist import` *write* prompt rows; the facade is read-side plus `sync`/`hydrate` |
| | `sync_scoped_at_with_output`, `watch::WatchLoop`, `watch::TickFn` | CLI sync dispatch and watch scheduling with cancellation/progress around the shared capture engine |
| | `discover`, `diagnostics::doctor_report`, `paths::*`, `git_helpers::*`, tags, `resume_command` | Operator tooling: doctor, discovery diagnostics, resume commands, tagging |
| `crates/ai-hist-napi` | `open_db*`, `schema_is_*_read_current`, `default_db_path` | Native reads open connections as needed and answer a stale schema by reopening writable |
| | connection-taking `session_*_page`, `session_relationships`, `session_tree`, `session_children_page`, `stats_scoped_by`, `search`, `recent`, `session_locations` | The TypeScript SDK exposes relationships, trees, statistics and search the Rust facade does not; moving these reads onto `SessionStore` facade methods (markers, requests, usage, user turns and the full `SessionEvidence` op), and then dropping `rusqlite` from `ai-hist-napi`, is a follow-up to [#181](https://github.com/AgentWorkforce/relayhistory/issues/181) |
| | `SESSION_*_CONTRACT_VERSION` constants, `export` | The native contract is versioned separately from Cargo semver; `export` backs the SDK's local `exportHistory` |
| `plugins/provider-sources/rust` | `discover::DiscoveryEnv`, `ShallowSessionProvider`, `sources::normalize_source_evidence`, `EvidenceKind`, `SOURCE_CHOICES` | Provider adapters enumerate and acquire through engine types (`DiscoveryEnv` borrows a connection); hosts land the results through the facade's `source_observation` / `apply_source_observations` / `apply_source_evidence` |

The rule that follows: a new in-tree call site that reaches past the facade
must be able to say which row of this table it belongs to, or it is a facade
gap and the facade grows instead. A consumer outside this repository that
finds itself reaching for `unstable-internal` has found a gap in this
document; open an issue against the facade rather than depending on the
feature.

## Local retention maintenance

The `retention` module provides a persisted 30-day policy, explicit batched
`SessionStore::prune_expired` maintenance and upload-consumer acknowledgements.
The host schedules maintenance off the session read/write path; nothing runs
implicitly on policy writes. See [retention](retention.md) for the desktop
adapter, acknowledgement contract, safety tradeoff and batch reports.

## Incremental embedder scheduling

An embedder with its own filesystem watcher should retain exact event paths in
`SyncOptions::paths` together with their owning `sources`, rather than turn a
single append into provider-wide sync. Without explicit source hints, known
paths select their owning providers; an unrecognized legacy/deleted-profile path
retains the prior unrestricted-source fallback because current watch roots are
not an exhaustive ownership catalog. `None` keeps the legacy whole-source behavior; `Some(vec![])` does no
provider I/O. The SDK applies the same provider-owned locator rules as its watcher,
continues from durable transcript byte cursors, and never publishes a full-source
fingerprint for a partial pass. Exact primary Claude/Codex transcripts use shallow
discovery and targeted acquisition without loading or saving the global
`.sync-state.json` archive map. Dirty event passes should set `force(true)` so
same-stat writes reach content validation; cold reconciliation retains current
parser/ctime proofs and reads no body bytes for settled unchanged files on trusted
filesystems. Unknown filesystems retain bounded digest validation. Replaced
identities trigger one fresh shallow read of the admitted paths instead of
retrying a cached identity forever. Keep the `SessionStore` handle: successive syncs
update an exclusive catalog baseline from the database change feed, without
copying or walking unrelated catalog keys. Writes from other handles are folded
in before the call's bracket; database replacement/feed epoch changes rebuild the
baseline instead of trusting old identities. A failed attempt retains its committed
catalog delta for the next successful report; changes committed by another writer
before that retry are still excluded from the attempt bracket. The existing
cancellable sync lock remains held through successful public report publication,
so concurrent calls cannot consume the same retained changes twice.

`SessionStore::reconcile()` starts a round-robin reconciliation of provider-owned
watch roots. `step(max_entries, max_paths, SyncOptions::default())` clamps both limits to
at least one, then inspects at most that many directory entries and attempts at
most that many exact paths. A zero limit can therefore process one entry/path.
Retain the round between calls: restarting discovery with a row limit repeatedly
visits the same newest prefix and is not reconciliation. Each provider rotates
after every slice, including errors. Failed enumeration items remain pending in
a fair retry queue, so an unreadable directory or entry does not monopolize the
healthy work behind it. An acquisition that fails for its paths, rather than
for the run (cancellation, lock contention, the store), is retried one path at a
time, and a path that fails alone joins the same retry queue: one malformed
transcript never holds the paths batched with it or behind it. Errors still
return through `Err`; unresolved failures keep `complete` false.

`healthy_pass_exhausted()` is a level query that remains usable after `Err`. It
means ready enumeration and pending acquisition have drained, not that all
coverage succeeded: failed enumeration items and failed paths remain owed. At an existing periodic backstop or loss-recovery boundary,
`refresh_healthy_pass()` can revisit the retained validated roots without dropping
failed obligations. It returns `false` without mutation while ready work or
pending acquisitions remain. It also refreshes providers that already completed,
preserves source filters and each failed item's owning watch scope, and resets
per-pass proof/connection caches. Consumers must keep ordinary failure retries
running between refreshes; this API adds no retry timer and must not move failed
paths onto the longer healthy backstop. It is not a successful-completion signal
for maintenance, progress, or health reporting. Changed consent/root settings
still require the caller's newly validated store/round.

A fresh round after completion covers roots created after registration, lost
events and concurrent directory moves. `sources([Source::Claude])` restricts an additional
login/root to its own provider. `discover_step` takes `DiscoveryOptions` and only
writes shallow catalog metadata; it must be used for selected-only inventory.
Acquisition slices also retain one writable connection within the round, avoiding
repeated schema initialization for every small batch. Each checkout still takes
the existing cancellable sync lease first. File identity and both SQLite schema
and external-data versions must match the last validation; replacement, DDL or
data-only readiness changes reopen or revalidate normally. No transaction or sync
lease remains held between slices. Uncertain identities and SQLite URI paths
retain fresh-open behavior. This cache applies to acquisition, not shallow
discovery, and does not relax any file/evidence proof.
`ReconciliationStep::sqlite_busy_wait` reports actual elapsed sleeps in the SDK's
SQLite busy handler on the executing thread. It excludes other worker threads
and waits outside that handler, and is not CPU time. The default busy handler observes the public stop token
before each retry sleep, so cancellation can release the capture sync lease
while another SQLite writer remains held; ordinary retry timeouts are unchanged.
Cost-based scheduling may
subtract this known blocked time from the full wall duration using saturating
subtraction; the full wall duration remains useful diagnostic information.

Cold acquisition can reuse a current native global-sync unchanged-file proof
without creating an independent hydration checkpoint. One read-only sync-state
snapshot is cached for the round; file/state/database identity, parser generations,
existing native evidence and continuity still have to match. A recorded trusted
ctime change rejects reuse even when the bounded head/tail hashes match. Native
cursors without that prior proof retain their existing bounded-window validation
contract. Changed or uncertain paths use ordinary acquisition. A present destination marker is compared with
that session's current indexed holdings. Without a marker, the existing native
evidence-presence guard applies and cannot independently detect partial historical
row loss. Hot and selected-only acquisition do not install this cold proof scope,
and hot exact appends still do no global sync-state I/O.

For a safety poll that names known paths, retain a separate
`Reconciliation` and call `capture_paths(SyncOptions { paths: Some(paths),
..Default::default() })`. This uses the same native proof and writable-connection
contexts as `step`, without advancing directory iterators. The caller bounds the
path batch. `paths: None` is rejected; an empty allowlist performs no provider
I/O. `sources(...)` restrictions still apply after enumeration completes, and
repeated restrictions intersect. A forced request bypasses native proof reuse;
retain forced acquisition for actual filesystem events and explicit repair.
Recreate the safety context when roots or consent change and after successful
full maintenance. If its retained sync-state proof becomes stale, it withholds
reuse rather than repeatedly loading the global map or trusting old evidence.

An unchanged native-only file need not initialize a second hydration cursor.
A real append fails that unchanged proof and takes ordinary acquisition; the
first append can still replay that one native-only transcript, while subsequent
Session-cursor appends remain incremental. A same-size file whose previously
trusted ctime changed restarts both primary walks, so a middle-only rewrite
outside the bounded hash windows cannot resume at EOF. Growing files keep
ordinary append cursors. Filesystems without a prior trusted ctime retain the
existing bounded-window contract. These proofs do not replace global parser
sealing or destination audits. Compare actual feed head revisions when deciding
whether to wake delivery: an attempted exact scope can report `swept` even if
every path was proven unchanged.

A discovery row `limit` is rejected before consuming any iterator position: use
`max_entries`/`max_paths` to bound a round without dropping unexamined candidates.

Primary continuity fields are banked without enumerating related families. The
current locator, affected origins/dependents and children naming newly arrived
parent records (message IDs or Claude block-0 UIDs) reconcile immediately through indexed identity/revision lookups.
A completed Claude/Codex source round retries all still-unresolved continuity once under the
sync lock. This recovery can scale with unresolved evidence; it does not run for
each hot append. Existing public `hydrate(include_related: false)` semantics and
selected-only family consent are unchanged.

| Input | Exact-path work | Remaining acquisition boundary |
| --- | --- | --- |
| Primary Claude/Codex JSONL | Indexed shallow observation + durable byte cursor; no global stamp map | One transcript; metadata and record cursor must both finish |
| Claude sidecars / Codex delegated files without root metadata | Provider-owned scoped legacy acquisition | Existing relationship ownership and global stamp bookkeeping |
| Provider SQLite / other flat logs | Provider-owned scoped fallback | Existing provider snapshot/selection; Codex SQLite retains its bounded thread backlog |
| Selected-only inventory | Bounded directory/file scheduling and shallow discovery | No unselected evidence hydration |

These are **enumeration/file-count bounds**, not hard CPU, byte or elapsed-time
bounds. One transcript and provider SQLite snapshot retain their established
transaction and cursor publication boundaries. In particular, interrupted Claude
sync can have committed evidence chunks without publishing its final byte cursor,
and Codex rewrite repair is atomic across a rollout. A time limit implemented by
cancelling the same large input on every retry can therefore starve it forever.
Let that input finish, keep stop cancellation for shutdown, and pace subsequent
cold work by its elapsed work cost without an upper sleep clamp, excluding only
known blocked time reported by the SDK. Completed
per-file checkpoints survive a dropped/restarted round; the filesystem iterator
position itself is in memory and is rebuilt after a process restart.

Partial passes do not seal global parser generations or perform a full
destination audit. Cold native proof reuse checks a present marker only for the
current session before skipping it. Embedders should retain an infrequent full `sync` maintenance audit
(for example after initial reconciliation, then daily), and explicit full-sync
repair commands. A full audit and each atomic input can still be slow. Keep hot
capture and cold scheduling separate, and do not add their individual duty
fractions up as a claim about measured combined CPU usage.

Transcript read reuse belongs to the acquisition thread. Concurrent stores cannot
evict one another's parked handles or retained bytes. Each active acquisition can
retain up to 256 MiB of earlier transcript data plus its current file (at most
8 MiB), bounded head/tail snapshots and one parked handle; this is a per-active-
thread bound, not a process-wide memory budget. Nested hydration shares its outer
acquisition cache. Completion, errors and panic unwinding drop retained handles,
bytes and map allocations, so idle worker threads do not retain these buffers.

Full-sweep discovery parses cache-backed candidates on the acquisition owner
thread, where the retained bytes live. It preserves parallel filesystem reads
for uncached candidates. This routing inspects only the current read window and
copies no retained payloads; the actual shallow reader rechecks stat and ctime
before using cached regions, including a rewrite after scheduling.
