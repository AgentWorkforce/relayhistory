# Getting started

Install Node.js 20 or 22, then install RelayHistory from npm:

```bash
npm install --global ai-hist
ai-hist sessions discover --limit 100
ai-hist sessions list --all --no-bootstrap --limit 100
```

npm selects the matching prebuilt `ai-hist-native-*` package. Rust, Cargo, a
C/C++ compiler, curl installers, and separately installed binaries are not
part of normal installation.

The default database is
`~/.local/share/ai-hist/ai-history.db`. Set `AI_HIST_DB` to override it.

## Discovery, listing, and sync

These are intentionally different:

- `sessions list` queries the catalog after the first-use check below.
- `sessions discover` performs bounded shallow reads and refreshes catalog
  metadata.
- `sync` performs full ingestion for search and event history from local
  provider files; with remote source plugins it discovers their observations
  and acquires the normalized evidence each adapter supports.

They use one session ledger. Local and remote describe where a session was
observed (its presence), not separate kinds of session or separate databases.
Commands that select a set of sessions accept exactly one of:

- `--local` — sessions with a local presence; this is the default.
- `--remote` — sessions with a remote provider presence.
- `--all` — the union, deduplicated so a session with both presences appears
  once.

Omitting the flag is exactly equivalent to `--local`. Combining scope flags is
an error.

```bash
ai-hist sessions discover --local --limit 100
ai-hist sessions list --all --limit 20
ai-hist sync --local
ai-hist search "authentication" --all --limit 20
ai-hist recent --remote --limit 20
ai-hist events SESSION_ID --limit 200
```

On first use, CLI reads such as `sessions list`, `search` and `recent` check
for indexed local prompts. If there are none, `--local` (the default) and
`--all` run local discovery and try to hydrate up to 20 recent sessions before
querying the ledger. This can create the database and read provider files.
A shallow catalog alone does not prevent bootstrap. `--remote` skips it.

Pass `--no-bootstrap` to prevent first-use indexing, for example
`ai-hist search "authentication" --no-bootstrap`. With no local prompts,
a local query reports that the index is unbuilt. The three commands above
can still return cached remote results with `--all`. Direct `session` and
`events` lookups take no location flag.

Remote acquisition requires an installed and explicitly configured source plugin.
`@relayhistory/provider-sources` supplies `claude-web` and `codex-cloud`,
using the provider CLI's existing sign-in only when selected. Signing in alone
does not configure the local SDK. See [source plugins](source-plugins.md) for
an explicit `history.json` configuration and `--config` examples. With no source
plugin configured, `sessions discover --remote` and `sync --remote` fail before
opening the database. `--all` runs local acquisition plus selected plugins.
Cached remote/all queries remain available without those packages or credentials.

In discovery results, `scope` reports what was requested, `locationsRun`
reports which connector locations ran, and each row's `locations` reports
where that session was observed.

## Transcript capture and team uploads

RelayHistory indexes coding sessions into local SQLite. For Antigravity, it
reads native JSONL logs under `~/.gemini/antigravity/brain`,
`~/.gemini/antigravity-cli/brain`, and `~/.gemini/antigravity-ide/brain`.
It prefers the full transcript when both full and compact logs exist, and
reads conversation metadata from the sibling `conversation_summaries.db` when
available. User and assistant text become searchable messages. Native step
payloads are also retained as session markers and can include tool arguments
and results, reasoning, and media data recorded in the log.

`ai-hist sync` ingests evidence into the local store. Agent Relay Desktop runs
its own capture and can send eligible evidence to the configured team history
destination. Uploads contain normalized session records, including prompt and
response text, session metadata, and session markers with the step content
described above. Desktop scrubs upload bodies and may shorten oversized
records. Antigravity follows the same session-sharing rules as other sources.

In Agent Relay Desktop, open **Settings → Session sharing** to check the
effective mode:

- **Only sessions I choose** keeps unselected sessions local. Check **Upload
  session** on an individual session to see or change whether it is shared.
- **Automatically upload new sessions** shares new sessions and uses a baseline
  to keep existing sessions local unless individually enabled.
- **Automatically upload all sessions, past and future** shares existing and
  future sessions automatically, subject to per-session exclusions.

Choose **Only sessions I choose** to stop automatic sharing of unselected
sessions, and turn off **Upload session** for any session you want to stop
sharing. Switching modes may leave selected sessions eligible and can leave
copies already in Cloud. When Desktop asks you to confirm **Delete from
Cloud**, confirming removes the Cloud copy and stops future delivery while
keeping local history. If a session is waiting in an organization upload
window, **Don't upload** keeps it local where that action is offered.
Workspace policy can enforce the sharing mode and restrict upload and
deletion controls.

## SDK

SDK catalog and search reads query the cache directly. Call `bootstrapLocal()`,
`discoverSessions()` or `sync()` explicitly to populate it.

```bash
npm install ai-hist
```

```ts
import { discoverSessions, listSessionCatalog, search } from 'ai-hist';

await discoverSessions({ limit: 100, scope: 'local' });
const sessions = await listSessionCatalog({ limit: 100, scope: 'all' });
const matches = await search('authentication', { scope: 'all' });
```

## MCP

```bash
npx -y ai-hist-mcp
```

If native loading fails, reinstall with npm optional dependencies enabled.
Errors state whether the platform is unsupported, a supported platform package
is missing, the addon failed to load, or package contract versions do not
match. RelayHistory never falls back to a different implementation.
