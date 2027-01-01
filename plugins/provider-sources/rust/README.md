# Optional provider-native history sources

This standalone Cargo workspace installs `history-provider-sources`. It depends
on the public local-history engine/core; neither local package depends on it.
It contains the Claude web-session HTTP adapter, the Codex cloud CLI adapter, the
Devin cloud HTTP adapter and the Cursor Cloud Agents HTTP adapter, including their existing bounded pagination,
redirect protection, output limits, and provider-credential behavior. It never
loads RelayHistory commercial auth.

Rust hosts explicitly call `remote::provider(home, connector_id, instance, limit)`
and register the returned `ShallowSessionProvider`. Construction does not read
credentials or use a transport. Supported connector IDs are `claude-web`,
`codex-cloud`, `devin-cloud` and `cursor-cloud`; unknown IDs fail before any
provider activity.
For a host-resolved Devin credential, call
`remote::provider_with("devin-cloud", instance, limit, &RemoteCredential)`.
It validates the bearer, organization id and optional base URL at construction,
then uses only those coordinates for listing and targeted acquisition. A missing
base URL defaults to `https://api.devin.ai`; this path does not consult CLI files
or credential environment variables. Other connector IDs reject explicit auth.
Instances are non-secret user configuration keys. Provider sign-in remains owned
by the provider CLIs. `RELAYHISTORY_CLAUDE_CREDENTIALS` and
`RELAYHISTORY_CLAUDE_API_BASE_URL` retain their original meanings. Devin reads
`windsurf_api_key` from its `credentials.toml` and `devin.org_id` from its
`config.json`; `RELAYHISTORY_DEVIN_API_KEY`, `RELAYHISTORY_DEVIN_ORG_ID`,
`RELAYHISTORY_DEVIN_CREDENTIALS`, `RELAYHISTORY_DEVIN_CONFIG` and
`RELAYHISTORY_DEVIN_API_BASE_URL` override each input. Devin reads need
`ViewOrgSessions`; `send`'s `POST .../messages` additionally needs
`ManageOrgSessions`, and a denied send answers `PERMISSION_DENIED`.

Rust hosts may opt into Claude Desktop chat content with
`remote::provider_with_claude_app_data(home, connector_id, instance, limit, roots)`
(or `ClaudeWebProvider::with_app_data`). `home` still owns the Claude Code login;
`roots` explicitly names the shared Desktop app data, so a temporary credential
home never redirects content lookup. The source reads only the Claude-origin
IndexedDB conversation cache, without opening LevelDB, taking its lock, reading
cookies or recovering its journal. It follows CURRENT's active manifest and
honors deletions. macOS and Windows hosts supply their own platform roots.

Chat discovery requires a cached conversation-list row with a native `cse_…`
ID in the API-authenticated organization. The provider confirms both its native
session ID and unique `bard-conversation:<conversation UUID>` binding. The Code
session list omits these chats. Open a chat in Claude Desktop to make its mapping
available. The cache is discovery metadata only: cached transcripts and settled
watermarks never supply or discard history records. Deleted remote rows are
skipped; invalid authentication or conflicting bindings fail closed. At most
100 recent cached rows are scanned per discovery pass; duplicates and deleted
rows do not spend the host result limit. Validation stops once that many healthy
Chat candidates are available; known candidates are then merged and sorted using
cache/provider recency. Unread rows have no asserted remote recency. An unreadable cache reports unavailable Chat discovery while preserving
healthy authenticated Code rows.

Two active mappings for one conversation at an equal timestamp (including
unknown timestamps) must agree on the native session ID. Otherwise discovery
excludes only that conversation from discovery with an explicit partial diagnostic;
hydration of either competing ID reports `EVIDENCE_PARTIAL`. Healthy chats remain
available independently of cache-root or row order. A strictly
newer mapping supersedes the ambiguity; an archive or temporary exclusion wins
at the same timestamp, including when it has no native ID. Native IDs retained
on archived or temporary mappings still participate in cross-conversation collision
detection. Shared IDs are quarantined for discovery and hydration. A known
archived or temporary ID cannot be acquired as an uncached native session.

Only a first-page teleport 404 permits fallback to authenticated `/events`.
Native pages require a nonempty provider resume cursor; an absent/null
`next_cursor` terminates only a short page. Every page is read before checking
contiguous sequences `1..N`, exact duplicates and conflicting duplicates.
Repeated cursors, a missing prefix, gaps, invalid termination or the 100-page
bound report `EVIDENCE_PARTIAL`. Responses exceeding 16 MiB report
`CONNECTOR_FAILURE`. An observation already marked full cannot fall back
to narrower native evidence after a teleport 404; its existing history remains
intact. Native records retain their payload message IDs,
timestamps, parents and tool links. Native message identity and block indices
populate normalized `source_order` for equal-time ties. Public reads keep
provider timestamps primary, including when their clocks go backward. SDK control/authentication, rate-limit and compaction-state
channels are excluded after validating the entire range, so private protocol
payloads cannot become conversation text. The envelope timestamp fills an absent
payload time. One unambiguous container UUID is normalized to the requested
cloud session ID. Different cloud IDs or multiple container UUIDs are refused.

Sequence continuity proves the returned container range only. Native evidence
uses the existing normalized format with complete parser-supported evidence sets for that
container (including empty sets) and without relationship coverage, so consumers see partial coverage.
Pre-container or legacy Chat history, other branches, uncached conversations
and missing attachment bodies are not vouched for or reconstructed. The current
Claude Code OAuth grant returns 403 for ordinary Chat REST history; acquisition
does not read Desktop cookies or cross that authorization boundary. Teleport
keeps its existing full contract and never reads the Desktop cache.

Bounds are 64 MiB per stored, decompressed and materialized cache snapshot,
250,000 cache records, eight cache databases, 16 MiB per expanded cache value
and evidence response, and 100 native-event pages. The JSON-shaped V8 reader is
adapted from `blob-decoder` 0.2.2 (Apache-2.0, license beside its source), with
shared immutable references and expanded node, byte and depth budgets.

`cursor-cloud` lists the API key owner's Cursor Cloud Agents through
`GET /v1/agents` (archived agents included) and hydrates one through the v0
`GET /v0/agents/{id}/conversation` endpoint — the only route that returns every
user prompt and assistant reply; v1 run streams expire. Conversation messages
carry no timestamps, so each turn takes its v1 run's `createdAt` (the prompt)
and `updatedAt` (the replies) from `GET /v1/agents/{id}/runs`. Evidence is
prompt history and user/assistant text only: no tool calls, thinking, usage or
file edits. Session ids are the agent's `bc-…` id, which never matches a local
Cursor transcript's UUID. The Cloud Agents API takes a Cursor user or service
account API key (Cursor Dashboard → API Keys), not the editor's sign-in:
`RELAYHISTORY_CURSOR_API_KEY`, else `CURSOR_API_KEY`, else the first line of
`RELAYHISTORY_CURSOR_API_KEY_FILE` (default
`$XDG_CONFIG_HOME/relayhistory/cursor-api-key`, `~/.config/...` when unset).
`RELAYHISTORY_CURSOR_API_BASE_URL` overrides `https://api.cursor.com`.

The binary accepts one JSON stdin request and emits one JSON stdout response:

```json
{"version":1,"operation":"discover","args":{"connectorId":"codex-cloud","connectorInstance":"work","source":"codex","limit":100}}
```

Success is `{version:1,ok:true,value:{observations:[ShallowSession]}}`. `hydrate`
uses the same args plus `observation` containing the stored snake_case
`SessionObservation`. Its source, location, connector, instance, and availability
must match. Success returns the public normalized snapshot
`{source_stamp,source_bytes,covered_kinds,records}`. Claude transcript conversion
runs the existing parser in an isolated temporary database. Codex cloud diff
claims only `file_edit` coverage; it never invents transcript completeness.
Neither helper operation opens the caller's history database or persists a
checkpoint. The SDK's generic intake transaction owns applying observations and
evidence with the observation revision fence.

`send` posts one message into a remote session:

```json
{"version":1,"operation":"send","args":{"connectorId":"devin-cloud","sessionId":"<32-hex or devin-prefixed>","message":"<text>"}}
```

`message` must be non-empty and at most 64 KiB. Success is
`{version:1,ok:true,value:{sent:true}}`. Only connectors with an upstream
write path answer — today that is `devin-cloud`, posting
`POST /v3/organizations/{org}/sessions/{devin_id}/messages`; others refuse
as unsupported. Errors keep their classification in `error.code`
(`INVALID_ARGUMENT`, `CONNECTOR_NOT_CONFIGURED`, `AUTHENTICATION_EXPIRED`,
`PERMISSION_DENIED`, `SESSION_NOT_FOUND`, `CONNECTOR_FAILURE`) so a host can
tell a hard refusal from a retryable one; the message stays generic.

Request bound: 16 MiB. Response bound: 32 MiB. Helper watchdog: 300 seconds.
Per-request HTTP/CLI limits remain in the adapter; discovery `limit` cannot exceed
10000. Errors use the same `{version:1,ok:false,error:{code,message}}` envelope
and fixed safe messages, without returning provider output or credentials.
The optional SDK package locates this binary through
`HISTORY_PROVIDER_SOURCES_BIN` or its installed platform package.

Prototype databases produced by the earlier unmerged cache/native merge are not
compatible proof inputs. Preserve them and use a fresh isolated database when
validating this container-scoped adapter.

### Validated native Chat selection metadata

`claude_web_provider()` constructs the typed provider without I/O.
After its ordinary `enumerate()` succeeds, `validated_chats()` returns opaque
`ValidatedClaudeChat` values with `session_id()` and `organization_id()` from
that same pass without repeating provider requests. Before enumeration or after
a failed enumeration the accessor returns an error. Validation retains the
existing organization, exact CSE/unique Chat binding, archive/temporary/conflict
exclusions. At most 100 reconciled Chat candidates proceed to native binding
validation; this is not a limit of 100 cache records scanned. The cache parser
retains its separate limits: per LevelDB snapshot, 64 MiB read, expanded and
materialized budgets and 250,000 records; per app-data root, eight matching
cache database entries; per cache value, 16 MiB and V8 limits of depth 128,
250,000 nodes and 64 MiB expanded bytes.
There is no idle-age filter.

Concurrent enumerations on one provider are serialized. The projection is absent
while a pass is running; the metadata accessor does not wait behind network I/O.
Known temporary Chat-detail failures (HTTP 408, 429 and 5xx, DNS and typed network
I/O failures) skip that enrichment without retrying. Genuine Code rows and
other validated chats remain available, with a bounded partial-discovery warning.
A known Chat's fallback Code metadata is withheld, so a temporary validation
failure cannot overwrite its saved Chat catalog row. A limited pass refills only
vacated result slots from its remaining Code cursor, sharing the original page
budget and never repeating Chat validation or restoring withheld IDs. A known
temporary failure during this optional refill stops pagination without discarding
healthy results already discovered; initial Code-list failures remain fatal. If
temporary failures leave no healthy candidates after that refill, the pass fails
instead of publishing an empty success.
Authentication, malformed metadata, binding and unknown failures still fail the
pass and publish no projection. Known HTTP denials remain fatal even when their
error body is truncated.

Enumeration belongs outside UI/startup/store locks. Callers publish only after
the matching catalog commit and own consent, current account/provider context,
generation and freshness fences. Values are display/selection metadata, not
registration, automatic activation, upload or native-send authority. Errors
return no partial projection. The ai-hist core API and database schema are
unchanged.
