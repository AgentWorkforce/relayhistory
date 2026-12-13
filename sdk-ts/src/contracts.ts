import type { HistoryPluginRegistry } from './delivery-plugins.js';
import type {
  Source, CatalogSource, EvidenceKind, SessionScope, SessionLocation,
} from './sdk-common.js';
export interface HistoryEntry {
  id: number;
  source: Source;
  sessionId: string | null;
  /** Native prompt/event identity; null for anonymous legacy prompt logs. */
  eventUid: string | null;
  project: string | null;
  prompt: string;
  timestampMs: number;
  locations: SessionLocation[];
}

export interface ListOptions {
  dbPath?: string;
  scope?: SessionScope;
  source?: Source;
  project?: string;
  tag?: string;
  /**
   * Only rows strictly older than this timestamp.
   *
   * @deprecated Not a lossless page boundary: rows sharing the boundary
   * timestamp are skipped. Page with `after` (or `recentPage` /
   * `searchPage`), and bound a window with `sinceMs` / `untilMs`. Kept, with
   * its exclusive semantics unchanged, until the next major version.
   */
  beforeMs?: number;
  /** Inclusive lower bound on `timestampMs`. */
  sinceMs?: number;
  /** Inclusive upper bound on `timestampMs`; must not be before `sinceMs`. */
  untilMs?: number;
  /**
   * Continue strictly after this row in newest-first
   * `(timestampMs, id, matchSource)` order: the previous page's
   * `nextCursor`, or the last row's fields. Applied within the time window.
   */
  after?: HistoryCursor;
  limit?: number;
}

/**
 * Where a newest-first history read stopped. `matchSource` is required to
 * continue a search whose last row was a `session_event`; absent means
 * `history`.
 */
export interface HistoryCursor {
  timestampMs: number;
  id: number;
  matchSource?: SearchMatchSource;
}

/** One page of `recent`, newest first. */
export interface HistoryPage {
  entries: HistoryEntry[];
  /** Present only when a further entry exists. */
  nextCursor: HistoryCursor | null;
}

/** One page of `search`, newest first. */
export interface SearchPage {
  matches: SearchMatch[];
  /** Present only when a further match exists. */
  nextCursor: HistoryCursor | null;
  /** True when the `maxTotalContentChars` budget shortened the first match or stopped the page early. */
  truncated: boolean;
  /** Sum of `JSON.stringify(match).length` over the returned matches. */
  totalContentCharsUsed: number;
}

/** Which rows a search matches. See `SearchOptions.role`. */
export type SearchRole = 'all' | 'user' | 'assistant' | 'prompt';

/** The origin of a search match, derived from the stored row. */
export type SearchOrigin = 'human' | 'peer' | 'system' | 'synthetic' | 'unknown';

/** The stored row a search match came from. */
export interface SearchEventRef {
  matchSource: SearchMatchSource;
  id: number;
  sessionId: string | null;
  eventUid: string | null;
}

export interface SearchOptions extends ListOptions {
  /**
   * Pass the query to SQLite FTS5 verbatim (`AND`/`OR`/`NOT`, `prefix*`,
   * `"quoted phrases"`, column filters). A malformed expression rejects with
   * an actionable error. Without it, words are matched as quoted literal
   * tokens and all must match; a leading `-` excludes a word.
   */
  rawFts?: boolean;
  /**
   * `all` (default) matches prompts and every session event, `user` prompts
   * and user-role events, `assistant` only assistant-role events, `prompt`
   * only prompts. Same as `ai-hist search --role`.
   */
  role?: SearchRole;
  /** Restrict to one session id; composes with `source`, `project`, `tag` and `role`. */
  sessionId?: string;
  /** Restrict to these kinds (`history`, `text`, `thinking`, `tool_use`, `tool_result`). */
  kinds?: string[];
  /** Restrict to one origin. */
  origin?: SearchOrigin;
  /** Return text only in `snippet`, leaving `prompt` empty. Preserve `eventRef` for a full read. */
  snippetOnly?: boolean;
  /** Snippet window in codepoints, 40..2000 (default 320). An explicit limit also suppresses longer prompts. */
  maxContentChars?: number;
  /**
   * Maximum compact JSON length of the returned array or page,
   * 500..200000. `searchPage` (and MCP `search_history` through it) applies
   * a 20000 default; `search` applies no budget unless this is explicitly
   * provided. Only the first row's metadata and envelope may exceed the limit.
   */
  maxTotalContentChars?: number;
}

/** Where a search match was found. */
export type SearchMatchSource = 'history' | 'session_event';

/**
 * One `search` result. `prompt` is empty in snippet-only mode or when
 * a limit suppresses the full text. `id` is unique only within `matchSource`.
 */
export interface SearchMatch extends HistoryEntry {
  matchSource: SearchMatchSource;
  /** `user` for a prompt; the event's role otherwise. */
  role: string;
  /** `history` for a prompt; the event's kind (for example `text`, `tool_result`) otherwise. */
  kind: string;
  /** Match-centered window of the original text, shortened further if needed to fit. */
  snippet: string;
  /** True when `snippet` is a window of a longer text. */
  contentTruncated: boolean;
  /** Codepoint offset of the snippet in the full text; null only when empty. */
  snippetStartOffset: number | null;
  /** The echo group this primary represents; null for a singleton. */
  groupId: string | null;
  /** Rows in the group, this primary included (at least 1). */
  groupSize: number;
  /** Echoes collapsed into this primary (`groupSize - 1`). */
  echoCount: number;
  /** True when the bounded over-fetch may have cut this group's echoes. */
  groupTruncated: boolean;
  /** True for every returned match: pages return group primaries only. */
  isPrimary: boolean;
  origin: SearchOrigin;
  controlKind: string | null;
  eventUid: string | null;
  eventRef: SearchEventRef;
}

export interface SessionOptions {
  dbPath?: string;
  source?: Source;
  tag?: string;
}

export interface CatalogCursor {
  lastActivityMs: number | null;
  source: string;
  sessionId: string;
}

/**
 * Durable lifecycle state a harness keeps about a thread, apart from its
 * transcript. Every field is `null` when unknown: the harness's store was not
 * read or does not record the fact. `null` never means `false`.
 */
export interface SessionLifecycle {
  archived: boolean | null;
  /** Unix milliseconds. */
  archivedAtMs: number | null;
  pinned: boolean | null;
  hidden: boolean | null;
  /** The session that spawned this one, as a catalog `sessionId` of the same source. */
  parentSessionId: string | null;
  /** The session this one was forked from, as a catalog `sessionId` of the same source. */
  forkedFromSessionId: string | null;
  shared: boolean | null;
  /** The harness records the title as set by the person rather than generated. */
  renamed: boolean | null;
  compactionCount: number | null;
  /** The harness's own spelling, e.g. `high`. */
  reasoningEffort: string | null;
}
/**
 * How a `projectKey` was resolved.
 *
 * - `remote` — canonicalized `origin` remote; comparable across machines.
 * - `path` — no remote resolved, so the key is the working directory and is
 *   only meaningful on the machine that produced it.
 * - `inherited` — adopted from the delegating parent session.
 */
export type ProjectKeyMethod = 'remote' | 'path' | 'inherited';

export interface CatalogSession {
  source: CatalogSource;
  sessionId: string;
  cwd: string | null;
  gitBranch: string | null;
  firstActivityMs: number | null;
  lastActivityMs: number | null;
  firstPrompt: string | null;
  lastAssistantText: string | null;
  /** The name the harness gave the session (Claude's title, Codex's thread name). */
  title: string | null;
  /** Provider-native kind, such as Grok's `subagent`. */
  sessionKind: string | null;
  /** The name other sessions address this one by (Claude's `agent-name`). */
  agentName: string | null;
  /** Durable lifecycle state the harness keeps about the thread. */
  lifecycle: SessionLifecycle;
  models: string[];
  originator: string | null;
  agentVersion: string | null;
  repoUrl: string | null;
  initialCommit: string | null;
  workspaceRoots: string[];
  rawPath: string | null;
  sourceStamp: string | null;
  discoveryState: 'shallow' | 'full';
  /**
   * Canonical project identity: the `origin` remote canonicalized to
   * `host/owner/repo`, or the working directory when no remote resolves.
   * Group by this, not by `cwd` — two checkouts of one repository share it.
   */
  projectKey: string | null;
  /** How `projectKey` was arrived at. `path` keys are machine-local. */
  projectKeyMethod: ProjectKeyMethod | null;
  fromCache: boolean;
  locations: SessionLocation[];
}

export interface ListCatalogOptions {
  dbPath?: string;
  scope?: SessionScope;
  sources?: CatalogSource[];
  limit?: number;
  beforeMs?: number;
  after?: CatalogCursor;
  /** Exact canonical project key; not a prefix and not a path search. */
  projectKey?: string;
}

export interface SessionCatalogPage {
  contractVersion: number;
  scope: SessionScope;
  sessions: CatalogSession[];
  nextCursor: CatalogCursor | null;
}

export interface DiscoveryDiagnostic {
  source: string;
  locator: string | null;
  error: string;
}

export interface ProviderDiscoverySummary {
  source: string;
  candidates: number;
  discovered: number;
  skippedUnchanged: number;
  failed: boolean;
}

export interface DiscoveryCounters {
  candidatesEnumerated: number;
  shallowReads: number;
  skippedUnchanged: number;
  filesOpened: number;
  bytesRead: number;
  providerQueries: number;
  recordsInspected: number;
}

export interface SourceExemption {
  source: string;
  reason: string;
}

/** Explicit remote acquisition selection; cached reads never consult connectors. */
export interface SourceConnectorOptions {
  /** Per-connector discovery or complete snapshot budget. Default 300000 ms;
   * integer from 1 to 3600000. Cancellation stops the active helper as well. */
  acquisitionTimeoutMs?: number;
  /** Explicitly configured source plugins. Installation alone never enables them. */
  plugins?: HistoryPluginRegistry;
  signal?: AbortSignal;
  /** Omit for provider-only defaults; [] disables remote acquisition. Local scope
   * never probes remote connectors. Commercial connectors require explicit IDs.
   * Built-ins: claude-web, codex-cloud, devin-cloud, cursor-cloud, cloud. */
  sourceConnectors?: string[];
}

export interface DiscoverSessionsOptions extends SourceConnectorOptions {
  dbPath?: string;
  scope?: SessionScope;
  sources?: CatalogSource[];
  limit?: number;
  /** Keep a working directory under Desktop, Documents, or Downloads as its raw path. Default false. */
  skipProtectedFolderIdentity?: boolean;
}

export interface DiscoverResult {
  contractVersion: number;
  scope: SessionScope;
  /** Connector locations that actually executed. `scope` records the ask;
   * this records what ran — an `all` request executes remote connectors only
   * where one is configured on this machine. */
  locationsRun: SessionLocation[];
  sessions: CatalogSession[];
  discovered: number;
  skippedUnchanged: number;
  providers: ProviderDiscoverySummary[];
  exemptSources: SourceExemption[];
  diagnostics: DiscoveryDiagnostic[];
  counters: DiscoveryCounters;
}

export interface SessionRef {
  source: CatalogSource;
  sessionId: string;
  scope?: SessionScope;
}

export interface HydrateSessionOptions extends SessionRef, SourceConnectorOptions {
  dbPath?: string;
  includeRelated?: boolean;
}

export interface HydrationDiagnostic {
  code: string;
  message: string;
  durationMs: number | null;
  sourceBytes: number | null;
  recordsParsed: number | null;
}

export interface HydrateSessionResult {
  contractVersion: number;
  source: CatalogSource;
  sessionId: string;
  status: 'hydrated' | 'updated' | 'unchanged' | 'capability_limited';
  /**
   * `full` only when every kind in `FULL_SESSION_KINDS` appears in
   * {@link HydrateSessionResult.coverage}. Derived from the provider's
   * declared coverage, never asserted by the local path.
   */
  capability: 'full' | 'partial' | 'shallow_only';
  discoveryState: 'shallow' | 'full';
  presence: SessionLocation;
  indexedThrough: {
    sourceStamp: string | null;
    lastEventAtMs: number | null;
  };
  evidence: {
    prompts: number;
    events: number;
    toolCalls: number;
    fileEdits: number;
    relatedSessions: number;
  };
  /**
   * Bytes read from provider files by this hydration. Zero for `unchanged`,
   * and about the size of the append when a live transcript grew - the counter
   * a watch loop reads to tell "the tail grew" from "the whole file was
   * re-read".
   *
   * When a hydration draws on more than one source - the local reader plus one
   * or more connectors - this is the **sum across every source that
   * contributed**, not the figure from whichever one won the capability rank.
   * A total that reported one source's bytes would let a caller watch a real
   * read go by as a zero.
   */
  bytesRead: number;
  /**
   * The evidence kinds this hydration could have indexed, in canonical order.
   * A zero count for a covered kind means the session has none of it; a kind
   * absent from this list means no parser on this path ever looked, and a
   * `HYDRATION_PARTIAL_COVERAGE` diagnostic names the ones that are missing.
   */
  coverage: EvidenceKind[];
  relatedSessionIds: string[];
  diagnostics: HydrationDiagnostic[];
}

export interface SessionEvent {
  id: number;
  source: Source;
  sessionId: string;
  project: string | null;
  /** Canonical project identity, denormalized from the owning session. */
  projectKey: string | null;
  cwd: string | null;
  gitBranch: string | null;
  messageId: string | null;
  parentId: string | null;
  tsMs: number;
  role: 'user' | 'assistant' | 'tool_result';
  kind: 'text' | 'thinking' | 'tool_use' | 'tool_result';
  text: string | null;
  model: string | null;
  tokenUsage: Record<string, unknown> | null;
  /**
   * The usage this one record carried. For Claude, `tokenUsage` is the blob a
   * streamed request's copies settle into, so the two differ on an earlier
   * copy, and this is null on a copy that carried none.
   */
  recordTokenUsage: Record<string, unknown> | null;
  /**
   * The upstream inference provider, when the harness records one of its own
   * (OpenCode's `providerID`). Null for harnesses that do not name one — it is
   * never inferred from `model`.
  */
  provider: string | null;
  eventUid: string;
  /** Observed order within the timestamp bucket; null when unknown. */
  sourceOrder: number | null;
  /** Provider-native record or block type, when recorded. */
  rawKind: string | null;
  /** Upstream API message identity, distinct from the transcript record ID. */
  providerMessageId: string | null;
  /** Recorded request grouping when the provider does not name requests. */
  requestSpan: string | null;
  /**
   * Per-tool-result fidelity. Null on every row that is not a tool result,
   * and on a tool-result row whose provider does not record that fact — the
   * absence is the answer, never a stand-in zero or a guessed status.
   */
  toolUseId: string | null;
  /** Raw UTF-8 byte length of the provider's result payload. */
  payloadBytes: number | null;
  /** True when the harness had already truncated the payload. */
  payloadTruncated: boolean | null;
  /** First 16 hex characters of the payload's sha256. */
  payloadHash: string | null;
  /** n-th result recorded for this `toolUseId`, from zero. */
  callIndex: number | null;
  /** Position of this result in the transcript's tool-result order. */
  eventIndex: number | null;
  resultStatus: ToolResultStatus | null;
  eventSource: ToolResultEventSource | null;
  /** Which provider signal set the error, when one did. */
  errorSignal: ToolResultErrorSignal | null;
  subagentSessionId: string | null;
  agentId: string | null;
  /**
   * Per-message facts the provider recorded on the envelope, stored as it
   * wrote them. `stopReason` is the verbatim wire string, never a normalized
   * enum, and stays null while a turn is still in flight. `isSidechain` and
   * `isMeta` are null when the provider did not say either way, which is not
   * the same as false.
   */
  requestId: string | null;
  stopReason: string | null;
  agentVersion: string | null;
  isSidechain: boolean | null;
  isMeta: boolean | null;
  turnId: string | null;
  /**
   * Why a user-role row is not a human prompt, or null for a genuine prompt
   * and for every model-output row. Only ever set on a `user` / `text` row;
   * the row keeps its role, kind and verbatim text.
   */
  controlKind: ControlKind | null;
}

export type ControlKind =
  | 'slash_command_caveat'
  | 'slash_command_invocation'
  | 'slash_command_output'
  | 'task_notification'
  | 'hook_output'
  | 'bash_passthrough_input'
  | 'bash_passthrough_output'
  | 'system_reminder'
  | 'codex_context_wrapper'
  | 'meta'
  | 'resume_marker'
  | 'synthetic';

export type ToolResultStatus = 'running' | 'completed' | 'errored' | 'cancelled' | 'unknown';

export type ToolResultEventSource = 'tool_result' | 'subagent_notification' | 'function_call_output';

export type ToolResultErrorSignal =
  | 'tool_result.is_error'
  | 'exit_code'
  | 'patch_apply'
  | 'mcp_err'
  | 'subagent_status'
  | 'tool_status'
  | 'tool_call_state.status';

export interface EventCursor {
  tsMs: number;
  id: number;
}

export interface EventsPageOptions {
  dbPath?: string;
  source?: Source;
  limit?: number;
  after?: EventCursor;
}

export interface SessionEventsPage {
  events: SessionEvent[];
  nextCursor: EventCursor | null;
}

/** One session started another thread of work. */
export type DelegationRelationshipType = 'delegated' | 'materialized_local';
/** One conversation carrying on as another, rather than delegating. */
export type ContinuityRelationshipType = 'continuation' | 'fork' | 'resume';
export type RelationshipType = DelegationRelationshipType | ContinuityRelationshipType;
export type IdentityStatus = 'observed' | 'unlinked';
export type StableChildIdentity = 'always' | 'sometimes' | 'never';

/**
 * One observed edge. `childSessionId` is null when the provider recorded the
 * relationship but no stable child identity, in which case `identityStatus`
 * is `unlinked` and the child's output stays attributed to the parent — which
 * is also how two branches sharing one provider session id are recorded.
 */
export interface SessionRelationship {
  source: CatalogSource;
  parentSessionId: string;
  childSessionId: string | null;
  relationship: RelationshipType;
  identityStatus: IdentityStatus;
  childAgentType: string | null;
  childAgentName: string | null;
  childModel: string | null;
  spawnDepth: number | null;
  evidenceKind: string;
  evidenceLocator: string | null;
  evidenceRef: string | null;
  childHasEvents: boolean;
  spawnedAtMs: number | null;
  createdMs: number;
  relationshipUid: string;
  /**
   * The conversation a fork or continuation came from, when the provider
   * named one distinct from `parentSessionId`. Null for delegation.
   */
  originSessionId: string | null;
}

/** What a provider is able to record about its own delegations. */
export interface RelationshipCapabilities {
  source: CatalogSource;
  stableChildIdentity: StableChildIdentity;
  recordsAgentType: boolean;
  recordsSpawnTime: boolean;
  recordsEvidenceLocator: boolean;
}

export interface RelationshipDiagnostic {
  code: string;
  message: string;
  relationshipUid: string | null;
}

export interface GetSessionRelationshipsOptions {
  source: CatalogSource;
  sessionId: string;
  dbPath?: string;
}

export interface SessionRelationships {
  contractVersion: number;
  source: CatalogSource;
  sessionId: string;
  /** Delegation edges where this session is the delegating parent. */
  asParent: SessionRelationship[];
  /** Delegation edges where this session is the delegated child. */
  asChild: SessionRelationship[];
  /**
   * Continuity edges touching this session in either direction: the resumes,
   * forks and continuations that are not delegation. Kept out of `asParent`
   * and `asChild` so a delegation-only consumer reads exactly what it read
   * before continuity existed.
   */
  continuity: SessionRelationship[];
  capabilities: RelationshipCapabilities;
  diagnostics: RelationshipDiagnostic[];
}

export interface SessionTreeNode {
  source: CatalogSource;
  sessionId: string;
  depth: number;
  parentSessionId: string | null;
  /** The edge that reached this node; null for the root. */
  relationship: SessionRelationship | null;
  childCount: number;
  hasEvents: boolean;
  /** Children exist but were not expanded (depth/node budget, or a cycle). */
  truncated: boolean;
}

export interface GetSessionTreeOptions extends GetSessionRelationshipsOptions {
  /** Default 32, maximum 64. */
  maxDepth?: number;
  /** Default 1000, maximum 10000. */
  maxNodes?: number;
  /**
   * Which edges the walk follows. Omitted means delegation only, which is
   * what every caller got before continuity existed; naming continuity kinds
   * expands from an origin to its resumed, continued, or forked descendants.
   */
  relationshipKinds?: RelationshipType[];
}

export interface SessionTree {
  contractVersion: number;
  source: CatalogSource;
  rootSessionId: string;
  /** Pre-order and deterministic; `nodes[0]` is the root when it exists. */
  nodes: SessionTreeNode[];
  /** Related evidence at any depth with no stable child identity. */
  unlinked: SessionRelationship[];
  capabilities: RelationshipCapabilities;
  diagnostics: RelationshipDiagnostic[];
  truncated: boolean;
  maxDepthReached: number;
}

export interface RelationshipCursor {
  spawnedAtMs: number | null;
  relationshipUid: string;
}

export interface SessionChildrenPage {
  children: SessionRelationship[];
  nextCursor: RelationshipCursor | null;
}

export interface GetSessionChildrenPageOptions extends GetSessionRelationshipsOptions {
  /** Default 100, maximum 1000. */
  limit?: number;
  after?: RelationshipCursor;
  /** Omitted means delegation only. See `GetSessionTreeOptions`. */
  relationshipKinds?: RelationshipType[];
}

export interface SessionDescendantsOptions extends GetSessionRelationshipsOptions {
  maxDepth?: number;
  /** Includes the root. Default 1000, maximum 10000. */
  maxNodes?: number;
  pageLimit?: number;
}

export interface DescendantEventsOptions {
  source: CatalogSource;
  dbPath?: string;
  /** Events read per session, not a total for the iteration. */
  limit?: number;
  maxDepth?: number;
  /** Includes the root. Default 1000, maximum 10000. */
  maxNodes?: number;
  /** Defaults to true. */
  includeRoot?: boolean;
}

export type JsonValue =
  | string
  | number
  | boolean
  | null
  | JsonValue[]
  | { [key: string]: JsonValue };

export interface SessionToolCall {
  id: number;
  source: Source;
  sessionId: string;
  messageId: string | null;
  toolUseId: string;
  name: string;
  target: string | null;
  /** Parsed provider arguments, or null when absent or unparseable. */
  args: JsonValue | null;
  /** The stored argument string exactly as indexed, parseable or not. */
  argsJson: string | null;
  isError: boolean | null;
  tsMs: number | null;
}

export interface SessionFileEdit {
  id: number;
  source: Source;
  sessionId: string;
  messageId: string | null;
  toolUseId: string;
  filePath: string;
  toolName: string | null;
  linesAdded: number | null;
  linesRemoved: number | null;
  /** Parsed provider patch, or null when absent or unparseable. */
  structuredPatch: JsonValue | null;
  /** The stored patch string exactly as indexed, parseable or not. */
  structuredPatchJson: string | null;
  userModified: boolean | null;
  tsMs: number | null;
  gitBranch: string | null;
  cwd: string | null;
}

/**
 * Continuation for tool call and file edit pages. `tsMs` is nullable because
 * both records may be indexed without a timestamp and are ordered last.
 */
export interface EvidenceCursor {
  tsMs: number | null;
  id: number;
}

/**
 * A cursor on the way back in. An emitted cursor is always accepted, and so is
 * one whose `tsMs` was dropped by a transport that omits nulls: absent and
 * `null` both mean "already inside the undated tail".
 */
export interface EvidenceCursorInput {
  tsMs?: number | null;
  id: number;
}

export interface EvidencePageOptions {
  dbPath?: string;
  limit?: number;
  after?: EvidenceCursorInput;
}

export interface SessionToolCallsPage {
  contractVersion: number;
  source: Source;
  sessionId: string;
  toolCalls: SessionToolCall[];
  nextCursor: EvidenceCursor | null;
}

export interface SessionFileEditsPage {
  contractVersion: number;
  source: Source;
  sessionId: string;
  fileEdits: SessionFileEdit[];
  nextCursor: EvidenceCursor | null;
}

/**
 * One record a provider wrote about a session that the normalized event model
 * cannot carry: a compaction or summary boundary, a provider `system` row, a
 * non-text content block, an agent lifecycle event. A marker is deliberately
 * not an event — it has no role, and its `tsMs` is nullable because a
 * provider may record that something happened without recording when.
 */
export interface SessionMarker {
  id: number;
  source: Source;
  sessionId: string;
  /** Deterministic per record, so a re-parse updates the row in place. */
  markerUid: string;
  tsMs: number | null;
  messageId: string | null;
  parentId: string | null;
  turnId: string | null;
  /**
   * Classified vocabulary (`compaction_boundary`, `summary`,
   * `subagent_notification`, ...). A record type no classifier knows is
   * `unknown`, with the provider-native type kept verbatim in `subkind`.
   */
  kind: string;
  subkind: string | null;
  /** The provider's own readable text for this marker, when it wrote one. */
  text: string | null;
  /**
   * Parsed bounded payload projection, or null when absent or unparseable.
   * For a Codex `usage_snapshot`, the provider's `info` object -- bounded like
   * every payload (strings at 128 characters, containers at 32 entries,
   * numbers, and so every counter, never altered) -- expanded from the compact
   * form `payloadJson` stores.
   */
  payload: JsonValue | null;
  /** The stored payload string exactly as indexed, parseable or not. */
  payloadJson: string | null;
}

/** Markers page on the evidence keyset: `(tsMs IS NULL, tsMs, id)`. */
export interface SessionMarkersPage {
  contractVersion: number;
  source: Source;
  sessionId: string;
  markers: SessionMarker[];
  nextCursor: EvidenceCursor | null;
}

/**
 * The tables the change feed reports, by wire name — the `ChangeKind`
 * vocabulary of the Rust `SessionStore::changes_since`, and the `kind` a local
 * export's records carry.
 */
export const CHANGE_KINDS = Object.freeze([
  'session',
  'session_event',
  'tool_call',
  'file_edit',
  'session_marker',
  'relationship',
  'history',
  'presence',
  'commit_link',
  'source_observation',
  'observation_evidence',
] as const);
export type ChangeKind = (typeof CHANGE_KINDS)[number];

/**
 * A change-feed position. `epoch` is the issuing store's identity as 16 hex
 * digits (a random 64-bit value, which a number cannot hold exactly); a
 * watermark from another database is refused with `WATERMARK_AHEAD_OF_STORE`.
 */
export interface Watermark {
  epoch: string;
  revision: number;
}

/** One row write or delete, in `(revision, kind, recordKey)` order. */
export interface FeedChange {
  kind: ChangeKind;
  /** Null for a source this build does not know; `sourceName` still names it. */
  source: Source | null;
  sourceName: string;
  /** The parent for a relationship, empty for a prompt with no session. */
  sessionId: string;
  recordKey: string;
  /** The kind's wire name, then the table's uniqueness columns as stored. */
  key: unknown[];
  revision: number;
  op: 'upsert' | 'delete';
  /** Every stored column but `revision`, in table order; null on a delete. */
  columns: Record<string, unknown> | null;
}

/** One bounded page of the change feed. */
export interface ChangesPage {
  changes: FeedChange[];
  /** Where the next page starts; commit it to acknowledge this page. */
  position: Watermark;
  /** The store head this page was bounded to. */
  head: Watermark;
  /** Nothing at or below `head` is left after `position`. */
  done: boolean;
  /** The named cursor the page was read for, if any. */
  consumer: string | null;
}

export interface ChangesPageOptions {
  dbPath?: string;
  /**
   * `'start'` replays everything, `'consumer'` resumes the named cursor, a
   * watermark resumes a position the caller kept. Defaults to `'consumer'`
   * when `consumer` is set, else `'start'`.
   */
  from?: 'start' | 'consumer' | Watermark;
  /** A named cursor kept inside the store; it moves only on `commitChanges`. */
  consumer?: string;
  /** Which kinds to report; every kind when omitted. A named cursor is bound to its kind set. */
  kinds?: readonly ChangeKind[];
  /** Restrict to one session. A one-shot read: it cannot name a consumer. */
  session?: { source: string; sessionId: string };
  /** Changes per page, 1..10000. */
  limit?: number;
}

export interface CommitChangesOptions {
  dbPath?: string;
  /** The kind set the cursor is bound to; must match the pages it acknowledges. */
  kinds?: readonly ChangeKind[];
}

/** A named cursor as stored after a commit. */
export interface CommittedCursor {
  consumer: string;
  /** Never behind the committed position: a stale commit leaves the cursor where it was. */
  cursor: Watermark;
}

/**
 * What one provider's local parser can record, answered from RelayHistory's
 * own capability tables rather than from any database — so it is correct
 * before a first sync and for a database that does not exist yet.
 *
 * `evidenceKinds` is the `coverage` a hydration of this source reports;
 * `fullCoverage` is whether that hydration can ever say `full`.
 * `relationships` is the same table `getSessionRelationships` returns as
 * `capabilities`.
 */
export interface SourceCapabilities {
  /** The contract whose `EvidenceKind` vocabulary `evidenceKinds` uses. */
  hydrationContractVersion: number;
  /** The contract `relationships` is spelled in. */
  relationshipContractVersion: number;
  source: CatalogSource;
  evidenceKinds: EvidenceKind[];
  /** The `FULL_SESSION_KINDS` the parser does not produce, in canonical order. */
  missingEvidenceKinds: EvidenceKind[];
  fullCoverage: boolean;
  relationships: RelationshipCapabilities;
}

/** How a source accounts for the usage one stored record stands for. */
export type UsageAccounting =
  | 'per-request'
  | 'per-message'
  | 'cumulative-delta'
  | 'context-proxy'
  /** A session summary spanning more than one accounting mode. */
  | 'mixed';

/**
 * Where a request's grouping key came from.
 *
 * `request-id` and `provider-message-id` are identities the provider gave the
 * API call. `request-span` is one the provider implied rather than named: a
 * source that reports a cumulative usage snapshot after each call ends a
 * request with every snapshot, so the span between two of them is one call.
 * `record-id` is not an API identity at all: it is the stored event's own id,
 * and for a source that writes one call as several records a key built from it
 * can be finer than one row per request.
 */
export type RequestKeySource =
  | 'request-id'
  | 'provider-message-id'
  | 'request-span'
  | 'record-id';

/** Why a request's usage is absent, or narrower than it looks. */
export type UsageDiagnostic =
  | 'ambiguous-usage-copies'
  | 'unnormalizable-usage'
  | 'ambiguous-model'
  | 'ambiguous-provider'
  /** No provider request identity was captured, so rows may be per record. */
  | 'unresolved-request-identity'
  /** Only some contributing requests reported the cache-write TTL split. */
  | 'partial-cache-write-split'
  /** Only some contributing requests carried a cost. */
  | 'partial-reported-cost'
  /** A count exceeded `Number.MAX_SAFE_INTEGER` and was not rounded to fit. */
  | 'count-not-representable';

/**
 * Usage in provider-neutral terms. `inputTokens` always excludes cache reads,
 * whatever the provider's own convention was.
 *
 * A `null` count means the provider did not report it, which is a different
 * fact from a reported zero — the `has*` flags are what tell them apart.
 * `providerTotalTokens` is what the provider wrote and is never recomputed
 * from the parts, and `reportedCostUsd` appears only when the source data
 * carried a cost. Nothing here is priced or estimated.
 */
export interface NormalizedUsage {
  inputTokens: number;
  outputTokens: number;
  reasoningTokens: number | null;
  cacheReadTokens: number;
  /** Total cache-write tokens across every TTL bucket. */
  cacheWriteTokens: number;
  /** Claude's `cache_creation.ephemeral_5m_input_tokens`, when split. */
  cacheWrite5mTokens: number | null;
  /** Claude's `cache_creation.ephemeral_1h_input_tokens`, when split. */
  cacheWrite1hTokens: number | null;
  providerTotalTokens: number | null;
  reportedCostUsd: number | null;
  accounting: UsageAccounting;
  // Every count above is a safe integer. A value JavaScript cannot represent
  // exactly is refused at the native boundary — reported as
  // `count-not-representable` with the usage absent — rather than rounded
  // into something that looks like a measurement.
  hasInputTokens: boolean;
  hasOutputTokens: boolean;
  hasReasoningTokens: boolean;
  hasCacheReadTokens: boolean;
  hasCacheWriteTokens: boolean;
}

/** One model request, with its usage normalized. */
export interface SessionRequest {
  id: number;
  source: Source;
  sessionId: string;
  /** The provider request id when the store has one, else the message id. */
  requestKey: string;
  requestKeySource: RequestKeySource;
  /**
   * Every event message id this request collapsed. More than one means the
   * provider split the request across records — Claude's per-content-block
   * layout.
   */
  messageIds: string[];
  model: string | null;
  /** The provider behind the model, when a source records one. Never inferred. */
  provider: string | null;
  firstTsMs: number;
  lastTsMs: number;
  /** Null when the request carried no usage evidence, or none that could be trusted. */
  usage: NormalizedUsage | null;
  /** The stable normalization error code when usage could not be read. */
  usageError: string | null;
  toolUseIds: string[];
  hasThinking: boolean;
  /** How many session event rows this one request collapsed. */
  eventCount: number;
  diagnostics: UsageDiagnostic[];
}

/**
 * Continuation for a request page. Requests inside one session routinely
 * share a timestamp, so `id` is part of the cursor.
 */
export interface RequestCursor {
  tsMs: number;
  id: number;
}

export interface RequestPageOptions {
  dbPath?: string;
  limit?: number;
  after?: RequestCursor;
}

export interface SessionRequestsPage {
  contractVersion: number;
  source: Source;
  sessionId: string;
  requests: SessionRequest[];
  nextCursor: RequestCursor | null;
}

export interface SessionUsageOptions {
  dbPath?: string;
}

/**
 * One session's usage rollup.
 *
 * `usage` is null whenever the totals are not established — no request
 * carried usage, every request's usage was rejected, the totals overflowed,
 * or the requests are not known to be one per API call. It is never zeroed,
 * because zero is a claim.
 *
 * The summary itself is still returned in all of those cases, with the
 * request counts, models, timestamps and `diagnostics` intact: a session
 * whose usage is unreadable and a session that does not exist are different
 * answers, and only the second one is nothing.
 */
export interface SessionUsage {
  contractVersion: number;
  source: Source;
  sessionId: string;
  usage: NormalizedUsage | null;
  /** Requests that contributed to `usage`. */
  requestCount: number;
  /** Requests seen, including ones with no usage. */
  totalRequestCount: number;
  /** Every accounting mode present; more than one means the totals mix units. */
  accounting: UsageAccounting[];
  models: string[];
  firstTsMs: number | null;
  lastTsMs: number | null;
  /** Everything that kept a request out of the totals, or narrows them. */
  diagnostics: UsageDiagnostic[];
  /** The totals exceeded what can be represented and must not be used. */
  overflowed: boolean;
}

/**
 * One block inside a user turn. `approxTokens` is deliberately absent: every
 * estimate available here is a bytes-per-token heuristic, and a heuristic
 * served alongside measured values is indistinguishable from one at the call
 * site. Bring a tokenizer and apply it to `byteLen`.
 */
export interface SessionUserTurnBlock {
  kind: 'text' | 'tool_result';
  toolUseId: string | null;
  /** Measured payload bytes when recorded, else the stored text's UTF-8 length. */
  byteLen: number;
  /**
   * Whether the result is known not to have succeeded. `true` for a
   * `resultStatus` of `errored` or `cancelled` — both terminal, both stated
   * by the provider — and `false` for `completed`.
   *
   * `null` means the outcome is not known *yet* (`running`, `unknown`, or a
   * row indexed before the status existed). It does not mean "not an error",
   * so a consumer that treats it as a success is reading a missing fact as a
   * measured one. Read `resultStatus` from the event to tell a cancellation
   * from a failure.
   */
  isError: boolean | null;
}

/** One user-side message and the ordered blocks it carried. */
export interface SessionUserTurn {
  /** Row id of the turn's first event; the cursor's tiebreaker. */
  id: number;
  source: Source;
  sessionId: string;
  messageId: string | null;
  /**
   * The nearest messages recorded either side of this turn, whichever side of
   * the conversation each came from — normally the assistant message the human
   * answered, and the one their prompt drew. `null` only when the session
   * recorded no named message on that side. An event the provider left
   * unnamed is passed over rather than nulling the field: it is not a message
   * you could reference, while the named message behind it still borders this
   * turn. A later block of this same turn is never its own neighbour.
   */
  precedingMessageId: string | null;
  followingMessageId: string | null;
  tsMs: number;
  blocks: SessionUserTurnBlock[];
}

export interface UserTurnsPageOptions {
  dbPath?: string;
  limit?: number;
  after?: EventCursor;
}

export interface SessionUserTurnsPage {
  contractVersion: number;
  source: Source;
  sessionId: string;
  userTurns: SessionUserTurn[];
  nextCursor: EventCursor | null;
}

export interface Stats {
  scope: SessionScope;
  total: number;
  bySource: Partial<Record<Source, number>>;
  byProject: Array<{ project: string; count: number }>;
  /**
   * Which key `byProject` is bucketed by. `project_key` merges two checkouts
   * of one repository; `cwd` is the historical per-directory grouping. Read
   * it — the same database gives different counts under each.
   */
  groupedBy: ProjectGrouping;
  firstTimestampMs: number | null;
  lastTimestampMs: number | null;
}

export type ProjectGrouping = 'project_key' | 'cwd';

export interface StatsOptions {
  dbPath?: string;
  scope?: SessionScope;
  tag?: string;
  /** Bucket `byProject` by working directory instead of project key. */
  byCwd?: boolean;
}
export interface SyncOptions extends SourceConnectorOptions {
  dbPath?: string;
  scope?: SessionScope;
}
export interface SyncResult {
  databasePath: string;
  scope: SessionScope;
  completed: boolean;
  diagnostics?: DiscoveryDiagnostic[];
}
