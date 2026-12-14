/** Dependency-free MCP server wiring; callers supply the MCP SDK and Zod runtime. */
import { readFileSync } from 'node:fs';
import type { McpServer as McpServerClass } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { StdioServerTransport as StdioServerTransportClass } from '@modelcontextprotocol/sdk/server/stdio.js';
import type { z as ZodNamespace } from 'zod';
import {
  discoverSessions, getSession, getSessionEventsPage, getSessionFileEditsPage,
  getSessionMarkersPage, getSessionRelationships, getSessionRequestsPage, getSessionToolCallsPage,
  getSessionTree, getSessionUsage, getSourceCapabilities, hydrateSession,
  listSessionCatalogPage, recent, searchPage, stats, sync, createHandoff, resumeHandoff,
  CATALOG_SOURCES, MAX_HANDOFF_INTENT_CHARS, SOURCES,
} from './index.js';
import type { CatalogSource, HistoryCursor, HistoryPluginRegistry } from './index.js';
import { loadHistoryApplicationConfig } from './delivery-cli.js';
import { joinRelay, leaveRelay, listRelayAgents, relayStatus } from './relay-agents.js';

export interface McpRuntime {
  McpServer: typeof McpServerClass;
  StdioServerTransport: typeof StdioServerTransportClass;
  z: typeof ZodNamespace;
}

const { version } = JSON.parse(
  readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
) as { version: string };

const READ = { readOnlyHint: true, idempotentHint: true, openWorldHint: false } as const;
// Acquisition can reach provider services when a remote scope is requested
// (claude.ai/code web sessions, Codex cloud tasks), so it is open-world.
const ACQUIRE = { readOnlyHint: false, idempotentHint: true, openWorldHint: true } as const;
const LOCAL_ACQUIRE = { readOnlyHint: false, idempotentHint: true, openWorldHint: false } as const;
// Transport is local, but joining and leaving change externally visible Relay
// presence, so approval-aware MCP hosts must treat them as open-world.
const RELAY_MUTATION = { readOnlyHint: false, idempotentHint: true, openWorldHint: true } as const;

function result(value: unknown, format: 'compact' | 'pretty') {
  return { content: [{ type: 'text' as const, text: JSON.stringify(value, null, format === 'compact' ? undefined : 2) }] };
}

async function call(operation: () => Promise<unknown>, format: 'compact' | 'pretty' = 'pretty') {
  try { return result(await operation(), format); }
  catch (error) {
    const value = error as { code?: string; message?: string };
    return { content: [{ type: 'text' as const, text: `${value.code ?? 'ERROR'}: ${value.message ?? String(error)}` }], isError: true };
  }
}

export async function startMcpServer({ McpServer, StdioServerTransport, z }: McpRuntime): Promise<void> {
  const SOURCE = z.enum(SOURCES);
  const CATALOG_SOURCE = z.enum(
    CATALOG_SOURCES as [CatalogSource, ...CatalogSource[]],
  );
  const SESSION_SCOPE = z.enum(['local', 'remote', 'all']);
  const SINCE_MS = z.number().int().optional().describe('Inclusive lower bound on timestampMs.');
  const UNTIL_MS = z.number().int().optional().describe('Inclusive upper bound on timestampMs.');
  const HISTORY_AFTER = z.object({
    timestampMs: z.number().int(), id: z.number().int(), matchSource: z.string().optional()
      .describe('history or session_event; any other value is rejected by the shared cursor validation.'),
  }).optional().describe('Continue strictly after this row: the last row\'s timestampMs, id and (for search) matchSource.')
    // The schema leaves matchSource open so an unknown value reaches the native
    // cursor validation and fails with its INVALID_ARGUMENT, as on every other
    // surface, instead of a schema error.
    .transform((after) => after as HistoryCursor | undefined);
  const SOURCE_CONNECTORS = z.array(z.string().min(1)).optional().describe('Explicit configured source-plugin IDs; [] disables remote acquisition.');

  let configuredSources: HistoryPluginRegistry | undefined;
  const server = new McpServer(
    { name: 'ai-hist', version },
    { capabilities: { tools: {} } },
  );

  server.registerTool('search_history', {
    description: 'Full-text search of already-indexed user prompts and session events (assistant text, tool calls and results), '
    + 'newest first; the same contract as `ai-hist search`. By default each word is matched as a literal token and all '
    + 'must match; a leading - excludes a word. A query containing AND, OR, NOT, a trailing * or a "quoted phrase" is '
    + 'passed to SQLite FTS5 as written, and raw_fts: true always does so. Each match carries matchSource '
    + '(history or session_event), role and kind; id is unique only within matchSource. Matches are grouped: an '
    + 'assistant or tool row that repeats a prompt verbatim collapses into that prompt as an '
    + 'echo, counted by groupSize/echoCount under the primary\'s groupId. Use snippet_only for match-centered '
    + 'snippets with an empty prompt. To read full text, use source and eventRef.sessionId with get_session_events '
    + '(session_event) or get_session (history), matching eventRef.id. An explicit max_content_chars also '
    + 'suppresses longer prompts. If the first row exceeds max_total_content_chars, only a fitting snippet and '
    + 'metadata are returned with truncated: true. Only metadata can exceed the budget. '
    + 'The result is an envelope {matches, nextCursor, truncated, '
    + 'totalContentCharsUsed}; nextCursor is a search position only: pass it back unchanged as after to continue.',
    inputSchema: z.strictObject({
      query: z.string(), source: SOURCE.optional(), project: z.string().optional(), tag: z.string().optional(),
      scope: SESSION_SCOPE.optional().default('local'),
      role: z.enum(['all', 'user', 'assistant', 'prompt']).optional().default('all')
        .describe('all: prompts and every event; user: prompts and user events; assistant: assistant events; prompt: prompts only.'),
      raw_fts: z.boolean().optional().default(false)
        .describe('Pass the query to SQLite FTS5 verbatim; a malformed expression is an error.'),
      before_ms: z.number().int().optional().describe('Deprecated: exclusive, so it skips rows tied on the timestamp. Use after.'),
      since_ms: SINCE_MS, until_ms: UNTIL_MS, after: HISTORY_AFTER,
      limit: z.number().int().min(1).max(1000).optional().default(20),
      session_id: z.string().min(1).optional().describe('Restrict to one session id.'),
      kinds: z.array(z.enum(['history', 'text', 'thinking', 'tool_use', 'tool_result'])).optional()
        .describe('Restrict to these kinds; history names prompt rows.'),
      origin: z.enum(['human', 'peer', 'system', 'synthetic', 'unknown']).optional()
        .describe('Restrict to one origin, derived from the stored row.'),
      snippet_only: z.boolean().optional().describe('Return text only in snippet, with an empty prompt and an eventRef.'),
      max_content_chars: z.number().int().min(40).max(2000).optional()
        .describe('Snippet window in codepoints (default 320). An explicit limit suppresses longer prompts.'),
      max_total_content_chars: z.number().int().min(500).max(200000).optional()
        .describe('Compact JSON character budget including the page envelope (default 20000).'),
    }),
    annotations: READ,
  }, ({ query, source, project, tag, scope, role, raw_fts, before_ms, since_ms, until_ms, after, limit, session_id, kinds, origin, snippet_only, max_content_chars, max_total_content_chars }) => call(() => searchPage(query, {
    source, project, tag, scope, role, rawFts: raw_fts, beforeMs: before_ms, sinceMs: since_ms, untilMs: until_ms, after, limit,
    sessionId: session_id, kinds, origin, snippetOnly: snippet_only,
    maxContentChars: max_content_chars, maxTotalContentChars: max_total_content_chars,
  }), 'compact'));

  server.tool('recent_history', 'List recent already-indexed prompts, newest first by (timestampMs, id). '
    + 'To page, pass the last row\'s timestampMs and id as after.', {
    source: SOURCE.optional(), project: z.string().optional(), tag: z.string().optional(),
    scope: SESSION_SCOPE.optional().default('local'),
    n: z.number().int().min(1).max(1000).optional().default(20),
    before_ms: z.number().int().optional().describe('Deprecated: exclusive, so it skips rows tied on the timestamp. Use after.'),
    since_ms: SINCE_MS, until_ms: UNTIL_MS, after: HISTORY_AFTER,
  }, READ, ({ source, project, tag, scope, n, before_ms, since_ms, until_ms, after }) => call(() => recent({
    source, project, tag, scope, limit: n, beforeMs: before_ms, sinceMs: since_ms, untilMs: until_ms, after,
  })));

  server.tool('list_sessions', 'Cache-only indexed session catalog listing. This never discovers or syncs.', {
    sources: z.array(CATALOG_SOURCE).optional(), limit: z.number().int().min(1).max(1000).optional().default(20),
    scope: SESSION_SCOPE.optional().default('local'),
    before_ms: z.number().int().optional(),
    after: z.object({ lastActivityMs: z.number().int().nullable().optional(), source: z.string(), sessionId: z.string() }).optional(),
  }, READ, ({ sources, scope, limit, before_ms, after }) => call(() => listSessionCatalogPage({
    sources, scope, limit, beforeMs: before_ms,
    after: after ? { ...after, lastActivityMs: after.lastActivityMs ?? null } : undefined,
  })));

  server.tool('discover_sessions', 'Explicit shallow provider discovery. Updates only the session catalog.', {
    sources: z.array(CATALOG_SOURCE).optional(), limit: z.number().int().min(1).max(10000).optional(),
    scope: SESSION_SCOPE.optional().default('local'),
    source_connectors: SOURCE_CONNECTORS,
    acquisition_timeout_ms: z.number().int().min(1).max(3600000).optional(),
  }, ACQUIRE, ({ sources, scope, limit, source_connectors, acquisition_timeout_ms }) => call(() => discoverSessions({ sources, scope, limit, sourceConnectors: source_connectors, acquisitionTimeoutMs: acquisition_timeout_ms, plugins: configuredSources })));

  server.tool('hydrate_session',
    'Index one cataloged session as fully as its provider allows, without global sync. '
    + '`capability` is computed from `coverage`, the evidence kinds that provider\'s parser produces: '
    + 'prompt-only providers return `partial` with a HYDRATION_PARTIAL_COVERAGE diagnostic naming what is absent, '
    + 'never `full`.', {
      source: CATALOG_SOURCE,
      session_id: z.string().min(1),
      scope: SESSION_SCOPE.optional().default('local'),
      include_related: z.boolean().optional().default(true),
      source_connectors: SOURCE_CONNECTORS,
      acquisition_timeout_ms: z.number().int().min(1).max(3600000).optional(),
    }, ACQUIRE, ({ source, session_id, scope, include_related, source_connectors, acquisition_timeout_ms }) => call(() => hydrateSession({
      source, sessionId: session_id, scope, includeRelated: include_related, sourceConnectors: source_connectors, acquisitionTimeoutMs: acquisition_timeout_ms, plugins: configuredSources,
    })));

  server.tool('get_session', 'Get indexed prompts for one session.', {
    session_id: z.string(), source: SOURCE.optional(), tag: z.string().optional(),
  }, READ, ({ session_id, source, tag }) => call(() => getSession(session_id, { source, tag })));

  server.tool('get_session_events', 'Get one bounded page of normalized events.', {
    session_id: z.string(), source: SOURCE.optional(), limit: z.number().int().min(1).max(1000).optional().default(200),
    after: z.object({ tsMs: z.number().int(), id: z.number().int() }).optional(),
  }, READ, ({ session_id, source, limit, after }) => call(() => getSessionEventsPage(session_id, { source, limit, after })));

  const RELATIONSHIP_KIND = z.enum(['delegated', 'materialized_local', 'continuation', 'fork', 'resume']);

  server.tool('get_session_relationships',
    'Direct relationships for one session: delegation in both directions (as parent and as child), plus the continuity edges (resume, fork, continuation) that connect it to the conversation it came from.', {
      source: CATALOG_SOURCE,
      session_id: z.string().min(1),
    }, READ, ({ source, session_id }) => call(() => getSessionRelationships({ source, sessionId: session_id })));

  server.tool('get_session_tree',
    'Complete descendant tree for one session, with cycle protection and deterministic ordering. Follows delegation edges by default; pass relationship_kinds to also include resumed, continued, or forked descendants of the root. Child events are not flattened into the parent.', {
      source: CATALOG_SOURCE,
      session_id: z.string().min(1),
      max_depth: z.number().int().min(1).max(64).optional(),
      max_nodes: z.number().int().min(1).max(10000).optional(),
      relationship_kinds: z.array(RELATIONSHIP_KIND).min(1).optional(),
    }, READ, ({ source, session_id, max_depth, max_nodes, relationship_kinds }) => call(() => getSessionTree({
      source, sessionId: session_id, maxDepth: max_depth, maxNodes: max_nodes,
      relationshipKinds: relationship_kinds,
    })));

  const EVIDENCE_CURSOR = z.object({ tsMs: z.number().int().nullable().optional(), id: z.number().int() });

  server.tool('get_session_tool_calls', 'Get one bounded page of recorded tool calls for one session.', {
    source: SOURCE, session_id: z.string().min(1),
    limit: z.number().int().min(1).max(1000).optional().default(200),
    after: EVIDENCE_CURSOR.optional(),
  }, READ, ({ source, session_id, limit, after }) => call(() => getSessionToolCallsPage(source, session_id, { limit, after })));

  server.tool('get_session_file_edits', 'Get one bounded page of recorded file edits for one session.', {
    source: SOURCE, session_id: z.string().min(1),
    limit: z.number().int().min(1).max(1000).optional().default(200),
    after: EVIDENCE_CURSOR.optional(),
  }, READ, ({ source, session_id, limit, after }) => call(() => getSessionFileEditsPage(source, session_id, { limit, after })));

  server.tool('create_handoff', 'Create a Relaycast handoff pointer for the caller\'s current session. Its single intent field is a self-describing resume prompt; send that exact intent as the delivery text and the pointer as metadata kind="handoff". Never inline the transcript.', {
    intent: z.string().min(1).max(MAX_HANDOFF_INTENT_CHARS),
  }, LOCAL_ACQUIRE, ({ intent }) => call(() => createHandoff(intent)));

  server.tool('list_relay_agents', 'List live participants currently on Agent Relay, not session history. Reads only the local Agent Relay desktop socket; it uses no cloud client or credential.', {
    query: z.string().optional(),
    where: z.enum(['this_computer', 'cloud', 'other_desktop']).optional(),
    include_idle: z.boolean().optional().default(false),
  }, READ, ({ query, where, include_idle }) => call(() => listRelayAgents({ query, where, includeIdle: include_idle })));

  server.tool('relay_status', 'Report whether the local session hosting this MCP server is registered and reachable on Agent Relay. Reads only the local Agent Relay desktop socket.', {}, READ, () => call(() => relayStatus()));

  server.tool('join_relay', 'Put the local session hosting this MCP server on Agent Relay so teammates and agents can reach it. Uses only the local Agent Relay desktop socket; optional name and description are public relay metadata.', {
    name: z.string().min(1).optional(),
    description: z.string().optional(),
  }, RELAY_MUTATION, ({ name, description }) => call(() => joinRelay({ name, description })));

  server.tool('leave_relay', 'Remove the local session hosting this MCP server from Agent Relay. Uses only the local Agent Relay desktop socket.', {}, RELAY_MUTATION, () => call(() => leaveRelay()));

  const HANDOFF_CURSOR = z.object({
    prompt: z.object({ timestampMs: z.number().int(), id: z.number().int() }).optional(),
    events: z.object({ tsMs: z.number().int(), id: z.number().int() }).optional(),
    tool_calls: EVIDENCE_CURSOR.optional(),
    file_edits: EVIDENCE_CURSOR.optional(),
  });

  server.tool('resume_handoff', 'Auto-resume a same-workspace handoff in one call: acquire the session and compose prompts, normalized events, tool calls, and file edits. Cross-workspace and cross-organization handoffs are rejected.', {
    source: CATALOG_SOURCE,
    session_id: z.string().min(1),
    limit: z.number().int().min(1).max(1000).optional().default(200),
    cursor: HANDOFF_CURSOR.optional(),
    acquisition_timeout_ms: z.number().int().min(1).max(3600000).optional(),
  }, ACQUIRE, ({ source, session_id, limit, cursor, acquisition_timeout_ms }) => call(async () => {
    const resumed = await resumeHandoff(source, session_id, {
      limit,
      cursor: cursor ? {
        prompt: cursor.prompt,
        events: cursor.events,
        toolCalls: cursor.tool_calls,
        fileEdits: cursor.file_edits,
      } : undefined,
      acquisitionTimeoutMs: acquisition_timeout_ms,
      plugins: configuredSources,
    });
    const next = resumed.next_cursor;
    return {
      ...resumed,
      next_cursor: next ? {
        ...(next.prompt ? { prompt: next.prompt } : {}),
        ...(next.events ? { events: next.events } : {}),
        ...(next.toolCalls ? { tool_calls: next.toolCalls } : {}),
        ...(next.fileEdits ? { file_edits: next.fileEdits } : {}),
      } : null,
    };
  }));

  server.tool('get_session_markers', 'Get one bounded page of a session\'s markers: the records a provider wrote that are not transcript events, such as compaction and summary boundaries, provider system rows, non-text content blocks and agent lifecycle events. `kind` is the classified vocabulary and `subkind` the provider-native type; an unclassified record is kind `unknown`. `payload_json` is a bounded projection, never an image or document\'s bytes. Undated markers page last.', {
    source: SOURCE, session_id: z.string().min(1),
    limit: z.number().int().min(1).max(1000).optional().default(200),
    after: EVIDENCE_CURSOR.optional(),
  }, READ, ({ source, session_id, limit, after }) => call(() => getSessionMarkersPage(source, session_id, { limit, after })));

  server.tool('get_source_capabilities', 'What one provider\'s parser can record, from RelayHistory\'s own capability tables rather than any database: the evidence kinds a hydration of that source covers (and which of the full set it cannot), and what its records establish about delegation. Answers the same before a first sync.', {
    source: CATALOG_SOURCE,
  }, READ, ({ source }) => call(() => getSourceCapabilities(source)));

  const REQUEST_CURSOR = z.object({ tsMs: z.number().int(), id: z.number().int() });

  server.tool('get_session_requests', 'Get one bounded page of a session\'s model requests, with usage normalized. One row per API request: Claude\'s per-content-block copies of message.usage are collapsed, so these can be summed where raw events cannot. Usage is provider-reported; cost appears only when the source data carried one and is never computed.', {
    source: SOURCE, session_id: z.string().min(1),
    limit: z.number().int().min(1).max(1000).optional().default(200),
    after: REQUEST_CURSOR.optional(),
  }, READ, ({ source, session_id, limit, after }) => call(() => getSessionRequestsPage(source, session_id, { limit, after })));

  server.tool('get_session_usage', 'Provider-neutral token usage rollup for one session. Null usage means no usage evidence, never an assumed zero; cost appears only when the source data carried one.', {
    source: SOURCE, session_id: z.string().min(1),
  }, READ, ({ source, session_id }) => call(() => getSessionUsage(source, session_id)));

  server.tool('history_stats', 'Statistics for already-indexed RelayHistory data.', {
    scope: SESSION_SCOPE.optional().default('local'),
    tag: z.string().optional(),
  }, READ, ({ scope, tag }) => call(() => stats({ scope, tag })));

  server.tool('sync', 'Explicit full provider ingestion into RelayHistory.', {
    scope: SESSION_SCOPE.optional().default('local'),
    source_connectors: SOURCE_CONNECTORS,
    acquisition_timeout_ms: z.number().int().min(1).max(3600000).optional(),
  }, ACQUIRE, ({ scope, source_connectors, acquisition_timeout_ms }) => call(() => sync({ scope, sourceConnectors: source_connectors, acquisitionTimeoutMs: acquisition_timeout_ms, plugins: configuredSources })));

  // Only an explicitly named config may load installed modules, and only their
  // source connectors are used. No package scan or implicit enablement at startup.
  if (process.env.AI_HIST_PLUGIN_CONFIG) {
    configuredSources = (await loadHistoryApplicationConfig(process.env.AI_HIST_PLUGIN_CONFIG)).registry;
  }
  await server.connect(new StdioServerTransport());
}
