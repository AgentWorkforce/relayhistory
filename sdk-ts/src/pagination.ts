import {
  type Source,
  InvalidArgumentError,
  NativeContractMismatchError,
} from './sdk-common.js';
import type {
  SessionEvent,
  EventCursor,
  EventsPageOptions,
  SessionTreeNode,
  RelationshipCursor,
  SessionDescendantsOptions,
  DescendantEventsOptions,
  SessionToolCall,
  SessionFileEdit,
  EvidenceCursor,
  EvidencePageOptions,
  SessionRequest,
  RequestCursor,
  RequestPageOptions,
  UserTurnsPageOptions,
  SessionUserTurn,
  SessionMarker,
  FeedChange,
  ChangesPageOptions,
} from './contracts.js';
import {
  DEFAULT_TREE_MAX_DEPTH,
  MAX_TREE_MAX_DEPTH,
  DEFAULT_TREE_MAX_NODES,
  MAX_TREE_MAX_NODES,
  validateSessionRef,
} from './normalization.js';
import {
  getSessionEventsPage,
  getSessionToolCallsPage,
  getSessionFileEditsPage,
  getSessionRequestsPage,
  getSessionUserTurnsPage,
  getSessionMarkersPage,
  getChangesPage,
  commitChanges,
  getSessionChildrenPage,
} from './operations.js';

/**
 * Shared cursor-pagination primitive. Walks pages until `nextCursor` is null
 * or undefined, rejecting repeated cursors so a broken backend can never trap
 * a caller in an infinite loop.
 */
async function* paginateCursor<TItem, TCursor, TPage extends { nextCursor: TCursor | null }>(
  fetchPage: (after: TCursor | undefined) => Promise<TPage>,
  extractItems: (page: TPage) => readonly TItem[],
): AsyncGenerator<TItem> {
  let after: TCursor | undefined;
  let lastCursorKey: string | undefined;
  do {
    const page = await fetchPage(after);
    for (const item of extractItems(page)) yield item;
    after = page.nextCursor ?? undefined;
    if (after !== undefined) {
      const cursorKey = JSON.stringify(after);
      if (cursorKey === lastCursorKey) {
        throw new NativeContractMismatchError(
          'Pagination cursor did not advance across consecutive pages',
          'NATIVE_CONTRACT_MISMATCH',
        );
      }
      lastCursorKey = cursorKey;
    }
  } while (after !== undefined);
}

/** Materialize an async iterable into an array. */
async function collectAsync<T>(iterable: AsyncIterable<T>): Promise<T[]> {
  const items: T[] = [];
  for await (const item of iterable) items.push(item);
  return items;
}

export function sessionEvents(
  sessionId: string,
  options: Omit<EventsPageOptions, 'after'> = {},
): AsyncGenerator<SessionEvent> {
  return paginateCursor<SessionEvent, EventCursor, Awaited<ReturnType<typeof getSessionEventsPage>>>(
    (after) => getSessionEventsPage(sessionId, { ...options, after }),
    (page) => page.events,
  );
}

export function getSessionEvents(
  sessionId: string,
  options: Omit<EventsPageOptions, 'after'> = {},
): Promise<SessionEvent[]> {
  return collectAsync(sessionEvents(sessionId, options));
}

export function sessionUserTurns(
  source: Source,
  sessionId: string,
  options: Omit<UserTurnsPageOptions, 'after'> = {},
): AsyncGenerator<SessionUserTurn> {
  return paginateCursor<SessionUserTurn, EventCursor, Awaited<ReturnType<typeof getSessionUserTurnsPage>>>(
    (after) => getSessionUserTurnsPage(source, sessionId, { ...options, after }),
    (page) => page.userTurns,
  );
}

export function getSessionUserTurns(
  source: Source,
  sessionId: string,
  options: Omit<UserTurnsPageOptions, 'after'> = {},
): Promise<SessionUserTurn[]> {
  return collectAsync(sessionUserTurns(source, sessionId, options));
}

export function sessionToolCalls(
  source: Source,
  sessionId: string,
  options: Omit<EvidencePageOptions, 'after'> = {},
): AsyncGenerator<SessionToolCall> {
  return paginateCursor<SessionToolCall, EvidenceCursor, Awaited<ReturnType<typeof getSessionToolCallsPage>>>(
    (after) => getSessionToolCallsPage(source, sessionId, { ...options, after }),
    (page) => page.toolCalls,
  );
}

export function getSessionToolCalls(
  source: Source,
  sessionId: string,
  options: Omit<EvidencePageOptions, 'after'> = {},
): Promise<SessionToolCall[]> {
  return collectAsync(sessionToolCalls(source, sessionId, options));
}

/**
 * Lazily walks a session's model requests, oldest first, one bounded page at
 * a time.
 */
export function sessionRequests(
  source: Source,
  sessionId: string,
  options: Omit<RequestPageOptions, 'after'> = {},
): AsyncGenerator<SessionRequest> {
  return paginateCursor<SessionRequest, RequestCursor, Awaited<ReturnType<typeof getSessionRequestsPage>>>(
    (after) => getSessionRequestsPage(source, sessionId, { ...options, after }),
    (page) => page.requests,
  );
}

export function getSessionRequests(
  source: Source,
  sessionId: string,
  options: Omit<RequestPageOptions, 'after'> = {},
): Promise<SessionRequest[]> {
  return collectAsync(sessionRequests(source, sessionId, options));
}

/**
 * Lazily walks a session's descendants breadth-first over the paged children
 * primitive, with a bounded node queue instead of materializing a large tree.
 * Unlinked evidence has no traversable identity and is skipped; use
 * `getSessionTree` when you need it.
 */
export async function* sessionDescendants(
  options: SessionDescendantsOptions,
): AsyncGenerator<SessionTreeNode> {
  validateSessionRef(options, 'sessionDescendants');
  const maxDepth = Math.min(
    Math.max(Math.trunc(options.maxDepth ?? DEFAULT_TREE_MAX_DEPTH), 1),
    MAX_TREE_MAX_DEPTH,
  );
  const requestedMaxNodes = options.maxNodes ?? DEFAULT_TREE_MAX_NODES;
  if (!Number.isFinite(requestedMaxNodes)) {
    throw new InvalidArgumentError('maxNodes must be a finite number', 'INVALID_ARGUMENT');
  }
  const maxNodes = Math.min(Math.max(Math.trunc(requestedMaxNodes), 1), MAX_TREE_MAX_NODES);
  const request = { source: options.source, dbPath: options.dbPath };
  const visited = new Set<string>([options.sessionId]);
  // Each walked session's parent, so a repeated edge can be told apart: back
  // into this branch's own ancestry it is a cycle, anywhere else it is a
  // diamond, which leaves nothing unexplored. `getSessionTree` draws the same
  // line, and the two must not disagree about what `truncated` means.
  const parentOf = new Map<string, string | null>([[options.sessionId, null]]);
  const isAncestor = (from: string, candidate: string): boolean => {
    let current: string | null | undefined = from;
    while (current !== null && current !== undefined) {
      if (current === candidate) return true;
      current = parentOf.get(current) ?? null;
    }
    return false;
  };
  let frontier: SessionTreeNode[] = [
    {
      source: options.source,
      sessionId: options.sessionId,
      depth: 0,
      parentSessionId: null,
      relationship: null,
      childCount: 0,
      hasEvents: false,
      truncated: false,
    },
  ];
  while (frontier.length > 0) {
    const next: SessionTreeNode[] = [];
    for (const node of frontier) {
      const expand = node.depth < maxDepth;
      let after: RelationshipCursor | undefined;
      let lastChildCursorKey: string | undefined;
      do {
        const page = await getSessionChildrenPage({
          ...request,
          sessionId: node.sessionId,
          limit: options.pageLimit,
          after,
        });
        for (const edge of page.children) {
          if (edge.identityStatus !== 'observed' || edge.childSessionId === null) continue;
          node.childCount += 1;
          if (!expand || isAncestor(node.sessionId, edge.childSessionId)) {
            node.truncated = true;
            continue;
          }
          if (visited.has(edge.childSessionId)) continue;
          if (visited.size >= maxNodes) {
            node.truncated = true;
            continue;
          }
          visited.add(edge.childSessionId);
          parentOf.set(edge.childSessionId, node.sessionId);
          next.push({
            source: edge.source,
            sessionId: edge.childSessionId,
            depth: node.depth + 1,
            parentSessionId: node.sessionId,
            relationship: edge,
            childCount: 0,
            hasEvents: edge.childHasEvents,
            truncated: false,
          });
        }
        after = page.nextCursor ?? undefined;
        if (after !== undefined) {
          const cursorKey = JSON.stringify(after);
          if (cursorKey === lastChildCursorKey) {
            throw new NativeContractMismatchError(
              'Children pagination cursor did not advance across consecutive pages',
              'NATIVE_CONTRACT_MISMATCH',
            );
          }
          lastChildCursorKey = cursorKey;
        }
      } while (after);
      if (node.depth > 0) yield node;
    }
    frontier = next;
  }
}

/**
 * The root session's events followed by each descendant's events, in
 * descendant traversal order. Every yielded event keeps the `sessionId` of the
 * session that actually produced it: a child's event is never rewritten as a
 * parent's.
 */
export async function* sessionEventsIncludingDescendants(
  options: DescendantEventsOptions & { sessionId: string },
): AsyncGenerator<SessionEvent> {
  validateSessionRef(options, 'sessionEventsIncludingDescendants');
  const events = { dbPath: options.dbPath, source: options.source, limit: options.limit };
  if (options.includeRoot !== false) {
    yield* sessionEvents(options.sessionId, events);
  }
  for await (const node of sessionDescendants({
    source: options.source,
    sessionId: options.sessionId,
    dbPath: options.dbPath,
    maxDepth: options.maxDepth,
    maxNodes: options.maxNodes,
  })) {
    if (!node.hasEvents) continue;
    yield* sessionEvents(node.sessionId, events);
  }
}

/**
 * Lazily walks a session's markers, oldest first, one bounded page at a time.
 * Undated markers arrive last.
 */
export function sessionMarkers(
  source: Source,
  sessionId: string,
  options: Omit<EvidencePageOptions, 'after'> = {},
): AsyncGenerator<SessionMarker> {
  return paginateCursor<SessionMarker, EvidenceCursor, Awaited<ReturnType<typeof getSessionMarkersPage>>>(
    (after) => getSessionMarkersPage(source, sessionId, { ...options, after }),
    (page) => page.markers,
  );
}

export function getSessionMarkers(
  source: Source,
  sessionId: string,
  options: Omit<EvidencePageOptions, 'after'> = {},
): Promise<SessionMarker[]> {
  return collectAsync(sessionMarkers(source, sessionId, options));
}

export function sessionFileEdits(
  source: Source,
  sessionId: string,
  options: Omit<EvidencePageOptions, 'after'> = {},
): AsyncGenerator<SessionFileEdit> {
  return paginateCursor<SessionFileEdit, EvidenceCursor, Awaited<ReturnType<typeof getSessionFileEditsPage>>>(
    (after) => getSessionFileEditsPage(source, sessionId, { ...options, after }),
    (page) => page.fileEdits,
  );
}

export function getSessionFileEdits(
  source: Source,
  sessionId: string,
  options: Omit<EvidencePageOptions, 'after'> = {},
): Promise<SessionFileEdit[]> {
  return collectAsync(sessionFileEdits(source, sessionId, options));
}

export interface ChangesSinceOptions extends ChangesPageOptions {
  /**
   * With `consumer`: commit each page's position once the loop has consumed
   * every change of that page, so a consumer that throws mid-page resumes at
   * that page. Off by default; call `commitChanges` yourself to acknowledge
   * only what you have durably applied.
   */
  commit?: boolean;
}

/**
 * Lazily drains the change feed one bounded page at a time until it is
 * exhausted up to the head each page was bounded to. See `getChangesPage`.
 */
export async function* changesSince(options: ChangesSinceOptions = {}): AsyncGenerator<FeedChange> {
  const { commit = false, ...pageOptions } = options;
  if (commit && !pageOptions.consumer) {
    throw new InvalidArgumentError('changesSince: commit needs consumer to name the cursor', 'INVALID_ARGUMENT');
  }
  let from = pageOptions.from;
  let lastPositionKey: string | undefined;
  for (;;) {
    const page = await getChangesPage({ ...pageOptions, from });
    for (const change of page.changes) yield change;
    if (commit && pageOptions.consumer && page.changes.length > 0) {
      await commitChanges(pageOptions.consumer, page.position, { dbPath: pageOptions.dbPath, kinds: pageOptions.kinds });
    }
    if (page.done) return;
    const positionKey = JSON.stringify(page.position);
    if (positionKey === lastPositionKey) {
      throw new NativeContractMismatchError(
        'Change feed position did not advance across consecutive non-terminal pages',
        'NATIVE_CONTRACT_MISMATCH',
      );
    }
    lastPositionKey = positionKey;
    from = page.position;
  }
}
