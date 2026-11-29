import assert from 'node:assert/strict';
import test from 'node:test';
import { catalogSession, sessionLifecycle } from './normalization.js';

const UNKNOWN = {
  archived: null, archivedAtMs: null, pinned: null, hidden: null, parentSessionId: null,
  forkedFromSessionId: null, shared: null, renamed: null, compactionCount: null, reasoningEffort: null,
};

test('a missing lifecycle fact is null, and false stays false', () => {
  assert.deepEqual(sessionLifecycle(undefined), UNKNOWN);
  assert.deepEqual(sessionLifecycle({}), UNKNOWN);
  assert.deepEqual(sessionLifecycle({ archived: false, pinned: true }), {
    ...UNKNOWN, archived: false, pinned: true,
  });
});

test('lifecycle reads the typed camelCase row and the snake_case facade alike', () => {
  const expected = {
    ...UNKNOWN, archived: true, archivedAtMs: 1_800_000_000_000, parentSessionId: 'lead',
    forkedFromSessionId: 'origin', compactionCount: 2, reasoningEffort: 'high',
  };
  assert.deepEqual(sessionLifecycle({
    archived: true, archivedAtMs: 1_800_000_000_000, parentSessionId: 'lead',
    forkedFromSessionId: 'origin', compactionCount: 2, reasoningEffort: 'high',
  }), expected);
  assert.deepEqual(sessionLifecycle({
    archived: true, archived_at_ms: 1_800_000_000_000, parent_session_id: 'lead',
    forked_from_session_id: 'origin', compaction_count: 2, reasoning_effort: 'high',
  }), expected);
});

test('a catalog row from an addon without lifecycle normalizes to all-unknown', () => {
  const row = catalogSession({ source: 'codex', sessionId: 's1', models: [], workspaceRoots: [], locations: [] });
  assert.deepEqual(row.lifecycle, UNKNOWN);
});
