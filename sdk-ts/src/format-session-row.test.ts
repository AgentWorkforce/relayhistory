import assert from 'node:assert/strict';
import test from 'node:test';
import { formatSessionRow, InvalidArgumentError, type CatalogSession } from './index.js';

const session: CatalogSession = {
  source: 'claude', sessionId: 'session-1', cwd: '/work/demo', gitBranch: null,
  firstActivityMs: null, lastActivityMs: 0, firstPrompt: 'Fix the search', lastAssistantText: null, title: null, sessionKind: null, agentName: null,
  lifecycle: {
    archived: null, archivedAtMs: null, pinned: null, hidden: null, parentSessionId: null,
    forkedFromSessionId: null, shared: null, renamed: null, compactionCount: null, reasoningEffort: null,
  },
  models: [], originator: null, agentVersion: null, repoUrl: null, initialCommit: null,
  workspaceRoots: [], rawPath: null, sourceStamp: null, discoveryState: 'shallow', fromCache: true,
  projectKey: 'github.com/AgentWorkforce/relayhistory', projectKeyMethod: 'remote',
  locations: ['local'],
};

test('pretty SDK rows expose source, icon, age, identity, location and prompt', () => {
  assert.equal(formatSessionRow(session, { nowMs: 120_000 }),
    '✦ [claude] 2m ago [local]  session-1  /work/demo  Fix the search');
  assert.match(formatSessionRow(session, { nowMs: 120_000, color: true }), /\x1b\[36m✦ \[claude\]\x1b\[0m/);
  assert.doesNotMatch(formatSessionRow(session), /\x1b/);
});

test('pretty rows handle absent/future dates and untrusted multiline provider text', () => {
  assert.match(formatSessionRow({ ...session, lastActivityMs: null }), /unknown age/);
  assert.match(formatSessionRow({ ...session, lastActivityMs: 2000 }, { nowMs: 1000 }), /just now/);
  const text = formatSessionRow({ ...session, firstPrompt: 'hello\n\x1b[31mthere\tfriend', cwd: '/tmp\nfolder' });
  assert.doesNotMatch(text, /[\x00-\x1f\x7f-\x9f]/);
  assert.match(text, /hello \[31mthere friend/);
  assert.match(formatSessionRow({ ...session, firstPrompt: '😀😀😀' }, { maxPromptLength: 2 }), /😀😀…$/);
  assert.throws(() => formatSessionRow(session, { maxPromptLength: 0 }), InvalidArgumentError);
});

test('pretty rows reject invalid clocks and handle provider rows received at runtime', () => {
  for (const nowMs of [NaN, Infinity, -Infinity]) {
    assert.throws(() => formatSessionRow(session, { nowMs }), InvalidArgumentError);
  }
  // A row for a source this build does not know still formats.
  const remote = { ...session, source: 'future-harness', locations: ['remote'] } as unknown as CatalogSession;
  assert.match(formatSessionRow(remote), /\[future-harness\].*\[remote\]/);
});
