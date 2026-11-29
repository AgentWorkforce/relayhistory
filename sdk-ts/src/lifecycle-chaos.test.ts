/**
 * Deterministic lifecycle, cancellation, timeout, and boundary chaos tests
 * covering Wave 2B invariants across source-plugins, handoff, relay-agents,
 * and CLI source validation.
 */
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import {
  ConnectorFailureError,
  HistoryPluginRegistry,
  InvalidArgumentError,
  RelayHistoryError,
  discoverSourcePlugins,
  resumeHandoff,
  type HistorySource,
} from './index.js';
import { runCli, type CliIo } from './cli.js';
import { listRelayAgents, RelayAgentsError } from './relay-agents.js';

function captureIo(): { io: CliIo; stdout: () => string; stderr: () => string } {
  let out = '';
  let err = '';
  return {
    io: { stdout: (chunk) => { out += chunk; }, stderr: (chunk) => { err += chunk; } },
    stdout: () => out,
    stderr: () => err,
  };
}

test('source acquisition preserves TIMEOUT code even when abort listener rejects synchronously', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'ai-hist-chaos-timeout-'));
  try {
    const dbPath = join(dir, 'history.db');
    const registry = new HistoryPluginRegistry();
    let markEntered!: () => void;
    const entered = new Promise<void>((resolve) => { markEntered = resolve; });
    const syncAbortSource: HistorySource = {
      id: 'sync-abort-test',
      instanceId: 'default',
      location: 'remote',
      supportedSources: ['claude'],
      discover: async (options) => new Promise((_resolve, reject) => {
        options.signal?.addEventListener('abort', () => {
          reject(new RelayHistoryError('helper cancelled', 'HISTORY_PLUGIN_CANCELLED'));
        }, { once: true });
        markEntered();
      }),
      hydrate: async () => { throw new Error('unused'); },
    };
    registry.register({ sources: [syncAbortSource] });

    t.mock.timers.enable({ apis: ['setTimeout'] });
    try {
      const failures: RelayHistoryError[] = [];
      const pending = discoverSourcePlugins(registry, {
        dbPath,
        sourceConnectors: ['sync-abort-test'],
        acquisitionTimeoutMs: 50,
        onUnavailable: (_connector, error) => failures.push(error),
      });
      await entered;
      t.mock.timers.tick(50);
      await pending;
      assert.equal(failures.length, 1);
      assert.equal(
        failures[0].code,
        'SOURCE_ACQUISITION_TIMEOUT',
        'timeout must never be misclassified as SOURCE_ACQUISITION_CANCELLED when abort listener rejects synchronously',
      );
    } finally {
      t.mock.timers.reset();
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('resumeHandoff aborts cleanly before and during retry backoff with ConnectorFailureError', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'ai-hist-chaos-handoff-'));
  try {
    const dbPath = join(dir, 'history.db');

    // 1. Pre-aborted signal fails immediately with ConnectorFailureError
    const preAborted = new AbortController();
    preAborted.abort();
    await assert.rejects(
      resumeHandoff('claude', 'sess-1', { dbPath, signal: preAborted.signal }),
      (err: unknown) => err instanceof ConnectorFailureError && err.code === 'SOURCE_ACQUISITION_CANCELLED',
    );

    // 2. Deterministic abort during the 25ms backoff between discovery attempt 0 and attempt 1
    const controller = new AbortController();
    let attempts = 0;
    let markAttempt1!: () => void;
    const attempt1Ran = new Promise<void>((resolve) => { markAttempt1 = resolve; });
    const registry = new HistoryPluginRegistry();
    registry.register({
      sources: [{
        id: 'cloud',
        instanceId: 'default',
        location: 'remote',
        supportedSources: ['claude'],
        discover: async () => {
          attempts += 1;
          markAttempt1();
          throw new ConnectorFailureError('transient failure', 'CONNECTOR_FAILURE');
        },
        hydrate: async () => { throw new Error('unused'); },
      }],
    });

    t.mock.timers.enable({ apis: ['setTimeout'] });
    try {
      const pending = resumeHandoff('claude', 'sess-1', {
        dbPath,
        plugins: registry,
        signal: controller.signal,
      });
      await attempt1Ran;
      // Advance 10ms (< 25ms retry backoff) so waitAbortable is definitely armed
      // and still waiting, then abort to prove waitAbortable wakes immediately.
      t.mock.timers.tick(10);
      assert.equal(attempts, 1);
      controller.abort();
      await assert.rejects(
        pending,
        (err: unknown) => err instanceof ConnectorFailureError && err.code === 'SOURCE_ACQUISITION_CANCELLED',
      );
      assert.equal(attempts, 1, 'second attempt must not run after abort during backoff');
    } finally {
      t.mock.timers.reset();
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('relay-agents handles pre-aborted signal without crashing and reports timeout on exhausted overall budget', async () => {
  const preAborted = new AbortController();
  preAborted.abort();
  await assert.rejects(
    listRelayAgents({}, {
      home: '/nonexistent',
      env: { AGENT_RELAY_SOCKET: '/nonexistent/relay.sock' },
      signal: preAborted.signal,
    }),
    (err: unknown) => err instanceof RelayAgentsError && err.code === 'cancelled',
  );

  await assert.rejects(
    listRelayAgents({}, {
      home: '/nonexistent',
      env: { AGENT_RELAY_SOCKET: '/nonexistent/relay.sock' },
      overallTimeoutMs: 0,
    }),
    (err: unknown) => err instanceof RelayAgentsError && err.code === 'timeout',
  );
});

test('CLI source validation preserves whitespace and expected-source error parity', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'ai-hist-chaos-cli-'));
  try {
    const dbPath = join(dir, 'history.db');
    const { io: io1, stderr: err1 } = captureIo();
    const code1 = await runCli(['search', 'hello', '--all', '--no-bootstrap', '--db', dbPath, '--source', ' claude '], io1);
    assert.equal(code1, 1);
    assert.match(err1(), /source must not be padded with whitespace/);

    const { io: io2, stderr: err2 } = captureIo();
    const code2 = await runCli(['search', 'hello', '--all', '--no-bootstrap', '--db', dbPath, '--source', 'not-a-source'], io2);
    assert.equal(code2, 1);
    assert.match(err2(), /invalid source: not-a-source \(expected one of /);

    // Confirm InvalidArgumentError class is unchanged
    assert.ok(new InvalidArgumentError('x', 'INVALID_ARGUMENT') instanceof RelayHistoryError);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
