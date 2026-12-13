import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import { validateMcpManifests } from './history-package-contract.mjs';

import {
  coreSmokeManifest,
  npmViewVersion,
  REGISTRY_RELEASE_PACKAGES,
  validateInstalledMcpLayout,
  waitForRegistryPackages,
} from './registry-clean-install-smoke.mjs';
import { hostInstallArgs } from './npm-host-install.mjs';

test('the version-pinned MCP wrapper owns the MCP runtime and executable without SDK peer constraints', () => {
  const read = (path) => JSON.parse(readFileSync(new URL(path, import.meta.url), 'utf8'));
  const sdk = read('../sdk-ts/package.json');
  const wrapper = read('../mcp-package/package.json');
  validateMcpManifests(sdk, wrapper);
  assert.equal(validateInstalledMcpLayout(sdk, wrapper), 'wrapper-owned');
  const { packages } = read('../sdk-ts/package-lock.json');
  for (const name of ['@modelcontextprotocol/sdk', 'zod']) {
    assert.equal(packages[`node_modules/${name}`].dev, true);
  }
  sdk.dependencies.zod = wrapper.dependencies.zod;
  assert.throws(() => validateMcpManifests(sdk, wrapper), /must not require zod/);
  delete sdk.dependencies.zod;
  sdk.peerDependencies = { zod: wrapper.dependencies.zod };
  assert.throws(() => validateMcpManifests(sdk, wrapper), /ERESOLVE/);
  delete sdk.peerDependencies;
  delete wrapper.dependencies.zod;
  assert.throws(() => validateMcpManifests(sdk, wrapper), /must install zod/);

  // Older published releases (e.g. 0.65.0) placed MCP dependencies on ai-hist.
  const legacySdk = {
    version: '0.65.0',
    dependencies: { '@modelcontextprotocol/sdk': '^1.32.2', zod: '^4.6.7' },
  };
  const legacyWrapper = { version: '0.65.0', dependencies: { 'ai-hist': '0.65.0' } };
  assert.equal(validateInstalledMcpLayout(legacySdk, legacyWrapper), 'legacy');
});

test('core smoke project depends on ai-hist and ai-hist-mcp at the release version', () => {
  assert.deepEqual(coreSmokeManifest('0.21.1').dependencies, {
    'ai-hist': '0.21.1',
    'ai-hist-mcp': '0.21.1',
  });
});

test('core smoke install tells npm the helper libc family', () => {
  assert.deepEqual(
    hostInstallArgs('/tmp/smoke', 'glibc'),
    ['--prefix', '/tmp/smoke', '--libc=glibc'],
  );
});

test('release package list covers the public npm family', () => {
  assert.ok(REGISTRY_RELEASE_PACKAGES.includes('ai-hist'));
  assert.ok(REGISTRY_RELEASE_PACKAGES.includes('ai-hist-mcp'));
  assert.ok(REGISTRY_RELEASE_PACKAGES.includes('ai-hist-native-linux-x64-gnu'));
  assert.equal(REGISTRY_RELEASE_PACKAGES.length, 11);
});

test('waitForRegistryPackages retries until every package resolves', async () => {
  const seen = new Map(REGISTRY_RELEASE_PACKAGES.map((pkg) => [`${pkg}@0.15.7`, 0]));
  const waits = [];
  await waitForRegistryPackages('0.15.7', {
    attempts: 4,
    delayMs: 3,
    sleep: async (ms) => waits.push(ms),
    log: () => {},
    view: (spec) => {
      const count = (seen.get(spec) ?? 0) + 1;
      seen.set(spec, count);
      if (spec === 'ai-hist-native-linux-x64-gnu@0.15.7' && count < 3) return null;
      return '0.15.7';
    },
  });
  assert.deepEqual(waits, [3, 3]);
});

test('waitForRegistryPackages fails with the remaining package names', async () => {
  await assert.rejects(
    waitForRegistryPackages('0.15.8', {
      attempts: 2,
      delayMs: 1,
      sleep: async () => {},
      log: () => {},
      view: (spec) => (spec === 'ai-hist@0.15.8' ? '0.15.8' : null),
    }),
    (error) => error.missing.length === REGISTRY_RELEASE_PACKAGES.length - 1
      && error.missing.includes('ai-hist-mcp'),
  );
});

test('npm view treats only E404 as absent and uses the public registry', () => {
  let args;
  let options;
  const absent = npmViewVersion('ai-hist@0.32.1', (commandArgs, commandOptions) => {
    args = commandArgs;
    options = commandOptions;
    return { status: 1, stderr: 'npm error code E404' };
  });
  assert.equal(absent, null);
  assert.ok(args.includes('--prefer-online'));
  assert.ok(args.includes('--registry=https://registry.npmjs.org/'));
  assert.equal(options.env.NODE_AUTH_TOKEN, undefined);
  assert.throws(
    () => npmViewVersion('ai-hist@0.32.1', () => ({ status: 1, stderr: 'npm error code ENOTFOUND' })),
    /ENOTFOUND/,
  );
});

test('waitForRegistryPackages reports lookup errors separately from missing versions', async () => {
  await assert.rejects(
    waitForRegistryPackages('0.32.1', {
      attempts: 1,
      log: () => {},
      view: (spec) => {
        if (spec === 'ai-hist@0.32.1') throw new Error('ENOTFOUND');
        return null;
      },
    }),
    (error) => error.missing.length === REGISTRY_RELEASE_PACKAGES.length - 1
      && error.lookupErrors.length === 1
      && error.lookupErrors[0].includes('ENOTFOUND'),
  );
});

test('waitForRegistryPackages stops on elapsed time before the job timeout', async () => {
  let time = 0;
  let lookups = 0;
  const waits = [];
  await assert.rejects(
    waitForRegistryPackages('0.32.2', {
      attempts: 150,
      delayMs: 20,
      maxWaitMs: 50,
      now: () => time,
      sleep: async (ms) => { waits.push(ms); time += ms; },
      log: () => {},
      view: () => { lookups += 1; time += 1; throw new Error('ETIMEDOUT'); },
    }),
    (error) => error.lookupErrors.length === REGISTRY_RELEASE_PACKAGES.length
      && error.message.includes('ETIMEDOUT')
      && error.message.includes('after 3 attempts'),
  );
  assert.equal(lookups, REGISTRY_RELEASE_PACKAGES.length * 3);
  // Each lookup costs 1ms, so the second wait is clipped to what is left of
  // the 50ms budget after two attempts and one full wait.
  assert.deepEqual(waits, [20, 50 - (20 + 2 * REGISTRY_RELEASE_PACKAGES.length)]);
});
