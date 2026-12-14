import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, readFile, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

test('standalone SDK explains missing peers and the MCP wrapper supplies them', async (t) => {
  // Use an isolated install so the checkout's devDependencies cannot mask missing peers.
  const root = await mkdtemp(join(tmpdir(), 'ai-hist-mcp-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const checkout = fileURLToPath(new URL('..', import.meta.url));
  const modules = join(root, 'node_modules');
  const sdk = join(modules, 'ai-hist');
  await mkdir(join(sdk, 'dist'), { recursive: true });
  await copyFile(join(checkout, 'package.json'), join(sdk, 'package.json'));
  const pkg = JSON.parse(await readFile(join(sdk, 'package.json'), 'utf8')) as { files: string[] };
  for (const pattern of pkg.files) {
    if (!pattern.startsWith('dist/') || !pattern.endsWith('.*')) continue;
    const file = pattern.replace(/\*$/, 'js');
    await copyFile(join(checkout, file), join(sdk, file));
  }

  const env = { ...process.env };
  delete env.AI_HIST_PLUGIN_CONFIG;
  const options = { cwd: root, env, encoding: 'utf8', timeout: 10_000 } as const;
  const standalone = spawnSync(process.execPath, ['--input-type=module', '-e', `
    import assert from 'node:assert/strict';
    import { search } from 'ai-hist';
    assert.equal(typeof search, 'function');
    await assert.rejects(import('ai-hist/mcp-server'), /npx -y ai-hist-mcp.*npm install @modelcontextprotocol\\/sdk.*zod/);
  `], options);
  assert.equal(standalone.status, 0, standalone.stderr);

  // Place @modelcontextprotocol and zod strictly nested under ai-hist-mcp
  // (pnpm strict isolation) AND put a broken legacy @modelcontextprotocol/sdk@1.0.0
  // at root node_modules (npm conflict hoisting). ai-hist-mcp must resolve its
  // own nested dependencies and pass them to ai-hist/mcp-runtime.
  const brokenRootSdk = join(modules, '@modelcontextprotocol', 'sdk');
  await mkdir(brokenRootSdk, { recursive: true });
  await copyFile(join(checkout, 'package.json'), join(brokenRootSdk, 'README.placeholder'));
  const { writeFile } = await import('node:fs/promises');
  await writeFile(join(brokenRootSdk, 'package.json'), JSON.stringify({ name: '@modelcontextprotocol/sdk', version: '1.0.0' }));

  const wrapperRoot = join(modules, 'ai-hist-mcp');
  const wrapperModules = join(wrapperRoot, 'node_modules');
  await mkdir(wrapperModules, { recursive: true });
  for (const peer of ['@modelcontextprotocol', 'zod']) {
    await symlink(join(checkout, 'node_modules', peer), join(wrapperModules, peer), 'junction');
  }
  const bin = join(wrapperRoot, 'bin', 'ai-hist-mcp.js');
  await mkdir(join(wrapperRoot, 'bin'), { recursive: true });
  await copyFile(join(checkout, '../mcp-package/package.json'), join(wrapperRoot, 'package.json'));
  await copyFile(join(checkout, '../mcp-package/bin/ai-hist-mcp.js'), bin);
  const server = spawnSync(process.execPath, [bin], {
    ...options, input: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }) + '\n',
  });
  assert.equal(server.status, 0, server.stderr);
  assert.match(server.stdout, /"name":"search_history"/);
});
