import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const sourceDir = join(dirname(fileURLToPath(import.meta.url)), '..', 'src');
const repositoryRoot = join(sourceDir, '..', '..');

test('production TypeScript has one native implementation', async () => {
  const files = ['index.ts', 'cli.ts', 'mcp-server.ts', 'mcp-runtime.ts', 'operations.ts', 'normalization.ts', 'pagination.ts', 'native.ts', 'sdk-common.ts'];
  const source = (await Promise.all(files.map((file) => readFile(join(sourceDir, file), 'utf8')))).join('\n');
  for (const forbidden of ['sql.js', 'node:child_process', 'AI_HIST_RUST_BIN', "fallback: 'jsonl'", 'readFile(dbPath)']) {
    assert.equal(source.includes(forbidden), false, `production source contains ${forbidden}`);
  }
  const pkg = JSON.parse(await readFile(join(repositoryRoot, 'sdk-ts', 'package.json'), 'utf8')) as { dependencies: Record<string, string> };
  assert.equal(pkg.dependencies['sql.js'], undefined);
  assert.equal(typeof pkg.dependencies['ai-hist-native'], 'string');
});

test('the native root package leaves every binary to its platform package', async () => {
  // `napi create-npm-dir` stages all eight addons under npm/ before the root is
  // published. The loader never reads that directory, so shipping it would put
  // every platform's binary in every install.
  const root = join(repositoryRoot, 'crates', 'ai-hist-napi');
  const pkg = JSON.parse(await readFile(join(root, 'package.json'), 'utf8')) as { files: string[] };
  assert.deepEqual(pkg.files, ['index.js', 'index.d.ts']);
  assert.doesNotMatch(await readFile(join(root, 'index.js'), 'utf8'), /npm\//);
});

test('CLI and MCP import only the public SDK for history operations', async () => {
  const [cli, mcp] = await Promise.all([
    readFile(join(sourceDir, 'cli.ts'), 'utf8'),
    readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8'),
  ]);
  assert.match(cli, /from '\.\/index\.js'/);
  assert.match(mcp, /from '\.\/index\.js'/);
  assert.doesNotMatch(cli + mcp, /ai-hist-native|node:sqlite|sql\.js|child_process/);
});

test('search_history is strict and exposes the grouping, snippet and budget arguments', async () => {
  const mcp = await readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8');
  const start = mcp.indexOf("registerTool('search_history'");
  assert.notEqual(start, -1, 'search_history is registered');
  const end = mcp.indexOf("server.tool('", start + 13);
  const registration = mcp.slice(start, end === -1 ? undefined : end);
  assert.match(registration, /z\.strictObject\(/, 'search_history rejects unknown arguments');
  for (const arg of ['session_id', 'kinds', 'origin', 'max_content_chars', 'max_total_content_chars']) {
    assert.match(registration, new RegExp(`${arg}:`), `search_history exposes ${arg}`);
  }
  assert.match(registration, /searchPage\(/, 'search_history returns the searchPage envelope');
});

test('MCP session operations expose scope and acquisition is declared open-world', async () => {
  const mcp = await readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8');
  assert.match(mcp, /const SESSION_SCOPE = z\.enum\(\['local', 'remote', 'all'\]\)/);
  assert.match(mcp, /const ACQUIRE = \{ readOnlyHint: false, idempotentHint: true, openWorldHint: true \}/);
  for (const tool of ['search_history', 'recent_history', 'list_sessions', 'discover_sessions', 'hydrate_session', 'history_stats', 'sync']) {
    // search_history registers through registerTool so its schema can be strict.
    let start = mcp.indexOf(`server.tool('${tool}'`);
    if (start === -1) start = mcp.indexOf(`registerTool('${tool}'`);
    assert.notEqual(start, -1, `${tool} is registered`);
    const end = mcp.indexOf("server.tool('", start + 13);
    const registration = mcp.slice(start, end === -1 ? undefined : end);
    assert.match(registration, /scope: SESSION_SCOPE\.optional\(\)\.default\('local'\)/, `${tool} defaults scope to local`);
  }
  for (const tool of ['discover_sessions', 'sync']) {
    const start = mcp.indexOf(`server.tool('${tool}'`);
    const end = mcp.indexOf("server.tool('", start + 13);
    assert.match(mcp.slice(start, end === -1 ? undefined : end), /ACQUIRE/, `${tool} may reach remote provider connectors`);
  }
  {
    const start = mcp.indexOf("server.tool('hydrate_session'");
    const end = mcp.indexOf("server.tool('", start + 13);
    assert.match(mcp.slice(start, end === -1 ? undefined : end), /ACQUIRE/, 'hydrate_session can acquire explicitly selected remote evidence');
  }
});

test('identity-addressed MCP tools are read-only and take no scope', async () => {
  const mcp = await readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8');
  for (const tool of ['get_session', 'get_session_events', 'get_session_relationships', 'get_session_tree', 'get_session_usage', 'get_session_markers', 'get_source_capabilities']) {
    const start = mcp.indexOf(`server.tool('${tool}'`);
    assert.notEqual(start, -1, `${tool} is registered`);
    const end = mcp.indexOf("server.tool('", start + 13);
    const registration = mcp.slice(start, end === -1 ? undefined : end);
    assert.match(registration, /READ/, `${tool} is a read-only tool`);
    assert.doesNotMatch(registration, /SESSION_SCOPE/, `${tool} addresses a session by identity`);
  }
});

test('native topology enums are validated rather than cast', async () => {
  const source = await readFile(join(sourceDir, 'normalization.ts'), 'utf8');
  const start = source.indexOf('function relationship(value: UnknownRecord)');
  assert.notEqual(start, -1, 'the relationship normalizer exists');
  const body = source.slice(start, source.indexOf('\n}', start));
  // An out-of-contract value must reach a caller as a contract mismatch, not
  // as a lie about the shape of the typed API.
  assert.match(body, /source: catalogSource\(value\.source\)/);
  assert.match(body, /relationship: relationshipType\(value\.relationship\)/);
  assert.match(body, /identityStatus: identityStatus\(value\.identityStatus\)/);
  assert.doesNotMatch(body, /as CatalogSource|as RelationshipType|as IdentityStatus/);
});

test('MCP evidence tools require both halves of a session identity', async () => {
  const mcp = await readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8');
  for (const tool of ['get_session_tool_calls', 'get_session_file_edits', 'get_session_markers']) {
    const start = mcp.indexOf(`server.tool('${tool}'`);
    assert.notEqual(start, -1, `${tool} is registered`);
    const end = mcp.indexOf("server.tool('", start + 13);
    const registration = mcp.slice(start, end === -1 ? undefined : end);
    assert.match(registration, /source: SOURCE,/, `${tool} requires a source`);
    assert.match(registration, /session_id: z\.string\(\)\.min\(1\)/, `${tool} requires a session id`);
    assert.match(registration, /after: EVIDENCE_CURSOR\.optional\(\)/, `${tool} paginates`);
    assert.match(registration, /READ/, `${tool} is a cache-only read`);
  }
});


test('the native session-store dispatcher is named in one place', async () => {
  // `native.ts` owns the op vocabulary; every other production module reaches
  // the dispatcher through its typed helper, so a new facade read is one entry
  // there and one arm in Rust, never a string literal scattered across callers.
  const native = await readFile(join(sourceDir, 'native.ts'), 'utf8');
  assert.match(native, /export const SESSION_STORE_OPS = Object\.freeze\(\{/);
  for (const op of ['session', 'markers', 'requests', 'usage_summary', 'user_turns', 'capabilities', 'changes', 'commit_changes']) {
    assert.match(native, new RegExp(`'${op}'`), `native.ts names the ${op} op`);
  }
  const files = ['index.ts', 'cli.ts', 'mcp-server.ts', 'mcp-runtime.ts', 'operations.ts', 'normalization.ts', 'pagination.ts', 'sdk-common.ts', 'session-evidence.ts', 'maintenance.ts'];
  const source = (await Promise.all(files.map((file) => readFile(join(sourceDir, file), 'utf8')))).join('\n');
  assert.doesNotMatch(source, /\.sessionStoreCall\(/, 'only native.ts calls the binding directly');
  assert.doesNotMatch(source, /sessionStoreCall\(\s*'/, 'op names are not spelled outside native.ts');
  // The usage reads the SDK exposes go through the dispatcher, not the older
  // typed functions, so the JSON boundary is what the usage tests exercise.
  const operations = await readFile(join(sourceDir, 'operations.ts'), 'utf8');
  for (const legacy of ['native.getSessionRequestsPage(', 'native.getSessionUsage(', 'native.getSessionUserTurnsPage(']) {
    assert.equal(operations.includes(legacy), false, `${legacy} is no longer called by the SDK`);
  }
});

test('MCP usage tools state that usage is provider-reported and cost is never computed', async () => {
  const mcp = await readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8');
  const start = mcp.indexOf("server.tool('get_session_usage'");
  assert.notEqual(start, -1);
  const end = mcp.indexOf("server.tool('", start + 13);
  const registration = mcp.slice(start, end === -1 ? undefined : end);
  assert.match(registration, /never an assumed zero/);
  assert.match(registration, /cost appears only when the source data carried one/);
});

test('local artifacts exclude cloud APIs and dependencies', async () => {
  const files=['index.ts','operations.ts','native.ts','sdk-common.ts','cli.ts','mcp-server.ts','mcp-runtime.ts','relay-agents.ts'];
  const source=(await Promise.all(files.map(file=>readFile(join(sourceDir,file),'utf8')))).join('\n');
  assert.doesNotMatch(source,/cloud-client|cloud-auth|@agent-relay\/cloud|cloudLoadAuth|pushCloud/);
  const pkg=JSON.parse(await readFile(join(sourceDir,'../package.json'),'utf8'));
  assert.equal(pkg.exports['./cloud'],undefined);
  assert.equal(pkg.devDependencies['@agent-relay/cloud'],undefined);
  assert.doesNotMatch(pkg.scripts.build,/cloud/);
});

test('relay roster stays a local-socket read outside the history SDK layers', async () => {
  const [mcp, relay] = await Promise.all([
    readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8'),
    readFile(join(sourceDir, 'relay-agents.ts'), 'utf8'),
  ]);
  assert.match(mcp, /from '\.\/relay-agents\.js'/);
  const start = mcp.indexOf("server.tool('list_relay_agents'");
  assert.notEqual(start, -1, 'list_relay_agents is registered');
  const end = mcp.indexOf("server.tool('", start + 13);
  const registration = mcp.slice(start, end === -1 ? undefined : end);
  assert.match(registration, /READ/);
  assert.doesNotMatch(registration, /SESSION_SCOPE|ACQUIRE/);
  assert.match(relay, /from 'node:http'/);
  assert.match(relay, /socketPath:/);
  assert.doesNotMatch(relay, /cloud-client|cloud-auth|@agent-relay\/cloud|fetch\(|https?:|ai-hist-native/);
});

test('relay registration and status remain local socket MCP operations', async () => {
  const [mcp, relay, rootReadme, architecture] = await Promise.all([
    readFile(join(sourceDir, 'mcp-runtime.ts'), 'utf8'),
    readFile(join(sourceDir, 'relay-agents.ts'), 'utf8'),
    readFile(join(repositoryRoot, 'README.md'), 'utf8'),
    readFile(join(repositoryRoot, 'docs', 'architecture.md'), 'utf8'),
  ]);
  for (const tool of ['join_relay', 'leave_relay']) {
    const start = mcp.indexOf(`server.tool('${tool}'`);
    assert.notEqual(start, -1, `${tool} is registered`);
    const end = mcp.indexOf("server.tool('", start + 13);
    const registration = mcp.slice(start, end === -1 ? undefined : end);
    assert.match(registration, /RELAY_MUTATION/);
    assert.doesNotMatch(registration, /SESSION_SCOPE/);
  }
  assert.match(mcp, /const RELAY_MUTATION = \{ readOnlyHint: false, idempotentHint: true, openWorldHint: true \}/);
  const statusStart = mcp.indexOf("server.tool('relay_status'");
  assert.notEqual(statusStart, -1, 'relay_status is registered');
  const statusEnd = mcp.indexOf("server.tool('", statusStart + 13);
  assert.match(mcp.slice(statusStart, statusEnd === -1 ? undefined : statusEnd), /READ/);
  for (const operation of ['joinRelay', 'leaveRelay', 'relayStatus']) assert.match(relay, new RegExp(`export async function ${operation}`));
  assert.doesNotMatch(relay, /cloud-client|cloud-auth|@agent-relay\/cloud|fetch\(|https?:|ai-hist-native/);
  assert.match(rootReadme, /Read-only roster and status calls[^.]+`timeout`/);
  assert.match(rootReadme, /sent `join_relay` or `leave_relay` mutation reports `indeterminate_result`/);
  assert.match(rootReadme, /directs the caller to `relay_status`/);
  assert.match(architecture, /MCP-only relay presence tools/);
  assert.match(architecture, /directly to the\s+Agent Relay desktop Unix-domain socket/);
  assert.match(architecture, /does not load cloud clients, authentication, tokens, or\nworkspace keys/);
});
