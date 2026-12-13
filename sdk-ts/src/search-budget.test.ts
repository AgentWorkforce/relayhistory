import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';
import {
  getSession, getSessionEventsPage, hydrateSession, search, searchPage, sync,
  type SearchPage,
} from './index.js';
import { scrubHistoryEnv } from './test-env.js';

const query = 'largeneedle';
const sessionId = 'large-search';
const prefix = query + ' ' + '🦀"\n\\'.repeat(100);
const prompt = prefix + 'p'.repeat(100 * 1024) + ' tailneedle';
const reply = prefix + 'r'.repeat(1024 * 1024);

test('large history rows stay bounded through SDK, CLI and MCP', async (t) => {
  const home = await mkdtemp(join(tmpdir(), 'ai-hist-search-budget-'));
  const restore = scrubHistoryEnv();
  t.after(async () => {
    restore();
    await rm(home, { recursive: true, force: true });
  });
  process.env.HOME = process.env.USERPROFILE = home;
  process.env.RELAYHISTORY_NO_UPDATE_CHECK = '1';
  const dbPath = process.env.AI_HIST_DB = join(home, 'history.db');
  const dir = join(home, '.claude', 'projects', '-large');
  await mkdir(dir, { recursive: true });
  const common = { sessionId, cwd: '/large' };
  await writeFile(join(dir, sessionId + '.jsonl'), [
    { ...common, type: 'user', uuid: 'u', timestamp: '2026-09-01T10:00:00Z',
      message: { role: 'user', content: prompt } },
    { ...common, type: 'assistant', uuid: 'a', parentUuid: 'u', timestamp: '2026-09-01T10:00:05Z',
      requestId: 'req', message: { id: 'msg', role: 'assistant', model: 'claude-test',
        content: [{ type: 'text', text: reply }] } },
  ].map((record) => JSON.stringify(record)).join('\n') + '\n');
  await sync({ dbPath, scope: 'local', sourceConnectors: [] });
  await hydrateSession({ source: 'claude', sessionId, dbPath });

  for (const role of ['prompt', 'assistant'] as const) {
    await t.test(role + ' fits even on the first result and can be re-read', async (t) => {
      const options = { dbPath, role };
      const [full] = await search(query, options);
      assert.equal(full.prompt.length, (role === 'prompt' ? prompt : reply).length);
      const [preview] = await search(query, { ...options, snippetOnly: true });
      assert.equal(preview.prompt, '');
      assert.equal(preview.snippet, full.snippet);
      assert.deepEqual(preview.eventRef, full.eventRef);
      const [limited] = await search(query, { ...options, maxContentChars: 40 });
      assert.equal(limited.prompt, '');
      assert.equal(Array.from(limited.snippet).length, 40);
      assert.ok(JSON.stringify(await searchPage(query, options)).length <= 20_000);

      const maxTotalContentChars = 1024;
      const rows = await search(query, { ...options, maxTotalContentChars });
      const page = await searchPage(query, { ...options, maxTotalContentChars });
      t.diagnostic(`full text ${full.prompt.length}, array ${JSON.stringify(rows).length}, page ${JSON.stringify(page).length}`);
      assert.ok(JSON.stringify(rows).length <= maxTotalContentChars);
      assert.ok(JSON.stringify(page).length <= maxTotalContentChars);
      assert.equal(page.totalContentCharsUsed, JSON.stringify(page.matches[0]).length);
      assert.equal(page.truncated, true);
      assert.equal(page.nextCursor, null);
      for (const match of [rows[0], page.matches[0]]) {
        assert.equal(match.prompt, '');
        assert.equal(match.contentTruncated, true);
        assert.match(match.snippet, /largeneedle/);
        assert.doesNotMatch(match.snippet, /[\uD800-\uDFFF]/u);
        assert.deepEqual(match.eventRef, full.eventRef);
      }
      const ref = page.matches[0].eventRef;
      assert.ok(ref.sessionId);
      const source = full.source;
      if (ref.matchSource === 'history') {
        const prompts = await getSession(ref.sessionId, { source, dbPath });
        assert.equal(prompts.find((row) => row.id === ref.id)?.prompt?.length, prompt.length);
      } else {
        const { events } = await getSessionEventsPage(ref.sessionId, { source, dbPath });
        assert.equal(events.find((row) => row.id === ref.id)?.text?.length, reply.length);
      }
    });
  }

  await t.test('a very short tail window still contains the hit and points at the right text', async () => {
    const page = await searchPage('tailneedle', { dbPath, role: 'prompt', maxTotalContentChars: 760 });
    assert.ok(JSON.stringify(page).length <= 760);
    const [match] = page.matches;
    assert.match(match.snippet, /tailneedle$/);
    assert.ok(match.snippetStartOffset);
    assert.equal(Array.from(prompt).slice(match.snippetStartOffset).join(''), match.snippet);
  });

  await t.test('page boundaries include envelope, commas and the continuation cursor', async () => {
    const options = { dbPath, snippetOnly: true };
    const all = await searchPage(query, options);
    assert.ok(all.matches.length >= 2);
    const exact = JSON.stringify(all).length;
    assert.deepEqual(await searchPage(query, { ...options, maxTotalContentChars: exact }), all);
    const split = await searchPage(query, { ...options, maxTotalContentChars: exact - 1 });
    assert.ok(JSON.stringify(split).length < exact);
    assert.ok(split.nextCursor);
    assert.equal(split.truncated, true);
    const rest = await searchPage(query, { ...options, after: split.nextCursor });
    assert.deepEqual([...split.matches, ...rest.matches], all.matches);

    const tiny = await searchPage(query, { dbPath, maxTotalContentChars: 500 });
    assert.equal(tiny.matches.length, 1);
    assert.equal(tiny.matches[0].prompt, '');
    assert.equal(tiny.matches[0].snippet, '');
    assert.equal(tiny.matches[0].snippetStartOffset, null);
    assert.deepEqual(tiny.matches[0].eventRef, all.matches[0].eventRef);
  });

  await t.test('CLI charges snake-case JSON and accepts snippet flags', async () => {
    const cli = fileURLToPath(new URL('./cli.js', import.meta.url));
    const { stdout } = await promisify(execFile)(process.execPath, [
      cli, 'search', query, '--db', dbPath, '--json', '--no-warning',
      '--snippet-only', '--max-content-chars', '320', '--max-total-content-chars', '1024',
    ]);
    assert.ok(stdout.length <= 1024);
    const [match] = JSON.parse(stdout);
    assert.equal(match.prompt, '');
    assert.match(match.snippet, /largeneedle/);
    assert.equal(match.event_ref.match_source, 'session_event');
  });

  await t.test('MCP charges the actual result text and exposes strict snippet_only', async (t) => {
    const client = new Client({ name: 'budget-test', version: '1' });
    const transport = new StdioClientTransport({
      command: process.execPath, args: [fileURLToPath(new URL('./mcp-server.js', import.meta.url))],
      env: Object.fromEntries(Object.entries(process.env).filter((entry): entry is [string, string] => entry[1] !== undefined)),
    });
    t.after(() => client.close());
    await client.connect(transport);
    const { tools } = await client.listTools();
    assert.ok(tools.find((tool) => tool.name === 'search_history')?.inputSchema.properties?.snippet_only);
    // The full prompt would fit this budget, so only the flag can suppress it.
    const preview = await client.callTool({
      name: 'search_history', arguments: { query, role: 'prompt', snippet_only: true, max_total_content_chars: 150_000 },
    });
    assert.equal(preview.isError, undefined);
    const previewText = (preview.content as Array<{ text: string }>)[0].text;
    assert.equal(JSON.parse(previewText).matches[0].prompt, '');
    for (const snippet_only of [true, false]) {
      const result = await client.callTool({
        name: 'search_history', arguments: { query, snippet_only, max_total_content_chars: 1024 },
      });
      assert.equal(result.isError, undefined);
      const text = (result.content as Array<{ text: string }>)[0].text;
      t.diagnostic(`snippet_only=${snippet_only}, MCP text ${text.length}`);
      assert.ok(text.length <= 1024);
      const page = JSON.parse(text) as SearchPage;
      assert.deepEqual(page, await searchPage(query, { dbPath, snippetOnly: snippet_only, maxTotalContentChars: 1024 }));
    }
  });

  await t.test('shrinking boundary snippets preserves interior hits, codepoint offsets and complete-snippet flags', async () => {
    const dir2 = join(home, '.claude', 'projects', '-edge');
    await mkdir(dir2, { recursive: true });
    // 1) Whole 300-char prompt with hit near position 250 (native snippetStartOffset = 0, contentTruncated = false).
    const wholePrompt = 'a'.repeat(250) + ' edgeneedle ' + 'b'.repeat(38);
    // 2) Long prompt (>320 chars) with hit at codepoint 101 inside the native head window (offset = 0).
    const headPrompt = 'h'.repeat(101) + ' headneedle ' + 'z'.repeat(800);
    // 3) Long prompt with hit near the tail (offset > 0, no trailing ellipsis) but 140 chars before the end.
    const tailInterior = 't'.repeat(900) + ' tailinterior ' + 'q'.repeat(140);
    // 4) Short complete 211-char prompt where dropping duplicate prompt alone fits the full snippet.
    const shortComplete = 's'.repeat(100) + ' shortfit ' + 'e'.repeat(101);
    // 5) Genuine leading ellipsis in original text with an interior hit for CLI snake-case single-pass budget.
    const ellipsisPrompt = '…' + 'k'.repeat(400) + '…' + 'm'.repeat(40) + ' ellipsisneedle ' + 'n'.repeat(400);

    await writeFile(join(dir2, 'edge-session.jsonl'), [
      { sessionId: 'edge-session', cwd: '/edge', type: 'user', uuid: 'u1', timestamp: '2026-09-02T10:00:00Z',
        message: { role: 'user', content: wholePrompt } },
      { sessionId: 'edge-session', cwd: '/edge', type: 'user', uuid: 'u2', timestamp: '2026-09-02T10:00:01Z',
        message: { role: 'user', content: headPrompt } },
      { sessionId: 'edge-session', cwd: '/edge', type: 'user', uuid: 'u3', timestamp: '2026-09-02T10:00:02Z',
        message: { role: 'user', content: tailInterior } },
      { sessionId: 'edge-session', cwd: '/edge', type: 'user', uuid: 'u4', timestamp: '2026-09-02T10:00:03Z',
        message: { role: 'user', content: shortComplete } },
      { sessionId: 'edge-session', cwd: '/edge', type: 'user', uuid: 'u5', timestamp: '2026-09-02T10:00:04Z',
        message: { role: 'user', content: ellipsisPrompt } },
    ].map((record) => JSON.stringify(record)).join('\n') + '\n');
    await sync({ dbPath, scope: 'local', sourceConnectors: [] });

    // Whole 300-char prompt shrunk to fit ~100 snippet chars retains 'edgeneedle' & exact offset.
    const wholePage = await searchPage('edgeneedle', { dbPath, role: 'prompt', maxTotalContentChars: 740 });
    assert.ok(JSON.stringify(wholePage).length <= 740);
    assert.match(wholePage.matches[0].snippet, /edgeneedle/);
    assert.equal(wholePage.matches[0].contentTruncated, true);
    assert.ok(wholePage.matches[0].snippetStartOffset !== null);
    assert.equal(
      Array.from(wholePrompt).slice(
        wholePage.matches[0].snippetStartOffset,
        wholePage.matches[0].snippetStartOffset + Array.from(wholePage.matches[0].snippet).length,
      ).join(''),
      wholePage.matches[0].snippet,
    );

    // Head window with hit at codepoint 101 shrunk below 100 chars retains 'headneedle' & exact offset.
    const headPage = await searchPage('headneedle', { dbPath, role: 'prompt', maxTotalContentChars: 730 });
    assert.ok(JSON.stringify(headPage).length <= 730);
    assert.match(headPage.matches[0].snippet, /headneedle/);
    assert.ok(headPage.matches[0].snippetStartOffset !== null);
    assert.equal(
      Array.from(headPrompt).slice(
        headPage.matches[0].snippetStartOffset,
        headPage.matches[0].snippetStartOffset + Array.from(headPage.matches[0].snippet).length,
      ).join(''),
      headPage.matches[0].snippet,
    );

    // Tail window with hit 140 chars before end shrunk below 100 chars still retains 'tailinterior' & exact offset.
    const tailPage = await searchPage('tailinterior', { dbPath, role: 'prompt', maxTotalContentChars: 730 });
    assert.ok(JSON.stringify(tailPage).length <= 730);
    assert.match(tailPage.matches[0].snippet, /tailinterior/);
    assert.ok(tailPage.matches[0].snippetStartOffset !== null);
    assert.equal(
      Array.from(tailInterior).slice(
        tailPage.matches[0].snippetStartOffset,
        tailPage.matches[0].snippetStartOffset + Array.from(tailPage.matches[0].snippet).length,
      ).join(''),
      tailPage.matches[0].snippet,
    );

    // Dropping duplicate prompt alone makes the 211-char snippet fit -> contentTruncated stays false, page.truncated is true.
    const [fullShort] = await search('shortfit', { dbPath, role: 'prompt' });
    assert.equal(fullShort.contentTruncated, false);
    const shortBudget = JSON.stringify({
      matches: [{ ...fullShort, prompt: '' }], nextCursor: null, truncated: true, totalContentCharsUsed: 999,
    }).length + 20;
    const shortPage = await searchPage('shortfit', { dbPath, role: 'prompt', maxTotalContentChars: shortBudget });
    assert.equal(shortPage.truncated, true);
    assert.equal(shortPage.matches[0].prompt, '');
    assert.equal(shortPage.matches[0].snippet, shortComplete);
    assert.equal(shortPage.matches[0].contentTruncated, false);

    // CLI JSON single-pass budget with genuine leading ellipsis & interior hit keeps offset and match.
    const cli = fileURLToPath(new URL('./cli.js', import.meta.url));
    const { stdout } = await promisify(execFile)(process.execPath, [
      cli, 'search', 'ellipsisneedle', '--db', dbPath, '--role', 'prompt', '--json', '--no-warning',
      '--max-total-content-chars', '760',
    ]);
    assert.ok(stdout.length <= 760);
    const [cliMatch] = JSON.parse(stdout);
    assert.match(cliMatch.snippet, /ellipsisneedle/);
    assert.equal(
      Array.from(ellipsisPrompt).slice(
        cliMatch.snippet_start_offset,
        cliMatch.snippet_start_offset + Array.from(cliMatch.snippet).length,
      ).join(''),
      cliMatch.snippet,
    );
  });
});
