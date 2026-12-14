import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import {
  checkDiscoveryStateOwner,
  checkExplicitTransactions,
  checkRustTsContractSync,
  checkTypeScriptTypingRatchet,
  runAllRatchets,
  stripRustTestTail,
} from './check-arch-ratchets.mjs';

test('all architectural ratchets pass on the current repository', () => {
  assert.deepEqual(runAllRatchets(), []);
});

test('discovery_state ownership follows SQL write targets, not SELECT inputs', (t) => {
  const root = mkdtempSync(join(tmpdir(), 'arch-ratchet-sql-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const src = join(root, 'crates', 'ai-hist', 'src');
  mkdirSync(src, { recursive: true });
  for (const [sql, expected] of [
    ['UPDATE sessions SET discovery_state=?', 1],
    ['UPDATE sessions SET "discovery_state"=?', 1],
    ['INSERT INTO sessions(source,session_id,discovery_state) VALUES(?,?,?)', 1],
    ['INSERT OR REPLACE INTO audit(txt) SELECT discovery_state FROM sessions', 0],
    ['UPDATE sessions SET title=? WHERE "discovery_state"=?', 0],
    ['INSERT OR IGNORE INTO sessions(discovery_state) SELECT state FROM old', 1],
    ['INSERT INTO sessions(discovery_state) VALUES(?) ON CONFLICT DO UPDATE SET {}', 1],
    ['INSERT INTO "sessions"(source, "discovery_state") SELECT source, ? FROM old', 1],
    ["UPDATE sessions SET title='INSERT INTO sessions(discovery_state) VALUES(?)'", 0],
  ]) {
    writeFileSync(join(src, 'query.rs'), `const QUERY: &str = r#"${sql}"#;`);
    assert.equal(checkDiscoveryStateOwner(root).length, expected, sql);
  }
});

test('stripRustTestTail handles braces in literals, block comments, single-line cfg(test), array types, cfg(all(test, ...)), and astral Unicode', () => {
  const sample = [
    '// ' + '🚀'.repeat(40),
    '#[cfg(test)] mod external_tests;',
    'fn prod_before() { let _ = 1; }',
    '#[cfg(test)]',
    'fn test_with_literals(_buf: [u8; 4]) {',
    '  let s = "{";',
    '  let c = \'}\';',
    '  /* nested /* { */ comment */',
    '  conn.unchecked_transaction();',
    '}',
    'fn prod_middle() { conn.unchecked_transaction(); }',
    '#[cfg(all(test, unix))]',
    'mod unix_tests {',
    '  fn t() { conn.unchecked_transaction(); }',
    '}',
    'fn prod_after() { let _ = 2; }',
  ].join('\n');
  const stripped = stripRustTestTail(sample);
  assert.match(stripped, /fn prod_before\(\)/);
  assert.match(stripped, /fn prod_middle\(\) \{ conn\.unchecked_transaction\(\); \}/);
  assert.match(stripped, /fn prod_after\(\)/);
  assert.doesNotMatch(stripped, /external_tests/);
  assert.doesNotMatch(stripped, /test_with_literals/);
  assert.doesNotMatch(stripped, /unix_tests/);
  // Exact line count preserved
  assert.equal(stripped.split('\n').length, sample.split('\n').length);
});

test('ratchets detect multiline/subquery discovery_state SQL, INSERT OR REPLACE, multiline raw tx, astral offsets, and template-literal TS typing regressions', () => {
  const root = mkdtempSync(join(tmpdir(), 'arch-ratchet-neg-'));
  try {
    mkdirSync(join(root, 'crates', 'ai-hist', 'src'), { recursive: true });
    mkdirSync(join(root, 'sdk-ts', 'src'), { recursive: true });

    // Non-owner multiline + subquery discovery_state SQL, INSERT OR REPLACE, safe WHERE predicate, astral comment, and multiline raw tx forms
    writeFileSync(
      join(root, 'crates', 'ai-hist', 'src', 'bad.rs'),
      [
        '// ' + '🧪'.repeat(40),
        'pub fn rogue(conn: &mut rusqlite::Connection) {',
        '  let tx1 = conn.unchecked_transaction().unwrap();',
        '  let tx2 = conn.transaction',
        '    ().unwrap();',
        '  let _ = Transaction::new_unchecked(conn, b);',
        '  let _ = Connection::unchecked_transaction(conn);',
        '  tx1.execute("UPDATE sessions SET \\',
        '    discovery_state = \'full\' WHERE source = ?1", []).unwrap();',
        '  tx2.execute("INSERT OR REPLACE INTO sessions(source, discovery_state) VALUES(\'a\', \'full\')", []).unwrap();',
        '  tx1.execute("UPDATE sessions SET title=(SELECT title FROM sessions WHERE session_id=?1), discovery_state=\'full\' WHERE session_id=?2", []).unwrap();',
        '  // Safe: WHERE predicate must NOT false-positive',
        '  tx1.execute("UPDATE sessions SET title = ?1 WHERE discovery_state = \'full\'", []).unwrap();',
        '}',
      ].join('\n'),
    );

    writeFileSync(
      join(root, 'crates', 'ai-hist', 'src', 'discovery_state.rs'),
      'pub fn ok() { let _ = "UPDATE sessions SET discovery_state = \'full\'"; }\n',
    );

    // TS strict typing violations including template literal `${...}` interpolations
    writeFileSync(
      join(root, 'sdk-ts', 'tsconfig.json'),
      JSON.stringify({ compilerOptions: { noUnusedLocals: false } }),
    );
    writeFileSync(
      join(root, 'sdk-ts', 'src', 'bad.ts'),
      [
        '// @ts-ignore',
        'export const m: Record<string, any> = {};',
        'export const fn = (): any => 1;',
        'export const tplAny = `prefix ${m as any} suffix`;',
        'export const tplNever = `prefix ${m as never} suffix`;',
        'export const b = m as never;',
        'export const c = (m as unknown) as number;',
        'export const d = `${m as unknown as string}`;',
      ].join('\n'),
    );

    const dsViolations = checkDiscoveryStateOwner(root);
    assert.equal(dsViolations.length, 3, `expected multiline SET + INSERT OR REPLACE + subquery SET only, got: ${dsViolations}`);
    assert.match(dsViolations[0], /bad\.rs:8/);
    assert.match(dsViolations[1], /bad\.rs:10/);
    assert.match(dsViolations[2], /bad\.rs:11/);

    const txViolations = checkExplicitTransactions(root);
    assert.equal(txViolations.length, 4, `expected 4 raw tx violations including multiline .transaction(), got: ${txViolations}`);

    const tsViolations = checkTypeScriptTypingRatchet(root);
    assert.ok(tsViolations.some((v) => v.includes('noUnusedLocals')));
    assert.ok(tsViolations.some((v) => v.includes('@ts-ignore')));
    assert.equal(tsViolations.filter((v) => v.includes('forbidden `any`')).length, 3);
    assert.equal(tsViolations.filter((v) => v.includes('forbidden `as never`')).length, 2);
    assert.ok(tsViolations.some((v) => v.includes('exceeds ratchet baseline')));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('checkRustTsContractSync detects drift across contract versions, kinds, alias, and SESSION_STORE_OPS', () => {
  const root = mkdtempSync(join(tmpdir(), 'arch-ratchet-sync-'));
  try {
    mkdirSync(join(root, 'crates', 'ai-hist', 'src', 'ingest'), { recursive: true });
    mkdirSync(join(root, 'crates', 'ai-hist-napi', 'src', 'session_store'), { recursive: true });
    mkdirSync(join(root, 'sdk-ts', 'src'), { recursive: true });

    writeFileSync(join(root, 'crates/ai-hist/src/discover.rs'), 'pub const SESSION_CATALOG_CONTRACT_VERSION: u32 = 2;\n');
    writeFileSync(join(root, 'crates/ai-hist/src/ingest/hydrate.rs'), 'pub const SESSION_HYDRATION_CONTRACT_VERSION: u32 = 1;\n');
    writeFileSync(join(root, 'crates/ai-hist/src/relationship_graph.rs'), 'pub const SESSION_RELATIONSHIP_CONTRACT_VERSION: u32 = 1;\n');
    writeFileSync(join(root, 'crates/ai-hist/src/store.rs'), 'pub const SESSION_EVIDENCE_CONTRACT_VERSION: u32 = 1;\n');
    writeFileSync(join(root, 'crates/ai-hist/src/session_usage.rs'), 'pub const SESSION_USAGE_CONTRACT_VERSION: u32 = 1;\n');
    writeFileSync(
      join(root, 'crates/ai-hist/src/change_feed.rs'),
      'impl ChangeKind { pub fn as_str(self) -> &\'static str { match self { Self::Session => "session" } } }\n',
    );
    writeFileSync(
      join(root, 'crates/ai-hist/src/source_evidence.rs'),
      'impl EvidenceKind { pub fn as_str(self) -> &\'static str { match self { Self::History => "history" } } }\n',
    );
    writeFileSync(
      join(root, 'crates/ai-hist-napi/src/session_store.rs'),
      'pub const SESSION_STORE_OPS: &[&str] = &[OP_SESSION];\nconst OP_SESSION: &str = "session";\n',
    );
    writeFileSync(join(root, 'crates/ai-hist-napi/src/session_store/maintenance.rs'), '');
    writeFileSync(join(root, 'crates/ai-hist-napi/src/change_feed.rs'), '');

    // Introduce drift in every single dimension on TS side
    writeFileSync(
      join(root, 'sdk-ts/src/sdk-common.ts'),
      [
        'export const SESSION_CATALOG_CONTRACT_VERSION = 1;',
        'export const SESSION_HYDRATION_CONTRACT_VERSION = 1;',
        'export const SESSION_RELATIONSHIP_CONTRACT_VERSION = 1;',
        'export const SESSION_EVIDENCE_CONTRACT_VERSION = 1;',
        'export const SESSION_USAGE_CONTRACT_VERSION = 1;',
        "export const EVIDENCE_KINDS = Object.freeze(['history', 'extra'] as const);",
      ].join('\n'),
    );
    writeFileSync(
      join(root, 'sdk-ts/src/contracts.ts'),
      "export const CHANGE_KINDS = Object.freeze(['session', 'drifted'] as const);\n",
    );
    writeFileSync(
      join(root, 'sdk-ts/src/delivery-contracts.ts'),
      "export type HistoryEvidenceKind = 'session';\n",
    );
    writeFileSync(
      join(root, 'sdk-ts/src/native.ts'),
      "export const SESSION_STORE_OPS = Object.freeze({ session: 'session', extra: 'extra' } as const);\n",
    );

    const violations = checkRustTsContractSync(root);
    assert.ok(violations.some((v) => v.includes('SESSION_CATALOG_CONTRACT_VERSION')));
    assert.ok(violations.some((v) => v.includes('CHANGE_KINDS drift')));
    assert.ok(violations.some((v) => v.includes('EVIDENCE_KINDS drift')));
    assert.ok(violations.some((v) => v.includes('HistoryEvidenceKind must alias ChangeKind')));
    assert.ok(violations.some((v) => v.includes('SESSION_STORE_OPS drift')));
    assert.equal(violations.length, 5);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
