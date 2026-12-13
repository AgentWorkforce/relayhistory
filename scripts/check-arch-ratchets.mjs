#!/usr/bin/env node
/**
 * Enforceable architectural CI ratchets for relayhistory.
 *
 * Guarantees that invariants established during architectural hardening cannot
 * regress in future PRs:
 * 1. Single owner for `discovery_state` SQL mutations (`crates/ai-hist/src/discovery_state.rs`),
 *    checked across multiline SQL string literals (excluding WHERE/RETURNING predicates)
 *    and explicit INSERT column lists.
 * 2. Explicit SQLite transaction intent (no raw `.unchecked_transaction()`,
 *    `::unchecked_transaction()`, `.transaction()`, or `Transaction::new_unchecked()`
 *    in production `crates/ai-hist/src/`; use `store::immediate_transaction*`,
 *    `store::with_write_savepoint`, or `store::read_snapshot*`).
 * 3. Rust <-> TypeScript single source of truth for contract versions,
 *    `SESSION_STORE_OPS`, `CHANGE_KINDS`, `EVIDENCE_KINDS`, and `HistoryEvidenceKind`.
 * 4. TypeScript strict typing ratchet (`noUnusedLocals: true`, zero `any` types,
 *    zero `as never`, zero `@ts-ignore`/`@ts-expect-error`/`@ts-nocheck`,
 *    bounded `as unknown as` baseline).
 */
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const DEFAULT_ROOT = resolve(fileURLToPath(new URL('..', import.meta.url)));

const MAX_TS_DOUBLE_CASTS = 1; // grandfathered: sdk-ts/src/session-evidence.ts

function walkFiles(dir, predicate, out = []) {
  for (const entry of readdirSync(dir)) {
    const full = join(dir, entry);
    const stat = statSync(full);
    if (stat.isDirectory()) {
      walkFiles(full, predicate, out);
    } else if (predicate(full)) {
      out.push(full);
    }
  }
  return out;
}

function isRustTestFile(rel) {
  const base = rel.split('/').pop() ?? '';
  return rel.includes('/tests/') || base === 'tests.rs' || base.endsWith('_tests.rs') || base.startsWith('tests_');
}

function isIdentChar(ch) {
  return ch !== undefined && /[A-Za-z0-9_]/.test(ch);
}

/**
 * Scan a Rust source string and return tokens/positions while skipping comments,
 * strings, raw strings, and char literals cleanly. Used by both `stripRustTestTail`
 * and SQL literal extraction.
 */
function scanRust(source) {
  const n = source.length;
  let i = 0;
  let line = 1;
  /** @type {Array<{ kind: 'code' | 'string' | 'comment' | 'char', start: number, end: number, line: number, raw?: string }>} */
  const tokens = [];

  const pushCode = (start, end, startLine) => {
    if (end > start) tokens.push({ kind: 'code', start, end, line: startLine });
  };

  let codeStart = 0;
  let codeLine = 1;

  while (i < n) {
    const ch = source[i];
    const next = source[i + 1];

    // Line comment
    if (ch === '/' && next === '/') {
      pushCode(codeStart, i, codeLine);
      const start = i;
      const startLine = line;
      while (i < n && source[i] !== '\n') i += 1;
      tokens.push({ kind: 'comment', start, end: i, line: startLine });
      codeStart = i;
      codeLine = line;
      continue;
    }

    // Nested block comment /* ... */
    if (ch === '/' && next === '*') {
      pushCode(codeStart, i, codeLine);
      const start = i;
      const startLine = line;
      i += 2;
      let depth = 1;
      while (i < n && depth > 0) {
        if (source[i] === '/' && source[i + 1] === '*') {
          depth += 1;
          i += 2;
        } else if (source[i] === '*' && source[i + 1] === '/') {
          depth -= 1;
          i += 2;
        } else {
          if (source[i] === '\n') line += 1;
          i += 1;
        }
      }
      tokens.push({ kind: 'comment', start, end: i, line: startLine });
      codeStart = i;
      codeLine = line;
      continue;
    }

    // Raw string: r"...", r#"..."#, br#"..."#
    if ((ch === 'r' || (ch === 'b' && next === 'r')) && !isIdentChar(source[i - 1])) {
      let j = ch === 'b' ? i + 2 : i + 1;
      let hashes = 0;
      while (j < n && source[j] === '#') {
        hashes += 1;
        j += 1;
      }
      if (j < n && source[j] === '"') {
        pushCode(codeStart, i, codeLine);
        const start = i;
        const startLine = line;
        j += 1;
        const contentStart = j;
        while (j < n) {
          if (source[j] === '\n') line += 1;
          if (source[j] === '"') {
            let k = j + 1;
            let matched = 0;
            while (matched < hashes && k < n && source[k] === '#') {
              matched += 1;
              k += 1;
            }
            if (matched === hashes) {
              const raw = source.slice(contentStart, j);
              i = k;
              tokens.push({ kind: 'string', start, end: i, line: startLine, raw });
              codeStart = i;
              codeLine = line;
              break;
            }
          }
          j += 1;
        }
        if (codeStart === i) continue;
        // Unterminated raw string fallback
        i = j;
        codeStart = i;
        codeLine = line;
        continue;
      }
    }

    // Standard string "..." or byte string b"..."
    if (ch === '"' || (ch === 'b' && next === '"' && !isIdentChar(source[i - 1]))) {
      pushCode(codeStart, i, codeLine);
      const start = i;
      const startLine = line;
      i += ch === 'b' ? 2 : 1;
      let decoded = '';
      while (i < n && source[i] !== '"') {
        if (source[i] === '\\' && i + 1 < n) {
          const esc = source[i + 1];
          if (esc === '\n' || (esc === '\r' && source[i + 2] === '\n')) {
            // Rust string line continuation: strip backslash, newline, and leading whitespace
            i += esc === '\r' ? 3 : 2;
            line += 1;
            while (i < n && (source[i] === ' ' || source[i] === '\t')) i += 1;
            continue;
          }
          decoded += esc === 'n' ? '\n' : esc === 't' ? '\t' : esc;
          i += 2;
          continue;
        }
        if (source[i] === '\n') line += 1;
        decoded += source[i];
        i += 1;
      }
      if (i < n && source[i] === '"') i += 1;
      tokens.push({ kind: 'string', start, end: i, line: startLine, raw: decoded });
      codeStart = i;
      codeLine = line;
      continue;
    }

    // Char literal 'a', '\n', '\'' vs lifetime 'a
    if (ch === '\'' || (ch === 'b' && next === '\'' && !isIdentChar(source[i - 1]))) {
      const start = i;
      const startLine = line;
      const q = ch === 'b' ? i + 1 : i;
      let end = -1;
      if (source[q + 1] === '\\') {
        // Escaped char literal like '\'', '\n', '\x7f', '\u{1234}'
        let k = q + 2;
        while (k < n && k < q + 14 && source[k] !== '\'' && source[k] !== '\n') k += 1;
        if (source[k] === '\'') end = k + 1;
      } else if (q + 2 < n && source[q + 2] === '\'' && source[q + 1] !== '\n') {
        end = q + 3;
      }
      if (end !== -1) {
        pushCode(codeStart, start, codeLine);
        tokens.push({ kind: 'char', start, end, line: startLine });
        i = end;
        codeStart = i;
        codeLine = line;
        continue;
      }
    }

    if (ch === '\n') line += 1;
    i += 1;
  }

  pushCode(codeStart, n, codeLine);
  return tokens;
}

/**
 * Strip `#[cfg(test)]` and `#[cfg(all(test, ...))]` items (modules, functions,
 * declarations) using a Rust lexer so braces inside strings, char literals, or
 * comments never skew nesting, and array types (`[u8; 4]`) never terminate early.
 * Preserves exact line numbers.
 */
export function stripRustTestTail(source) {
  const tokens = scanRust(source);
  const chars = source.split('');
  const blankRange = (start, end) => {
    for (let k = start; k < end; k += 1) {
      if (chars[k] !== '\n') chars[k] = ' ';
    }
  };

  let skipping = false;
  let sawBrace = false;
  let braceDepth = 0;
  let parenDepth = 0;
  let bracketDepth = 0;

  for (const tok of tokens) {
    if (tok.kind !== 'code') {
      if (skipping) blankRange(tok.start, tok.end);
      continue;
    }
    let idx = tok.start;
    while (idx < tok.end) {
      if (!skipping) {
        // Detect `#[cfg(test)]` or `#[cfg(all(test, ...))]`
        if (source[idx] === '#' && source[idx + 1] === '[') {
          const slice = source.slice(idx, tok.end);
          const m = slice.match(/^#\[\s*cfg\s*\(\s*(?:test|all\s*\(\s*test\b[^)]*\))\s*\)\s*\]/);
          if (m) {
            blankRange(idx, idx + m[0].length);
            idx += m[0].length;
            skipping = true;
            sawBrace = false;
            braceDepth = 0;
            parenDepth = 0;
            bracketDepth = 0;
            continue;
          }
        }
        idx += 1;
        continue;
      }

      // Inside a skipped #[cfg(test)] item: consume additional attributes on the
      // same item (e.g. #[allow(...)], #[test]), then the item body up to its
      // balancing `}` or top-level `;`.
      const ch = source[idx];
      if (chars[idx] !== '\n') chars[idx] = ' ';
      if (ch === '{') {
        braceDepth += 1;
        sawBrace = true;
      } else if (ch === '}') {
        braceDepth -= 1;
        if (sawBrace && braceDepth <= 0) {
          skipping = false;
        }
      } else if (ch === '(') {
        parenDepth += 1;
      } else if (ch === ')') {
        if (parenDepth > 0) parenDepth -= 1;
      } else if (ch === '[') {
        bracketDepth += 1;
      } else if (ch === ']') {
        if (bracketDepth > 0) bracketDepth -= 1;
      } else if (ch === ';' && !sawBrace && braceDepth === 0 && parenDepth === 0 && bracketDepth === 0) {
        skipping = false;
      }
      idx += 1;
    }
  }

  return chars.join('');
}

// A Rust format! placeholder alone does not establish ownership. Check for
// either a positional argument or a captured local bound to the owner.
function ownerAssignmentFor(source, token) {
  if (/^\s*,\s*crate::discovery_state::\w+_UPSERT_ASSIGN\b/.test(source.slice(token.end))) {
    return '{}';
  }
  if (/let discovery_state_assign = crate::discovery_state::\w+_UPSERT_ASSIGN;\s*[^;]*$/.test(source.slice(0, token.start))) {
    return '{discovery_state_assign}';
  }
  return null;
}

/** Recognize explicit INSERT targets, including SQLite conflict clauses.
 * SELECT inputs and VALUES expressions are not assignment targets. */
function insertsDiscoveryState(stmt, file, ownerAssignment) {
  const insert = /\b(?:INSERT(?:\s+OR\s+\w+)?|REPLACE)\s+INTO\s+(?:\w+\s*\.\s*)?(\w+)(?:\s+AS\s+\w+)?\s*\(([^()]*)\)/i.exec(stmt);
  if (!insert) return false;
  const [, table, columns] = insert;
  if (!columns.split(',').some((column) => column.trim().toLowerCase() === 'discovery_state')) return false;

  // The four production upserts initialize a new row and interpolate the
  // owner's merge expression on conflict. Still check their SET clauses below.
  const body = stmt.slice(insert.index + insert[0].length);
  const assignments = body.split(/\bDO\s+UPDATE\s+SET\b/i)[1];
  if (ownerAssignment && assignments?.includes(ownerAssignment)) return false;

  // Legacy migrations copy existing state without replacing a destination row.
  if (/^INSERT\s+OR\s+IGNORE\b/i.test(insert[0]) && /^\s*SELECT\b/i.test(body)) {
    if (file === 'store.rs' && table === 'session_presences') {
      return !/source_stamp,\s*discovery_state\s+FROM sessions\b/.test(body);
    }
    if (file === 'observations/schema.rs' && table === 'session_observations') {
      return !/COALESCE\(discovery_state,\s*\?\),\s*\?,0\s+FROM session_presences\b/.test(body);
    }
    if (file === 'providers/antigravity/migrate.rs' && table === 'sessions') {
      return !/source_stamp,\s*discovery_state,\s*project_key,.*\bFROM sessions\b/.test(body);
    }
  }
  return true;
}

/** Check SET targets and INSERT column lists in Rust SQL literals. */
function sqlMutatesDiscoveryState(sql, file, ownerAssignment) {
  // Mask literals and comments before splitting statements. Unquote simple
  // SQLite identifiers so the same target check covers each spelling.
  const normalized = sql.replace(/'(?:''|[^'])*'|--[^\n]*|\/\*[\s\S]*?\*\/|"\w+"|`\w+`|\[\w+\]/g,
    (token) => {
      if (token.startsWith("'")) return '?';
      if (token.startsWith('--') || token.startsWith('/*')) return ' ';
      return token.slice(1, -1);
    });
  for (const stmt of normalized.split(';')) {
    if (insertsDiscoveryState(stmt, file, ownerAssignment)) return true;
    const setRe = /\bSET\b/gi;
    let m;
    while ((m = setRe.exec(stmt)) !== null) {
      let idx = m.index + m[0].length;
      let parenDepth = 0;
      let caseDepth = 0;
      let topLevel = '';
      while (idx < stmt.length) {
        const ch = stmt[idx];
        if (ch === '(') {
          parenDepth += 1;
          idx += 1;
          continue;
        }
        if (ch === ')' && parenDepth > 0) {
          parenDepth -= 1;
          idx += 1;
          continue;
        }
        if (parenDepth === 0 && !isIdentChar(stmt[idx - 1])) {
          const tail = stmt.slice(idx);
          if (caseDepth === 0 && /^(?:WHERE|RETURNING)\b/i.test(tail)) {
            break;
          }
          if (/^CASE\b/i.test(tail)) {
            caseDepth += 1;
            idx += 4;
            continue;
          }
          if (/^END\b/i.test(tail) && caseDepth > 0) {
            caseDepth -= 1;
            idx += 3;
            continue;
          }
        }
        if (parenDepth === 0 && caseDepth === 0) {
          topLevel += ch;
        }
        idx += 1;
      }
      // In SQLite SET clauses, an assignment target is an unqualified column
      // name immediately following `SET` (start of clause) or `,`.
      if (/(?:^|,)\s*discovery_state\s*=/i.test(topLevel)) {
        return true;
      }
    }
  }
  return false;
}

/** Check 1: Single owner for `discovery_state` SQL writes. */
export function checkDiscoveryStateOwner(repoRoot = DEFAULT_ROOT) {
  const srcRoot = join(repoRoot, 'crates', 'ai-hist', 'src');
  const violations = [];
  const files = walkFiles(srcRoot, (p) => p.endsWith('.rs'));
  for (const file of files) {
    const rel = relative(repoRoot, file).replace(/\\/g, '/');
    if (rel === 'crates/ai-hist/src/discovery_state.rs') continue;
    if (isRustTestFile(rel)) continue;
    const prod = stripRustTestTail(readFileSync(file, 'utf8'));
    for (const tok of scanRust(prod)) {
      if (tok.kind !== 'string' || !tok.raw || !/discovery_state/i.test(tok.raw)) continue;
      const path = relative(srcRoot, file).replace(/\\/g, '/');
      if (sqlMutatesDiscoveryState(tok.raw, path, ownerAssignmentFor(prod, tok))) {
        violations.push(`${rel}:${tok.line}: direct SQL write to discovery_state outside discovery_state.rs`);
      }
    }
  }
  return violations;
}

function lineNumberAt(text, offset) {
  let line = 1;
  for (let i = 0; i < offset; i += 1) {
    if (text[i] === '\n') line += 1;
  }
  return line;
}

/** Check 2: No raw `.unchecked_transaction()`, `.transaction()`, or `Transaction::new_unchecked()` in production `crates/ai-hist/src/`. */
export function checkExplicitTransactions(repoRoot = DEFAULT_ROOT) {
  const srcRoot = join(repoRoot, 'crates', 'ai-hist', 'src');
  const violations = [];
  const files = walkFiles(srcRoot, (p) => p.endsWith('.rs'));
  const forbidden = [
    { re: /(?:\.|::)unchecked_transaction\s*\(/g, label: 'raw unchecked_transaction()' },
    { re: /\.transaction\s*\(/g, label: 'raw .transaction()' },
    { re: /\bTransaction::new_unchecked\s*\(/g, label: 'raw Transaction::new_unchecked()' },
  ];
  for (const file of files) {
    const rel = relative(repoRoot, file).replace(/\\/g, '/');
    if (rel === 'crates/ai-hist/src/store/tx.rs') continue;
    if (isRustTestFile(rel)) continue;
    const prod = stripRustTestTail(readFileSync(file, 'utf8'));
    // Strip strings and comments using UTF-16 code-unit offsets so astral chars never shift indices
    const codeChars = prod.split('');
    for (const tok of scanRust(prod)) {
      if (tok.kind !== 'code') {
        for (let k = tok.start; k < tok.end; k += 1) {
          if (codeChars[k] !== '\n') codeChars[k] = ' ';
        }
      }
    }
    const cleaned = codeChars.join('');
    for (const { re, label } of forbidden) {
      re.lastIndex = 0;
      for (const m of cleaned.matchAll(re)) {
        const lineNo = lineNumberAt(cleaned, m.index ?? 0);
        violations.push(`${rel}:${lineNo}: ${label} — use store::immediate_transaction*, store::with_write_savepoint, or store::read_snapshot*`);
      }
    }
  }
  return violations;
}

function stripTsComments(source) {
  let out = '';
  let i = 0;
  const n = source.length;
  while (i < n) {
    const ch = source[i];
    const next = source[i + 1];
    if (ch === '/' && next === '/') {
      while (i < n && source[i] !== '\n') {
        out += ' ';
        i += 1;
      }
      continue;
    }
    if (ch === '/' && next === '*') {
      out += '  ';
      i += 2;
      while (i < n && !(source[i] === '*' && source[i + 1] === '/')) {
        out += source[i] === '\n' ? '\n' : ' ';
        i += 1;
      }
      if (i < n) {
        out += '  ';
        i += 2;
      }
      continue;
    }
    if (ch === '\'' || ch === '"' || ch === '`') {
      const quote = ch;
      out += ch;
      i += 1;
      while (i < n && source[i] !== quote) {
        if (source[i] === '\\' && i + 1 < n) {
          out += source[i] + source[i + 1];
          i += 2;
          continue;
        }
        out += source[i];
        i += 1;
      }
      if (i < n) {
        out += source[i];
        i += 1;
      }
      continue;
    }
    out += ch;
    i += 1;
  }
  return out;
}

/**
 * Strip TS comments and string literal text while preserving exact line numbers
 * AND keeping executable `${...}` template interpolations visible for typing checks.
 */
function stripTsCommentsAndStrings(source) {
  let out = '';
  let i = 0;
  const n = source.length;
  // Stack of brace depths for active template `${...}` interpolations.
  const templateBraceStack = [];

  while (i < n) {
    const ch = source[i];
    const next = source[i + 1];

    if (ch === '/' && next === '/') {
      while (i < n && source[i] !== '\n') {
        out += ' ';
        i += 1;
      }
      continue;
    }
    if (ch === '/' && next === '*') {
      out += '  ';
      i += 2;
      while (i < n && !(source[i] === '*' && source[i + 1] === '/')) {
        out += source[i] === '\n' ? '\n' : ' ';
        i += 1;
      }
      if (i < n) {
        out += '  ';
        i += 2;
      }
      continue;
    }
    if (ch === '\'' || ch === '"') {
      const quote = ch;
      out += ' ';
      i += 1;
      while (i < n && source[i] !== quote) {
        if (source[i] === '\\' && i + 1 < n) {
          out += source[i + 1] === '\n' ? ' \n' : '  ';
          i += 2;
          continue;
        }
        out += source[i] === '\n' ? '\n' : ' ';
        i += 1;
      }
      if (i < n) {
        out += ' ';
        i += 1;
      }
      continue;
    }
    if (ch === '`') {
      // Blank template text, but re-enter code scanning on `${`.
      out += ' ';
      i += 1;
      while (i < n) {
        if (source[i] === '\\' && i + 1 < n) {
          out += source[i + 1] === '\n' ? ' \n' : '  ';
          i += 2;
          continue;
        }
        if (source[i] === '`') {
          out += ' ';
          i += 1;
          break;
        }
        if (source[i] === '$' && source[i + 1] === '{') {
          out += '  ';
          i += 2;
          templateBraceStack.push(0);
          break;
        }
        out += source[i] === '\n' ? '\n' : ' ';
        i += 1;
      }
      continue;
    }
    if (templateBraceStack.length > 0) {
      if (ch === '{') {
        templateBraceStack[templateBraceStack.length - 1] += 1;
      } else if (ch === '}') {
        if (templateBraceStack[templateBraceStack.length - 1] === 0) {
          // End of `${...}` interpolation: resume scanning template text
          templateBraceStack.pop();
          out += ' ';
          i += 1;
          while (i < n) {
            if (source[i] === '\\' && i + 1 < n) {
              out += source[i + 1] === '\n' ? ' \n' : '  ';
              i += 2;
              continue;
            }
            if (source[i] === '`') {
              out += ' ';
              i += 1;
              break;
            }
            if (source[i] === '$' && source[i + 1] === '{') {
              out += '  ';
              i += 2;
              templateBraceStack.push(0);
              break;
            }
            out += source[i] === '\n' ? '\n' : ' ';
            i += 1;
          }
          continue;
        }
        templateBraceStack[templateBraceStack.length - 1] -= 1;
      }
    }
    out += ch;
    i += 1;
  }
  return out;
}

function extractRustConstU32(filePath, constName) {
  const text = readFileSync(filePath, 'utf8');
  const m = text.match(new RegExp(`^\\s*pub const ${constName}:\\s*u32\\s*=\\s*(\\d+);`, 'm'));
  return m ? Number(m[1]) : null;
}

function extractTsConstNumber(filePath, constName) {
  const text = stripTsComments(readFileSync(filePath, 'utf8'));
  const m = text.match(new RegExp(`export const ${constName}\\s*=\\s*(\\d+);`));
  return m ? Number(m[1]) : null;
}

function extractRustAsStrVariants(text, enumName) {
  const implMatch = text.match(new RegExp(`^\\s*impl\\s+${enumName}\\b`, 'm'));
  if (!implMatch) return [];
  const implIdx = implMatch.index;
  const fnMatch = text.slice(implIdx).match(/pub\s+(?:const\s+)?fn\s+as_str\s*\(\s*self\s*\)/);
  if (!fnMatch) return [];
  const start = implIdx + fnMatch.index;
  const openBrace = text.indexOf('{', start);
  if (openBrace === -1) return [];
  let depth = 0;
  let end = -1;
  for (let i = openBrace; i < text.length; i += 1) {
    if (text[i] === '{') depth += 1;
    else if (text[i] === '}') {
      depth -= 1;
      if (depth === 0) {
        end = i;
        break;
      }
    }
  }
  if (end === -1) return [];
  const body = text.slice(openBrace, end + 1);
  return [...body.matchAll(/=>\s*"([a-z_]+)"/g)].map((m) => m[1]);
}

function extractTsFrozenStrings(text, constName) {
  const clean = stripTsComments(text);
  const m = clean.match(new RegExp(`export const ${constName}\\s*=\\s*Object\\.freeze\\(\\[([\\s\\S]*?)\\]\\s*(?:as const)?\\)`));
  if (!m) return [];
  return [...m[1].matchAll(/'([a-z_]+)'/g)].map((x) => x[1]);
}

function extractRustSessionStoreOps(repoRoot) {
  const napiDir = join(repoRoot, 'crates', 'ai-hist-napi', 'src');
  const opValues = new Map();
  for (const rel of ['session_store.rs', 'session_store/maintenance.rs', 'change_feed.rs']) {
    const text = readFileSync(join(napiDir, rel), 'utf8');
    for (const m of text.matchAll(/(?:pub\s+)?const\s+(OP_[A-Z0-9_]+)\s*:\s*&str\s*=\s*"([a-z_]+)";/g)) {
      opValues.set(m[1], m[2]);
    }
  }
  const sessionStoreRs = readFileSync(join(napiDir, 'session_store.rs'), 'utf8');
  const arrayMatch = sessionStoreRs.match(/pub const SESSION_STORE_OPS\s*:\s*&\[&str\]\s*=\s*&\[([\s\S]*?)\];/);
  if (!arrayMatch) return [];
  const ops = [];
  for (const raw of arrayMatch[1].split(',')) {
    const item = raw.replace(/\/\/.*$/gm, '').trim();
    if (!item) continue;
    const literal = item.match(/^"([a-z_]+)"$/);
    if (literal) {
      ops.push(literal[1]);
      continue;
    }
    const ident = item.split('::').pop();
    if (ident && opValues.has(ident)) {
      ops.push(opValues.get(ident));
    } else {
      ops.push(`UNRESOLVED:${item}`);
    }
  }
  return ops.sort();
}

/** Check 3: Rust <-> TypeScript shared contract & vocabulary sync. */
export function checkRustTsContractSync(repoRoot = DEFAULT_ROOT) {
  const violations = [];
  const sdkCommon = join(repoRoot, 'sdk-ts', 'src', 'sdk-common.ts');
  const contracts = join(repoRoot, 'sdk-ts', 'src', 'contracts.ts');
  const deliveryContracts = join(repoRoot, 'sdk-ts', 'src', 'delivery-contracts.ts');
  const nativeTs = join(repoRoot, 'sdk-ts', 'src', 'native.ts');

  const versionChecks = [
    ['SESSION_CATALOG_CONTRACT_VERSION', join(repoRoot, 'crates/ai-hist/src/discover.rs')],
    ['SESSION_HYDRATION_CONTRACT_VERSION', join(repoRoot, 'crates/ai-hist/src/ingest/hydrate.rs')],
    ['SESSION_RELATIONSHIP_CONTRACT_VERSION', join(repoRoot, 'crates/ai-hist/src/relationship_graph.rs')],
    ['SESSION_EVIDENCE_CONTRACT_VERSION', join(repoRoot, 'crates/ai-hist/src/store.rs')],
    ['SESSION_USAGE_CONTRACT_VERSION', join(repoRoot, 'crates/ai-hist/src/session_usage.rs')],
  ];
  for (const [name, rustPath] of versionChecks) {
    const rustVal = extractRustConstU32(rustPath, name);
    const tsVal = extractTsConstNumber(sdkCommon, name);
    if (rustVal === null || tsVal === null || rustVal !== tsVal) {
      violations.push(`contract version drift for ${name}: Rust=${rustVal} vs TS=${tsVal}`);
    }
  }

  // CHANGE_KINDS sync
  const changeFeedRs = readFileSync(join(repoRoot, 'crates/ai-hist/src/change_feed.rs'), 'utf8');
  const rustChangeKinds = extractRustAsStrVariants(changeFeedRs, 'ChangeKind');
  const tsChangeKinds = extractTsFrozenStrings(readFileSync(contracts, 'utf8'), 'CHANGE_KINDS');
  if (rustChangeKinds.length === 0 || JSON.stringify(rustChangeKinds) !== JSON.stringify(tsChangeKinds)) {
    violations.push(`CHANGE_KINDS drift: Rust=[${rustChangeKinds.join(',')}] vs TS=[${tsChangeKinds.join(',')}]`);
  }

  // EVIDENCE_KINDS sync
  const sourceEvidenceRs = readFileSync(join(repoRoot, 'crates/ai-hist/src/source_evidence.rs'), 'utf8');
  const rustEvidenceKinds = extractRustAsStrVariants(sourceEvidenceRs, 'EvidenceKind');
  const tsEvidenceKinds = extractTsFrozenStrings(readFileSync(sdkCommon, 'utf8'), 'EVIDENCE_KINDS');
  if (rustEvidenceKinds.length === 0 || JSON.stringify(rustEvidenceKinds) !== JSON.stringify(tsEvidenceKinds)) {
    violations.push(`EVIDENCE_KINDS drift: Rust=[${rustEvidenceKinds.join(',')}] vs TS=[${tsEvidenceKinds.join(',')}]`);
  }

  // HistoryEvidenceKind must alias ChangeKind (single source of truth)
  const deliveryText = stripTsComments(readFileSync(deliveryContracts, 'utf8'));
  if (!/export type HistoryEvidenceKind\s*=\s*ChangeKind;/.test(deliveryText)) {
    violations.push('sdk-ts/src/delivery-contracts.ts: HistoryEvidenceKind must alias ChangeKind rather than hand-copying kinds');
  }

  // SESSION_STORE_OPS sync (Rust ai-hist-napi/src/session_store.rs vs TS native.ts)
  const rustOps = extractRustSessionStoreOps(repoRoot);
  const nativeText = stripTsComments(readFileSync(nativeTs, 'utf8'));
  const tsOpsMatch = nativeText.match(/export const SESSION_STORE_OPS\s*=\s*Object\.freeze\(\{([\s\S]*?)\}(?:\s*as\s+const)?\)/);
  const tsOps = tsOpsMatch
    ? [...tsOpsMatch[1].matchAll(/:\s*'([a-z_]+)'/g)].map((m) => m[1]).sort()
    : [];
  if (rustOps.length === 0 || JSON.stringify(rustOps) !== JSON.stringify(tsOps)) {
    violations.push(`SESSION_STORE_OPS drift: Rust=[${rustOps.join(',')}] vs TS=[${tsOps.join(',')}]`);
  }

  return violations;
}

/** Check 4: TypeScript strict typing ratchet. */
export function checkTypeScriptTypingRatchet(repoRoot = DEFAULT_ROOT) {
  const violations = [];
  const tsconfig = JSON.parse(readFileSync(join(repoRoot, 'sdk-ts', 'tsconfig.json'), 'utf8'));
  if (tsconfig.compilerOptions?.noUnusedLocals !== true) {
    violations.push('sdk-ts/tsconfig.json must keep compilerOptions.noUnusedLocals = true');
  }
  const srcDir = join(repoRoot, 'sdk-ts', 'src');
  const files = walkFiles(srcDir, (p) => p.endsWith('.ts') && !p.endsWith('.test.ts'));
  let doubleCasts = 0;
  const anyPattern = /(?::\s*any\b|\bas\s+any\b|=>\s*any\b|[<,|&]\s*any\b|\btype\s+\w+\s*=\s*any\b|<any>\s*\w)/;

  for (const file of files) {
    const rel = relative(repoRoot, file).replace(/\\/g, '/');
    const rawText = readFileSync(file, 'utf8');

    // Ban TS suppression directives in comments
    const rawLines = rawText.split('\n');
    for (let i = 0; i < rawLines.length; i += 1) {
      if (/\/\/\s*@ts-(?:ignore|expect-error|nocheck)\b|\/\*\s*@ts-(?:ignore|expect-error|nocheck)\b/.test(rawLines[i])) {
        violations.push(`${rel}:${i + 1}: forbidden @ts-ignore/@ts-expect-error/@ts-nocheck directive`);
      }
    }

    const clean = stripTsCommentsAndStrings(rawText);
    const lines = clean.split('\n');
    for (let i = 0; i < lines.length; i += 1) {
      const line = lines[i];
      if (anyPattern.test(line)) {
        violations.push(`${rel}:${i + 1}: forbidden \`any\` type in production TypeScript`);
      }
      if (/\bas\s+never\b/.test(line)) {
        violations.push(`${rel}:${i + 1}: forbidden \`as never\` cast in production TypeScript`);
      }
    }
    // Count every double cast across newlines and parenthesized forms `(x as unknown) as Y`
    doubleCasts += [...clean.matchAll(/\bas\s+unknown\s*\)?\s*as\b/g)].length;
  }
  if (doubleCasts > MAX_TS_DOUBLE_CASTS) {
    violations.push(`sdk-ts production \`as unknown as\` count (${doubleCasts}) exceeds ratchet baseline (${MAX_TS_DOUBLE_CASTS})`);
  }
  return violations;
}

export function runAllRatchets(repoRoot = DEFAULT_ROOT) {
  return [
    ...checkDiscoveryStateOwner(repoRoot),
    ...checkExplicitTransactions(repoRoot),
    ...checkRustTsContractSync(repoRoot),
    ...checkTypeScriptTypingRatchet(repoRoot),
  ];
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const violations = runAllRatchets();
  if (violations.length > 0) {
    console.error(`Architectural ratchet failed (${violations.length} violation(s)):`);
    for (const v of violations) console.error(`  - ${v}`);
    process.exit(1);
  }
  console.log('All architectural ratchets passed (0 violations).');
}
