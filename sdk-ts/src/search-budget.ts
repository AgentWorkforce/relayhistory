import type { HistoryCursor, SearchMatch, SearchPage } from './contracts.js';

const FTS_OPERATORS = new Set(['AND', 'OR', 'NOT', 'NEAR']);

function extractQueryTerms(query?: string): string[] {
  if (!query) return [];
  const raw = query.match(/[\p{L}\p{N}_-]+/gu) ?? [];
  const terms: string[] = [];
  for (const token of raw) {
    if (FTS_OPERATORS.has(token)) continue;
    const lowered = token.toLowerCase();
    if (lowered && !terms.includes(lowered)) terms.push(lowered);
  }
  terms.sort((a, b) => b.length - a.length);
  return terms;
}

function isWordChar(ch: string | undefined): boolean {
  return ch !== undefined && /[\p{L}\p{N}_]/u.test(ch);
}

/**
 * Locate the best query-term hit inside `chars`, returning original codepoint
 * indices `[start, end)`. Prefers a whole-token match over an earlier substring
 * match, mapping through lowercase expansion (e.g. `İ` -> `i\u0307`) accurately.
 */
function findHitSpan(chars: string[], query?: string): [number, number] | null {
  const terms = extractQueryTerms(query);
  if (terms.length === 0 || chars.length === 0) return null;

  let lowered = '';
  const unitToChar: number[] = [];
  for (let i = 0; i < chars.length; i += 1) {
    const piece = chars[i].toLowerCase();
    for (let u = 0; u < piece.length; u += 1) unitToChar.push(i);
    lowered += piece;
  }

  let substringHit: [number, number] | null = null;
  for (const term of terms) {
    let from = 0;
    while (from <= lowered.length - term.length) {
      const idx = lowered.indexOf(term, from);
      if (idx === -1) break;
      const start = unitToChar[idx];
      const end = unitToChar[idx + term.length - 1] + 1;
      const whole = !isWordChar(chars[start - 1]) && !isWordChar(chars[end]);
      if (whole) return [start, end];
      if (!substringHit || start < substringHit[0]) substringHit = [start, end];
      from = idx + 1;
    }
  }
  return substringHit;
}

/**
 * Keep the first row addressable even if only its metadata fits. Search snippets
 * are at most 2000 codepoints. Probe that window instead of serializing a
 * potentially megabyte-sized prompt, and account for JSON escaping exactly.
 */
function fitFirstMatch(
  match: SearchMatch,
  fits: (row: SearchMatch) => boolean,
  query?: string,
): SearchMatch {
  const row = { ...match, prompt: '' };
  if (fits(row)) return row;

  const chars = Array.from(row.snippet);
  const offset = match.snippetStartOffset ?? 0;
  // A native window starting inside the text has a leading ellipsis that
  // isn't part of its offset. Strip it so `offset + start` maps directly back
  // to the original text's codepoints.
  if (offset > 0 && chars[0] === '…') chars.shift();
  const hasTrailingEllipsis = match.contentTruncated && chars.at(-1) === '…';
  const hit = findHitSpan(chars, query);
  const fallbackAnchor = offset === 0 ? 0 : hasTrailingEllipsis ? 0.4 : 1;

  function resize(size: number) {
    let start: number;
    if (size === 0) {
      start = 0;
    } else if (hit) {
      const [hitStart, hitEnd] = hit;
      const hitLen = hitEnd - hitStart;
      const desired = Math.min(hitStart, Math.floor(hitStart - (size - hitLen) * 0.4));
      start = Math.max(0, Math.min(desired, chars.length - size));
    } else {
      start = Math.floor((chars.length - size) * fallbackAnchor);
    }
    row.snippet = chars.slice(start, start + size).join('');
    row.snippetStartOffset = size ? offset + start : null;
    row.contentTruncated = match.contentTruncated || size < chars.length;
  }

  let low = 0;
  let high = chars.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    resize(mid);
    if (fits(row)) low = mid;
    else high = mid - 1;
  }
  resize(low);
  return row;
}

/**
 * Charge the compact JSON actually returned. The public usage counter still
 * counts only matches. Measure the small envelope separately so a page walk
 * never repeatedly serializes the already accepted prefix.
 */
export function applySearchBudget(
  matches: SearchMatch[],
  budget: number,
  nextCursor?: HistoryCursor | null,
  serializeMatch: (match: SearchMatch) => string = JSON.stringify,
  query?: string,
): SearchPage {
  const page: SearchPage = {
    matches: [], nextCursor: nextCursor ?? null, truncated: false, totalContentCharsUsed: 0,
  };
  for (const [index, match] of matches.entries()) {
    const more = index + 1 < matches.length;
    const cursor = more
      ? { timestampMs: match.timestampMs, id: match.id, matchSource: match.matchSource }
      : nextCursor ?? null;
    const fits = (length: number, truncated: boolean) => {
      const used = page.totalContentCharsUsed + length;
      const envelope = nextCursor === undefined ? 2 : JSON.stringify({
        matches: [], nextCursor: cursor, truncated, totalContentCharsUsed: used,
      }).length;
      return envelope + used + index <= budget; // one comma per preceding match
    };
    const length = match.prompt.length > budget ? null : serializeMatch(match).length;
    if (length === null || !fits(length, more)) {
      if (index > 0) break;
      const first = fitFirstMatch(match, (row) => fits(serializeMatch(row).length, true), query);
      page.matches.push(first);
      page.totalContentCharsUsed = serializeMatch(first).length;
      page.nextCursor = cursor;
      page.truncated = true;
      break;
    }
    page.matches.push(match);
    page.totalContentCharsUsed += length;
    page.nextCursor = cursor;
    page.truncated = more;
  }
  return page;
}
