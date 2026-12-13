import type { HistoryCursor, SearchMatch, SearchPage } from './contracts.js';

/**
 * Keep the first row addressable even if only its metadata fits. Search snippets
 * are at most 2000 codepoints. Probe that window instead of serializing a
 * potentially megabyte-sized prompt, and account for JSON escaping exactly.
 */
function fitFirstMatch(match: SearchMatch, fits: (row: SearchMatch) => boolean): SearchMatch {
  const row = { ...match, prompt: '', contentTruncated: true };
  if (fits(row)) return row;

  const chars = Array.from(row.snippet);
  const offset = match.snippetStartOffset ?? 0;
  // A native window starting inside the text has a leading ellipsis that
  // isn't part of its offset. Keep the tail for a tail match, or the native
  // 40% lead-in for a window clipped at both ends.
  if (offset > 0 && chars[0] === '…') chars.shift();
  const anchor = offset === 0 ? 0 : chars.at(-1) === '…' ? 0.4 : 1;
  function resize(size: number) {
    const start = Math.floor((chars.length - size) * anchor);
    row.snippet = chars.slice(start, start + size).join('');
    row.snippetStartOffset = size ? offset + start : null;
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
      const first = fitFirstMatch(match, (row) => fits(serializeMatch(row).length, true));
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
