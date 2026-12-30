/**
 * Word matching for the app's local searches (the Settings rail, the command
 * palette). A query matches a text when every word of it appears somewhere in
 * the text, in any order, so "dark theme" finds "Theme: dark". Case folds;
 * nothing else does, because a fuzzier rule (initials, typos) surfaces rows a
 * reader cannot see the reason for.
 */

/** The query's words, lowercased; none for a blank query. */
export function queryWords(query: string): string[] {
  return query.trim().toLowerCase().split(/\s+/).filter(Boolean);
}

/** Whether every word appears in `text`. */
export function matchesAllWords(text: string, words: readonly string[]): boolean {
  const folded = text.toLowerCase();
  return words.every((word) => folded.includes(word));
}

/**
 * How well `label` answers the words, lower being better, or null when the
 * label and its `extra` text together miss a word. A label that starts with
 * the query beats one with a word starting with it, which beats one that only
 * contains it, which beats a match found only in `extra` (aliases, a
 * description, the section a setting sits in).
 */
export function matchRank(label: string, words: readonly string[], extra = ''): number | null {
  if (words.length === 0) return null;
  const folded = label.toLowerCase();
  if (!matchesAllWords(`${folded} ${extra}`, words)) return null;
  const phrase = words.join(' ');
  if (folded.startsWith(phrase)) return 0;
  if (words.every((word) => folded.startsWith(word) || folded.includes(` ${word}`))) return 1;
  if (matchesAllWords(folded, words)) return 2;
  return 3;
}

/** A Latin word this short, or a phrase that begins with one, is found only where a word starts, as the server's search reads it: "ai" is not in "said". */
const WORD_START = /^[a-z0-9]{1,2}(?!\S)/i;

const literal = (text: string) => text.replace(/[\\^$.*+?()[\]{}|/]/g, '\\$&');

/**
 * What to mark in `text` for the words searched: the words together as typed
 * where it says them so, which is what was looked for, else each of them.
 */
export function searchedTerms(text: string, words: readonly string[]): readonly string[] {
  if (words.length < 2) return words;
  const phrase = words.join(' ');
  return matchSpans(text, [phrase]).length > 0 ? [phrase] : words;
}

/** The [start, end) spans of `text` the words cover, merged and in order, for marking a match. A word may be a phrase, any space in it any run of them. */
export function matchSpans(text: string, words: readonly string[]): [number, number][] {
  const spans: [number, number][] = [];
  for (const word of words) {
    if (!word) continue;
    // Read off the text as it is: lower case can be longer ("İ"), which would shift every span after it.
    const body = word.split(/\s+/).map(literal).join('\\s+');
    const find = new RegExp(WORD_START.test(word) ? `(?<![\\p{L}\\p{N}_])${body}` : body, 'giu');
    for (const { index, 0: found } of text.matchAll(find)) spans.push([index, index + found.length]);
  }
  spans.sort((a, b) => a[0] - b[0]);
  const merged: [number, number][] = [];
  for (const span of spans) {
    const last = merged[merged.length - 1];
    if (last && span[0] <= last[1]) last[1] = Math.max(last[1], span[1]);
    else merged.push([span[0], span[1]]);
  }
  return merged;
}
