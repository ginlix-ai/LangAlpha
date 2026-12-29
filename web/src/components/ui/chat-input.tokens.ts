/**
 * The text that stands in a draft for what is drawn there as a chip: a quote,
 * a thread, a bot. A textarea can hold no markup, so a chip is blank room for
 * its icon and then its words, which `DraftTokenLayer` draws over.
 */

/** About what a sent chip shows before it clips. A wide character counts for two. */
const TOKEN_WIDTH = 38;
export const WIDE_CHAR = /[\u2E80-\uA4CF\uAC00-\uD7A3\uF900-\uFAFF\uFE30-\uFE4F\uFF00-\uFF60\uFFE0-\uFFE6]/;

/** Holds the line against a break, and takes no room of its own. */
export const JOIN = '\u2060';
/** Blank room in the draft for the icon the layer draws there, and the gap after it. */
export const TOKEN_LEAD = `\u2003${JOIN}\u2002${JOIN}`;
/** Room after the words, for a chip with a fill. */
export const FILL_TAIL = '\u2009';

/** What a person can tell a token by. */
export const shown = (token: string) => token.replaceAll(JOIN, '');

/**
 * A token reading `label`. Its words wrap as the text around them does, so a
 * long one fills the line it starts on; only its icon holds to its first word.
 * The closing joiner is what stops one token being the start of another. A token
 * is how the send finds what it stands for, so one that would read as one of
 * `taken`, those in the draft, is numbered; one that would only match one of
 * `left`, deleted but an undo away, differs from it out of sight.
 */
export function mintToken(label: string, taken: readonly string[], left: readonly string[] = [], tail = ''): string {
  let width = 0;
  let words = '';
  for (const char of label.replaceAll(JOIN, '')) {
    width += WIDE_CHAR.test(char) ? 2 : 1;
    if (width > TOKEN_WIDTH) {
      words += '…';
      break;
    }
    words += char;
  }
  const inDraft = new Set(taken.map(shown));
  let ending = `${words}${tail}${JOIN}`;
  for (let n = 2; inDraft.has(shown(TOKEN_LEAD + ending)); n++) ending = `${words} ${n}${tail}${JOIN}`;
  let lead = TOKEN_LEAD;
  while (left.includes(lead + ending)) lead += JOIN;
  return lead + ending;
}

export const escapeToken = (token: string) => token.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
