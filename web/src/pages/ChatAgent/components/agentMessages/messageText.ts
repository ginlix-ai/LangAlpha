/** As much of a message as a one-line preview can show, with room to spare
 *  for the markup stripped from it. */
const PREVIEW_SOURCE = 2000;

/** A row of a table: a line that opens or closes on a pipe. */
const TABLE_ROW = /^[ \t]*\|[^\n]*$|^[^\n]*\|[ \t]*$/gm;

/** A run of emphasis, code or strike marks. A lone `~` is left out: it is
 *  "about" far more often than a strike (`~5%`). */
const MARKS = /[*_`]+|~{2,}/g;

const WORD = /[\p{L}\p{N}]/u;
const SPACE = /\s/;

/** A run of marks is dropped where it opens or closes a span: at a word's
 *  edge. Inside a word (`snake_case`, `x*y`) or alone between spaces
 *  (`2 * 3`) it is the text's own and stays. */
function dropMark(run: string, at: number, text: string): string {
  const before = text[at - 1] ?? '';
  const after = text[at + run.length] ?? '';
  if (WORD.test(before) && WORD.test(after)) return run;
  if ((before === '' || SPACE.test(before)) && (after === '' || SPACE.test(after))) return run;
  return '';
}

/** A message's markdown as one run of plain text, for a one-line preview.
 *  Each pattern stays linear on a long line, since it runs during render:
 *  the marks are matched as whole runs and judged by their neighbours in a
 *  callback, never by lookaround a run could backtrack through. */
export function plainPreview(markdown: string): string {
  return markdown
    .slice(0, PREVIEW_SOURCE)
    .replace(/```[^\n]*\n?/g, ' ')
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/^\s{0,3}(?:#{1,6}|>|[-*+]|\d+[.)])\s+/gm, '')
    .replace(/^[ \t]*\|?[ \t]*:?-[ \t:|-]*$/gm, ' ')
    .replace(TABLE_ROW, (row) => row.replaceAll('|', ' '))
    .replace(MARKS, dropMark)
    .replace(/\s+/g, ' ')
    .trim();
}

/** Each CJK character counts as a word, as a reader of those scripts counts length; anything else by whitespace. */
const CJK = /[\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af]/g;

/** How long a message reads, for the note under a clipped one. */
export function countWords(text: string): number {
  const cjk = text.match(CJK)?.length ?? 0;
  const rest = text.replace(CJK, ' ').split(/\s+/).filter(Boolean).length;
  return cjk + rest;
}
