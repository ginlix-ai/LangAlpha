/**
 * The words a search found, marked where a turn shows them, through the CSS
 * Highlight API: React owns the transcript's DOM, and a mark element put in it
 * would be lost, or break it, at the next render. A browser without the API
 * marks nothing; the jump still lands on the words.
 */
import { useCallback, useEffect, useRef } from 'react';
import { matchSpans, queryWords, searchedTerms } from '@/lib/textMatch';
import { announceUnclip } from '../../utils/anchoredToggle';

const NAME = 'search-match';
/** The one a find bar stands on, over the rest. */
const CURRENT = 'search-current';
/** What ends a line of prose: words either side of one never read as one word. */
const BLOCK = 'p, li, td, th, pre, h1, h2, h3, h4, h5, h6, blockquote, dt, dd, summary, div';

const canMark = () => typeof Highlight === 'function' && typeof CSS !== 'undefined' && !!CSS.highlights;

/** Stands for that end in the text read: no space, so no phrase runs over it. */
const EDGE = '\0';

/** Whether `el` holds the message's own words: its Markdown, a person's
 *  bubble or a workflow's plain result, less drawn math, whose hidden half
 *  repeats it. */
const isProse = (el: Element) => !!el.closest('.markdown-root, .pf-bubble, [data-run-result]') && !el.closest('.katex, .sr-only');

/** The closed `<details>` hiding `el`, or null. */
function shutOver(el: Element | null): HTMLDetailsElement | null {
  // Its own summary shows, but not one inside another closed one.
  const shown = el?.closest('summary')?.parentElement;
  let shut = el?.closest<HTMLDetailsElement>('details:not([open])') ?? null;
  if (shut && shut === shown) shut = shut.parentElement?.closest<HTMLDetailsElement>('details:not([open])') ?? null;
  return shut;
}

/** Shows words that something the reader could open covers. */
export function uncover(range: Range): void {
  const el = range.startContainer.parentElement;
  for (let shut = shutOver(el); shut; shut = shutOver(el)) shut.open = true;
  announceUnclip(el);
}

/** The prose of `bubble` as one text, and the nodes it was read from. */
interface Prose {
  text: string;
  nodes: { node: Text; at: number }[];
}

function readProse(bubble: Element): Prose {
  const nodes: Prose['nodes'] = [];
  let text = '';
  let block: Element | null = null;
  const walker = document.createTreeWalker(bubble, NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT);
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    if (!(node instanceof Text)) {
      if ((node as Element).tagName === 'BR') text += '\n';
      continue;
    }
    const parent = node.parentElement;
    if (!parent || !isProse(parent)) continue;
    const own = parent.closest(BLOCK);
    if (own !== block) text += EDGE;
    block = own;
    nodes.push({ node, at: text.length });
    text += node.data;
  }
  return { text, nodes };
}

/** Where `terms` are in `prose`, in reading order. One may cross elements (part of it bold). */
function rangesIn({ text, nodes }: Prose, terms: readonly string[]): Range[] {
  let i = 0;
  /** The node holding character `at`; spans come in order, so the search only moves on. */
  const holding = (at: number) => {
    while (i + 1 < nodes.length && nodes[i + 1].at <= at) i++;
    return nodes[i];
  };
  return matchSpans(text, terms).map(([from, to]) => {
    const range = document.createRange();
    const start = holding(from);
    range.setStart(start.node, from - start.at);
    const end = holding(to - 1);
    range.setEnd(end.node, to - end.at);
    return range;
  });
}

/**
 * Where the words searched for are in the prose of `bubbles`, in reading
 * order: the words together as typed where any of them says them so, else
 * each word. The bubbles of `lead`, which the match must be in, are read by
 * what they say themselves: the phrase said elsewhere is no reason to leave
 * out the words they were found by.
 */
export function wordRanges(bubbles: readonly Element[], query: string, lead: readonly Element[] = bubbles): Range[] {
  const words = queryWords(query);
  // A bubble drawn inside another (a run of messages opened) is read as part of it.
  const outer = [...new Set(bubbles)].filter((one) => !bubbles.some((other) => other !== one && other.contains(one)));
  const read = outer.map((bubble) => ({ prose: readProse(bubble), leads: lead.some((el) => bubble.contains(el)) }));
  const termsOf = (some: typeof read) => searchedTerms(some.map(({ prose }) => prose.text).join(EDGE), words);
  const [own, any] = [termsOf(read.filter(({ leads }) => leads)), termsOf(read)];
  return read.flatMap(({ prose, leads }) => rangesIn(prose, leads ? own : any));
}

/** The block of prose `range` starts in, which the arrival tint covers. */
export function blockOf(range: Range): HTMLElement | null {
  return range.startContainer.parentElement?.closest<HTMLElement>(BLOCK) ?? null;
}

/** The message `range` is in, as the transcript names it (`findMessageElement`). */
export function messageAt(range: Range): HTMLElement | null {
  return range.startContainer.parentElement?.closest<HTMLElement>('[data-message-id], [data-message-ids]') ?? null;
}

/** Whose words `range` is in: a person's bubble, or an answer. */
export const sideAt = (range: Range): 'user' | 'agent' => (range.startContainer.parentElement?.closest('.pf-bubble') ? 'user' : 'agent');

/** How much is read out either side of a match. */
const SAID_AROUND = 80;

/** The words around `range`, within its paragraph, to read out. */
export function saidAt(range: Range): string {
  const block = blockOf(range);
  if (!block) return range.toString();
  const before = document.createRange();
  before.setStart(block, 0);
  before.setEnd(range.startContainer, range.startOffset);
  const at = before.toString().length;
  const text = block.textContent ?? '';
  const [from, to] = [Math.max(0, at - SAID_AROUND), at + range.toString().length + SAID_AROUND];
  return `${from > 0 ? '…' : ''}${text.slice(from, to).trim()}${to < text.length ? '…' : ''}`;
}

export interface WordMarks {
  /** Where the match stood on is now, or null once the words are gone. */
  at: () => Range | null;
  /** Stands on the next match, or the one before; false past either end. */
  step: (by: 1 | -1) => boolean;
  clear: () => void;
}

interface MarkOptions {
  /** The bubbles the match stood on first must be in. */
  lead?: () => HTMLElement[];
  /** The end of them it is taken from. */
  end?: 'first' | 'last';
  /** The marks outlive a click in the transcript: a find bar holds them until it closes. */
  kept?: boolean;
}

const samePlace = (a: Range, b: Range) => a.startContainer === b.startContainer && a.startOffset === b.startOffset;
const isGone = (range: Range) => range.collapsed || !range.startContainer.isConnected;

/**
 * Marks the words of `query` in `bubbles`, and stands on one of the matches,
 * one in sight before one in a closed `<details>`; null, with nothing marked,
 * when there is none to stand on. The marks stay until the reader clicks
 * in the transcript (or for good, `kept`) or `clear` is called, and are made
 * again whenever those bubbles are drawn anew (a fold opening, code coloured
 * late).
 */
export function markWords(
  root: HTMLElement,
  bubbles: () => HTMLElement[],
  query: string,
  { lead = bubbles, end = 'first', kept = false }: MarkOptions = {},
): WordMarks | null {
  let drawn: HTMLElement[] = [];
  let ranges: Range[] = [];
  let index = -1;
  let own: Highlight[] = [];
  let frame = 0;
  let cleared = false;

  const pick = (): number => {
    const leads = lead();
    const among = ranges.flatMap((range, i) => (leads.some((el) => el.contains(range.startContainer)) ? [i] : []));
    const inSight = among.filter((i) => !shutOver(ranges[i].startContainer.parentElement));
    return (inSight.length > 0 ? inSight : among).at(end === 'first' ? 0 : -1) ?? -1;
  };
  const read = () => {
    drawn = bubbles();
    ranges = wordRanges(drawn, query, lead());
  };
  const show = () => {
    // A jump still on its way asks where the words are after a click cleared them.
    if (cleared || !canMark()) return;
    const all = new Highlight(...ranges);
    const current = new Highlight(...(kept && index >= 0 ? [ranges[index]] : []));
    current.priority = 1;
    CSS.highlights.set(NAME, all);
    CSS.highlights.set(CURRENT, current);
    own = [all, current];
  };
  const paint = () => {
    const was: Range | undefined = ranges[index];
    const stood = index;
    read();
    // The same match where its text still stands, else the one in its place.
    const same = was && !isGone(was) ? ranges.findIndex((range) => samePlace(range, was)) : -1;
    index = same >= 0 ? same : stood >= 0 && stood < ranges.length ? stood : pick();
    show();
  };
  read();
  index = pick();
  if (index < 0) return null;
  show();
  const observer = new MutationObserver((records) => {
    if (frame) return;
    // Another turn streaming is no reason to read this one again.
    if (drawn.every((el) => el.isConnected) && !records.some(({ target }) => drawn.some((el) => el.contains(target)))) return;
    frame = requestAnimationFrame(() => {
      frame = 0;
      paint();
    });
  });
  observer.observe(root, { childList: true, characterData: true, subtree: true });
  const clear = () => {
    cleared = true;
    cancelAnimationFrame(frame);
    observer.disconnect();
    root.removeEventListener('click', clear);
    // A later jump may have marked words of its own under the names.
    for (const [i, name] of [NAME, CURRENT].entries()) {
      if (own[i] && CSS.highlights.get(name) === own[i]) CSS.highlights.delete(name);
    }
    own = [];
  };
  if (!kept) root.addEventListener('click', clear);
  return {
    at: () => {
      // A range whose text is removed collapses onto what held it.
      if (index >= 0 && isGone(ranges[index])) paint();
      return ranges[index] ?? null;
    },
    step: (by) => {
      if (index < 0 || !ranges[index + by]) return false;
      index += by;
      show();
      return true;
    },
    clear,
  };
}

/** The one set of marks a view holds: taken by the next, and gone when the
 *  view is (`active`), since the highlight's name is the page's. */
export function useWordMarks(active: boolean) {
  const marksRef = useRef<WordMarks | null>(null);
  const hold = useCallback((next: WordMarks | null) => {
    marksRef.current?.clear();
    marksRef.current = next;
  }, []);
  useEffect(() => (active ? () => hold(null) : undefined), [active, hold]);
  return { marksRef, hold };
}
