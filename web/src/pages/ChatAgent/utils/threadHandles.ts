/**
 * A thread's handle (`nvda-margins-4821`): one to three lowercase words and a
 * drawn number, which the server writes when it titles the thread
 * (`thread-4821` until then). Agents call threads by it, so a handle in an
 * agent's words can open its thread. Import-free of React, so the reading
 * can be asserted on its own.
 */
import type { Element, ElementContent, Root, Text } from 'hast';
import { OPAQUE, rewriteChildren } from './hast';
import { HANDLE_WORDS as WORDS, isThreadHandle } from './threadHandleShape';

/**
 * A handle in running text. Lowercase only, as the server writes them, so
 * `ISO-8859` or `RFC-2616` is never asked about. Not part of a longer word,
 * a path, an address or a file name: nothing word-like or a path's
 * punctuation before it, and nothing word-like, nor an extension, after.
 */
const IN_TEXT = new RegExp(`(?<![\\w\\-./@#\\\\])${WORDS}(?![\\w-]|[./\\\\]\\w)`, 'g');
const IN_TEXT_ONCE = new RegExp(IN_TEXT.source);

/** Whether a text holds anything shaped like a handle: the raw scan that
 *  keeps the pass below off text with none. */
export function hasThreadHandleToken(text: string): boolean {
  return IN_TEXT_ONCE.test(text);
}

/** Where a handle-shaped token wraps: `thread-handle`, which the chat variant
 *  of the Markdown renderer draws (`ThreadHandleLink`). */
export const THREAD_HANDLE_TAG = 'thread-handle';

const isText = (node: ElementContent | undefined): node is Text => node?.type === 'text';

function wrap(handle: string, children: ElementContent[], code: boolean, position?: Element['position']): Element {
  return {
    type: 'element',
    tagName: THREAD_HANDLE_TAG,
    properties: code ? { dataHandle: handle, dataCode: '' } : { dataHandle: handle },
    children,
    ...(position ? { position } : {}),
  };
}

/**
 * Splits a text node around the handles in it. Each piece keeps its place in
 * the source where the node's own is exact, so the reveal fade that runs
 * after this pass still finds it.
 */
function splitText(node: Text): ElementContent[] | null {
  const { value } = node;
  const start = node.position?.start;
  const exact = start?.offset !== undefined && node.position?.end?.offset !== undefined
    && node.position.end.offset - start.offset === value.length;
  const at = (from: number, to: number): Text['position'] => (exact && start && start.offset !== undefined
    ? {
        start: { line: start.line, column: start.column + from, offset: start.offset + from },
        end: { line: start.line, column: start.column + to, offset: start.offset + to },
      }
    : undefined);
  const piece = (from: number, to: number): Text => {
    const position = at(from, to);
    return { type: 'text', value: value.slice(from, to), ...(position ? { position } : {}) };
  };
  const pieces: ElementContent[] = [];
  let from = 0;
  for (const match of value.matchAll(IN_TEXT)) {
    const begin = match.index;
    const end = begin + match[0].length;
    if (begin > from) pieces.push(piece(from, begin));
    pieces.push(wrap(match[0], [piece(begin, end)], false, at(begin, end)));
    from = end;
  }
  if (pieces.length === 0) return null;
  if (from < value.length) pieces.push(piece(from, value.length));
  return pieces;
}

/**
 * Marks the handles in a rendered tree: each handle-shaped token in prose,
 * and inline code holding one and nothing else, is wrapped in
 * `thread-handle`, which draws it as it was until the handle is known to be
 * a thread's. Links, fences and math are left alone. Runs after the
 * sanitizer, so what it adds is not the reply's own markup, and only over
 * settled text, where a handle can no longer grow (`-482` into `-4821`).
 */
export function rehypeThreadHandles() {
  return (tree: Root) => {
    const walk = (parent: Root | Element) =>
      rewriteChildren(parent, (child) => {
        if (child.type === 'text') return splitText(child);
        if (child.type !== 'element') return null;
        if (child.tagName === 'code') {
          const only = child.children.length === 1 ? child.children[0] : undefined;
          const handle = isText(only) ? only.value.trim() : '';
          if (handle && isThreadHandle(handle) && handle === handle.toLowerCase()) {
            return [wrap(handle, [child], true, child.position)];
          }
          return null;
        }
        if (child.tagName !== 'a' && child.tagName !== THREAD_HANDLE_TAG && !OPAQUE.has(child.tagName)) walk(child);
        return null;
      });
    walk(tree);
  };
}
