// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { Element, Root } from 'hast';
import { hasThreadHandleToken, rehypeThreadHandles, THREAD_HANDLE_TAG } from '../threadHandles';
import { isThreadHandle } from '../threadHandleShape';

const text = (value: string) => ({ type: 'text' as const, value });
const el = (tagName: string, children: Root['children']): Element => ({ type: 'element', tagName, properties: {}, children: children as Element['children'] });
const run = (children: Root['children']): Root => {
  const tree: Root = { type: 'root', children };
  rehypeThreadHandles()(tree);
  return tree;
};
const handles = (node: Root | Element): string[] => node.children.flatMap((child) => {
  if (child.type !== 'element') return [];
  if (child.tagName === THREAD_HANDLE_TAG) return [String(child.properties.dataHandle)];
  return handles(child);
});

describe('isThreadHandle', () => {
  it('takes one to three words with a letter each and a four to six digit number', () => {
    for (const handle of ['nvda-margins-4821', 'thread-4821', 'q3-rates-cut-10234', 'hbm-482113', 'NVDA-Margins-4821']) {
      expect(isThreadHandle(handle)).toBe(true);
    }
    for (const handle of ['4821', '2024-2025', 'nvda-482', 'a-b-c-d-4821', 'nvda margins 4821', 'nvda-margins-4821.csv']) {
      expect(isThreadHandle(handle)).toBe(false);
    }
  });
});

describe('hasThreadHandleToken', () => {
  it('finds a lowercase handle in prose, and nothing in paths, files, addresses or capitals', () => {
    expect(hasThreadHandleToken('I gave it to nvda-margins-4821.')).toBe(true);
    expect(hasThreadHandleToken('(see `thread-4821`)')).toBe(true);
    expect(hasThreadHandleToken('saved results/nvda-margins-4821.csv')).toBe(false);
    expect(hasThreadHandleToken('https://example.com/nvda-margins-4821')).toBe(false);
    expect(hasThreadHandleToken('ISO-8859 and RFC-2616')).toBe(false);
    expect(hasThreadHandleToken('pre-nvda-margins-4821x')).toBe(false);
    expect(hasThreadHandleToken('the 2024-2025 range')).toBe(false);
  });
});

describe('rehypeThreadHandles', () => {
  it('wraps each handle in prose and keeps the words around it', () => {
    const p = el('p', [text('Gave nvda-margins-4821 and rates-1033 the work.')]);
    run([p]);
    expect(handles(p)).toEqual(['nvda-margins-4821', 'rates-1033']);
    const flat = (node: Element): string => node.children.map((c) => (c.type === 'text' ? c.value : c.type === 'element' ? flat(c) : '')).join('');
    expect(flat(p)).toBe('Gave nvda-margins-4821 and rates-1033 the work.');
  });

  it('wraps inline code holding a handle alone, and leaves links, fences and other code', () => {
    const code = el('code', [text('nvda-margins-4821')]);
    const tree = run([
      el('p', [code, text(' '), el('code', [text('run nvda-margins-4821 now')])]),
      el('p', [el('a', [text('nvda-margins-4821')])]),
      el('pre', [el('code', [text('nvda-margins-4821')])]),
    ]);
    expect(handles(tree)).toEqual(['nvda-margins-4821']);
    const wrapped = (tree.children[0] as Element).children[0] as Element;
    expect(wrapped.tagName).toBe(THREAD_HANDLE_TAG);
    expect(wrapped.properties.dataCode).toBe('');
    expect(wrapped.children[0]).toBe(code);
  });

  it('keeps each piece at its place in the source, for the reveal fade after it', () => {
    const node = { ...text('to nvda-margins-4821.'), position: { start: { line: 1, column: 1, offset: 10 }, end: { line: 1, column: 22, offset: 31 } } };
    const p = el('p', [node]);
    run([p]);
    const [before, handle, after] = p.children as Element['children'];
    expect(before.position?.start.offset).toBe(10);
    expect((handle as Element).position?.start.offset).toBe(13);
    expect(after.position?.start.offset).toBe(30);
  });
});
