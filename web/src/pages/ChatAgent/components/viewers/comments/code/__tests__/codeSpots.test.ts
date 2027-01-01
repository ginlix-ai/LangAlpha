import { describe, expect, it } from 'vitest';
import { codeSpots } from '../codeSpots';

/** Lines as the code viewer draws them: each numbered, its number never part of its words. */
function drawn(lines: string[]): HTMLElement {
  const root = document.createElement('pre');
  lines.forEach((text, i) => {
    const line = document.createElement('span');
    line.setAttribute('data-line', String(i + 1));
    const number = document.createElement('span');
    number.className = 'linenumber';
    number.textContent = String(i + 1);
    line.append(number, `${text}\n`);
    root.appendChild(line);
  });
  document.body.appendChild(root);
  return root;
}

function lineOfFound(found: ReturnType<ReturnType<typeof codeSpots>['find']>): string | null {
  return found && 'range' in found ? (found.range.startContainer.parentElement?.getAttribute('data-line') ?? null) : null;
}

describe('codeSpots finds selected words again', () => {
  const SAME = ['x = total()', 'print(x)', 'x = total()', 'print(x)', 'x = total()'];

  it('by the lines they were on, among places the words around cannot tell apart', () => {
    const spots = codeSpots(drawn(SAME));
    expect(lineOfFound(spots.find({ kind: 'text', quote: 'total', lines: '3' }))).toBe('3');
    expect(lineOfFound(spots.find({ kind: 'text', quote: 'total', lines: '5' }))).toBe('5');
  });

  it('by the words around before the lines', () => {
    const spots = codeSpots(drawn(['a = total(1)', 'b = total(2)', 'c = total(3)']));
    expect(lineOfFound(spots.find({ kind: 'text', quote: 'total', lines: '1', prefix: 'c = ' }))).toBe('3');
  });

  it('reads the file afresh for a new pass of lookups, and not before', () => {
    const root = drawn(['first line']);
    const spots = codeSpots(root);
    spots.fresh?.();
    expect(spots.find({ kind: 'text', quote: 'first', lines: '1' })).not.toBeNull();
    root.querySelector('[data-line]')!.lastChild!.textContent = 'renamed line\n';
    expect(spots.find({ kind: 'text', quote: 'renamed', lines: '1' })).toBeNull();
    spots.fresh?.();
    expect(lineOfFound(spots.find({ kind: 'text', quote: 'renamed', lines: '1' }))).toBe('1');
  });
});

describe('codeSpots across the blocks a long file is drawn in', () => {
  /** The same lines, `size` to a block. */
  function inBlocks(lines: string[], size: number): HTMLElement {
    const root = drawn(lines);
    const all = [...root.children];
    for (let at = 0; at < all.length; at += size) {
      const block = document.createElement('span');
      block.append(...all.slice(at, at + size));
      root.appendChild(block);
    }
    return root;
  }
  const CODE = ['def total():', '    a = 1', '    b = 2', '    return a + b'];

  it('names a line by a scope that opens in an earlier block', () => {
    const root = inBlocks(CODE, 1);
    expect(codeSpots(root).spots!.labelOf!(root.querySelector('[data-line="4"]')!)).toBe('def total():');
  });

  it('ends words that stop at the start of a block on the line above', () => {
    const root = inBlocks(CODE, 2);
    const range = document.createRange();
    range.setStart(root.querySelector('[data-line="2"]')!, 1);
    range.setEnd(root.querySelector('[data-line="3"]')!, 1);
    expect(codeSpots(root).words!(range)).toMatchObject({ quote: 'a = 1', lines: '2' });
  });

  it('starts words picked up at the end of a block on the line below', () => {
    const root = inBlocks(CODE, 2);
    const range = document.createRange();
    const line = root.querySelector('[data-line="2"]')!;
    range.setStart(line, line.childNodes.length);
    range.setEnd(root.querySelector('[data-line="4"]')!, 2);
    expect(codeSpots(root).words!(range)).toMatchObject({ lines: '3-4' });
    range.setEnd(root.querySelector('[data-line="3"]')!, 2);
    expect(codeSpots(root).words!(range)).toMatchObject({ lines: '3' });
  });

  it('takes an end at the edge of a block to the line on the far side of it', () => {
    const root = inBlocks(CODE, 2);
    const [first, second] = root.children;
    const range = document.createRange();
    range.setStart(root.querySelector('[data-line="1"]')!, 1);
    range.setEnd(second, 0);
    expect(codeSpots(root).words!(range)).toMatchObject({ lines: '1-2' });
    range.setEnd(root.querySelector('[data-line="4"]')!, 2);
    range.setStart(first, 2);
    expect(codeSpots(root).words!(range)).toMatchObject({ lines: '3-4' });
  });

  it('reads a selection that ends between blocks, or takes the whole file', () => {
    const root = inBlocks(CODE, 2);
    const range = document.createRange();
    range.selectNodeContents(root);
    expect(codeSpots(root).words!(range)).toMatchObject({ lines: '1-4' });
    range.setEnd(root, 1);
    expect(codeSpots(root).words!(range)).toMatchObject({ lines: '1-2' });
  });
});
