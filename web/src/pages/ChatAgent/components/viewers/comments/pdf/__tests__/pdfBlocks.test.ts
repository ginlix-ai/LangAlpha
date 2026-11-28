import { afterEach, describe, expect, it } from 'vitest';
import { offsetAt } from '../pdfBlocks';

const WIDE = 10;
const had = Object.getOwnPropertyDescriptor(Range.prototype, 'getBoundingClientRect');

/** A line whose character `i` is drawn `WIDE` across from `lefts[i]`. */
function line(data: string, lefts: number[], direction: 'ltr' | 'rtl' = 'ltr'): Text {
  const span = document.createElement('span');
  span.style.direction = direction;
  span.textContent = data;
  document.body.appendChild(span);
  Range.prototype.getBoundingClientRect = function box(this: Range) {
    const left = lefts[this.startOffset]!;
    return { left, right: left + WIDE, width: WIDE, top: 0, bottom: 12, height: 12, x: left, y: 0, toJSON: () => ({}) };
  };
  return span.firstChild as Text;
}

afterEach(() => {
  document.body.innerHTML = '';
  if (had) Object.defineProperty(Range.prototype, 'getBoundingClientRect', had);
  else delete (Range.prototype as Partial<Range>).getBoundingClientRect;
});

describe('the place in a line nearest a point', () => {
  it('counts the characters left of the point in words set left to right', () => {
    const text = line('abcde', [0, 10, 20, 30, 40]);
    expect(offsetAt(text, 4)).toBe(0);
    expect(offsetAt(text, 6)).toBe(1);
    expect(offsetAt(text, 27)).toBe(3);
    expect(offsetAt(text, 400)).toBe(5);
  });

  it('counts from the right in a line set right to left', () => {
    // Five Hebrew letters: the first is drawn furthest right.
    const text = line('אבגדה', [40, 30, 20, 10, 0], 'rtl');
    expect(offsetAt(text, 48)).toBe(0);
    expect(offsetAt(text, 42)).toBe(1);
    expect(offsetAt(text, 27)).toBe(2);
    expect(offsetAt(text, 23)).toBe(3);
    expect(offsetAt(text, -50)).toBe(5);
    expect(offsetAt(text, 400)).toBe(0);
  });

  it('reads a number inside such a line the way it runs', () => {
    // "אב 12 גד": the letters run right to left around a number that runs left to right.
    const text = line('אב 12 גד', [70, 60, 50, 30, 40, 20, 10, 0], 'rtl');
    expect(offsetAt(text, 33)).toBe(3);
    expect(offsetAt(text, 37)).toBe(4);
    expect(offsetAt(text, 47)).toBe(5);
    expect(offsetAt(text, 13)).toBe(7);
  });

  it('reads Arabic-Indic digits left to right, alone or inside an Arabic line', () => {
    expect(offsetAt(line('١٢٣', [0, 10, 20]), 4)).toBe(0);
    expect(offsetAt(line('١٢٣', [0, 10, 20]), 16)).toBe(2);
    // "اب ١٢": the letters run right to left around the digits.
    const text = line('اب ١٢', [40, 30, 20, 0, 10], 'rtl');
    expect(offsetAt(text, 3)).toBe(3);
    expect(offsetAt(text, 7)).toBe(4);
    expect(offsetAt(text, 17)).toBe(5);
  });

  it('reads an accented Latin word inside a Hebrew line left to right', () => {
    const text = line('אב café', [60, 50, 40, 0, 10, 20, 30], 'rtl');
    expect(offsetAt(text, 32)).toBe(6);
    expect(offsetAt(text, 38)).toBe(7);
  });

  it('reads the point inside a number in a Hebrew line with the number', () => {
    const text = line('אב 12.5', [60, 50, 40, 0, 10, 20, 30], 'rtl');
    expect(offsetAt(text, 22)).toBe(5);
    expect(offsetAt(text, 28)).toBe(6);
  });
});
