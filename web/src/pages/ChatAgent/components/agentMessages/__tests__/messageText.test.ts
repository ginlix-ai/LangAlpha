// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { plainPreview } from '../messageText';

describe('plainPreview', () => {
  it('reads a message with a table as its words alone', () => {
    const md = '## Result\n\n| Ticker | Move |\n|---|:--:|\n| NVDA | +3% |\n\n- **done**';
    expect(plainPreview(md)).toBe('Result Ticker Move NVDA +3% done');
  });

  it('keeps a dash between words', () => {
    expect(plainPreview('rates - flat')).toBe('rates - flat');
  });

  it('keeps the marks inside a word and drops them at its edges', () => {
    expect(plainPreview('`snake_case_name` and **x*y** or _a_b_')).toBe('snake_case_name and x*y or a_b');
    expect(plainPreview('~~old~~ new')).toBe('old new');
  });

  it('keeps a mark that stands alone between spaces, and a lone tilde', () => {
    expect(plainPreview('2 * 3 is ~5% of _six_')).toBe('2 * 3 is ~5% of six');
  });

  it('keeps a pipe between words outside a table', () => {
    expect(plainPreview('read a|b, then x | y')).toBe('read a|b, then x | y');
  });

  it('stays fast on long runs of marks and pipes', () => {
    for (const md of [`a${'*'.repeat(1998)}b`, `a${'_ '.repeat(999)}b`, `x ${'|'.repeat(1990)} y`, `|${' '.repeat(1998)}`]) {
      const start = performance.now();
      plainPreview(md);
      expect(performance.now() - start).toBeLessThan(50);
    }
  });

  it('stays fast on a long line of spaces that is no table', () => {
    const md = `A\n${' '.repeat(20_000)}X`;
    const start = performance.now();
    expect(plainPreview(md)).toBe('A');
    expect(performance.now() - start).toBeLessThan(50);
  });
});
