// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { matchRank, matchSpans, matchesAllWords, queryWords, searchedTerms } from '../textMatch';

describe('textMatch', () => {
  it('splits a query into lowercased words', () => {
    expect(queryWords('  Dark   Theme ')).toEqual(['dark', 'theme']);
    expect(queryWords('   ')).toEqual([]);
  });

  it('matches when every word appears, in any order', () => {
    expect(matchesAllWords('Theme: dark', ['dark', 'theme'])).toBe(true);
    expect(matchesAllWords('Theme: dark', ['dark', 'mode'])).toBe(false);
  });

  it('ranks a leading match over a word start over a substring over the extra text', () => {
    const words = queryWords('model');
    expect(matchRank('model-update', words)).toBe(0);
    expect(matchRank('Default model', words)).toBe(1);
    expect(matchRank('dcf-model', words)).toBe(2);
    expect(matchRank('xlsx', words, 'excel models')).toBe(3);
    expect(matchRank('xlsx', words)).toBeNull();
  });

  it('finds the spans the words cover, merged', () => {
    expect(matchSpans('NVDA Q3 nvda', ['nvda'])).toEqual([[0, 4], [8, 12]]);
    expect(matchSpans('dark theme', ['dar', 'ark'])).toEqual([[0, 4]]);
  });

  it('finds a one or two letter word only where a word starts, as the server does', () => {
    expect(matchSpans('She said AI and Aiming', ['ai'])).toEqual([[9, 11], [16, 18]]);
    expect(matchSpans('贵州茅台', ['茅台'])).toEqual([[2, 4]]);
    // A phrase too, by its first word: the answer's words are the match.
    expect(matchSpans('Dubai model', ['ai model'])).toEqual([]);
    expect(searchedTerms('Dubai model\0AI tools for this model', ['ai', 'model'])).toEqual(['ai', 'model']);
  });

  it('keeps its offsets past a letter whose lower case is longer, and reads signs as typed', () => {
    expect(matchSpans('İstanbul (+2.0%)', ['+2.0%'])).toEqual([[10, 15]]);
  });
});
