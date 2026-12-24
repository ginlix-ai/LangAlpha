/**
 * A bot's message holding a table fades in whole rather than word by word,
 * so the delimiter row has to be recognised for every table GFM renders.
 */
import { describe, expect, it } from 'vitest';
import { TABLE_RULE } from '../MessageContentSegments';

describe('TABLE_RULE', () => {
  it('recognises a single-column table', () => {
    expect(TABLE_RULE.test('| Name |\n| --- |\n| Alice |')).toBe(true);
  });

  it('recognises a two-column table, with aligned and one-dash cells', () => {
    expect(TABLE_RULE.test('| Name | Score |\n| --- | ---: |\n| Alice | 9 |')).toBe(true);
    expect(TABLE_RULE.test('a | b\n:-: | -\n1 | 2')).toBe(true);
  });

  it('recognises a table inside a quote', () => {
    expect(TABLE_RULE.test('> | Name |\n> | --- |\n> | Alice |')).toBe(true);
    expect(TABLE_RULE.test('> quoted\n>\n> ---')).toBe(false);
  });

  it('takes a thematic break or a list for no table', () => {
    expect(TABLE_RULE.test('First part\n\n---\n\nSecond part')).toBe(false);
    expect(TABLE_RULE.test('- one\n- --- two')).toBe(false);
  });
});
