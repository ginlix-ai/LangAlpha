// @vitest-environment node
/**
 * A progress record as the page keeps it: cleaned of what the job's code
 * should not have sent, placed in time when it comes from a read, and read
 * as how far along it is, in words, and whether it went quiet.
 */
import { describe, expect, it } from 'vitest';
import { cleanRecord, cleanSnapshotRecord, fractionOf, isStale, progressParts, slotEnded, STALE_AFTER_MS, wholePercent } from '../records';

const T0 = 1_900_000_000_000;

describe('records', () => {
  it('are cleaned: unknown fields dropped, text stripped and clamped, numbers finite, data a small object', () => {
    expect(cleanRecord({
      id: 'dl', label: `a‮b\u0007c\td`, message: 'x'.repeat(300), done: Number.NaN, total: 4, state: 'weird', extra: 1, data: [1],
    })).toEqual({ kind: 'progress', id: 'dl', label: 'abc d', message: 'x'.repeat(200), total: 4 });
    expect(cleanRecord({ kind: 'p.x', data: { big: 'y'.repeat(17_000) } })).toEqual({ kind: 'p.x', id: '' });
    expect(cleanRecord('nope')).toBeNull();
  });

  it('are refused as the server refuses them: an array, a kind or a slot id it would have dropped', () => {
    expect(cleanRecord([{ id: 'dl' }])).toBeNull();
    expect(cleanSnapshotRecord([1, 2])).toBeNull();
    for (const kind of ['example.fetchPages', 'Progress', 'p.x.y', '1p', 'p.', `p.${'x'.repeat(80)}-`]) {
      expect(cleanRecord({ kind, id: '' })).toBeNull();
    }
    expect(cleanRecord({ kind: `p.${'x'.repeat(80)}` })).toEqual({ kind: `p.${'x'.repeat(80)}`, id: '' });
    expect(cleanRecord({ id: 'x'.repeat(65) })).toBeNull();
    expect(cleanRecord({ id: 'a b' })).toBeNull();
    expect(cleanRecord({ id: 7 })).toBeNull();
    expect(cleanRecord({ kind: null, id: null })).toEqual({ kind: 'progress', id: '' });
  });

  it('keep text to as many characters as the server does, never cutting one in half', () => {
    const emoji = '\u{1F600}';
    expect(cleanRecord({ message: `a${emoji.repeat(100)}` })?.message).toBe(`a${emoji.repeat(100)}`);
    expect(cleanRecord({ label: `a${emoji.repeat(250)}` })?.label).toBe(`a${emoji.repeat(199)}`);
  });

  it("keep the data the server kept, and bound the rest by four times the server's measure", () => {
    // 455 numbers the server measured at 2,737 bytes (Python writes `1e-06`)
    // stringify past 4 KB here (`0.000001`): the server's call stands.
    const tiny = { v: Array.from({ length: 455 }, () => 1e-6) };
    expect(JSON.stringify(tiny).length).toBeGreaterThan(4096);
    expect(cleanRecord({ kind: 'p.x', data: tiny })?.data).toEqual(tiny);
    // Measured as the server measures: six bytes a character past ASCII (`界`), twelve an astral one.
    expect(cleanRecord({ kind: 'p.x', data: { x: '界'.repeat(2729) } })?.data).toEqual({ x: '界'.repeat(2729) });
    expect(cleanRecord({ kind: 'p.x', data: { x: '界'.repeat(2730) } })?.data).toBeUndefined();
    expect(cleanRecord({ kind: 'p.x', data: { x: '\u{1F600}'.repeat(1365) } })?.data).toBeUndefined();
    expect(cleanRecord({ kind: 'p.x', data: { x: 'y'.repeat(16_376) } })?.data).toEqual({ x: 'y'.repeat(16_376) });
    expect(cleanRecord({ kind: 'p.x', data: { x: 'y'.repeat(16_377) } })?.data).toBeUndefined();
  });

  it("lose the invisible characters the server strips", () => {
    expect(cleanRecord({ message: 'a\u061cb\u200bc\u200dd\u2028e\u2029f\u2060g\u2064h\ufeffi' })?.message).toBe('abcdefghi');
  });

  it("from a read keep the server's time of each and their age, and are dropped when they have no time", () => {
    expect(cleanSnapshotRecord({ id: 'dl', done: 2, at: 1_900_000_000.5, age_s: 1.5 }))
      .toEqual({ record: { kind: 'progress', id: 'dl', done: 2 }, at: 1_900_000_000.5, ageMs: 1500 });
    expect(cleanSnapshotRecord({ id: 'dl', at: 5, age_s: null })).toMatchObject({ ageMs: 0 });
    expect(cleanSnapshotRecord({ id: 'dl', age_s: 1 })).toBeNull();
  });

  it('say how far along, floored, and in words', () => {
    expect(fractionOf({ kind: 'progress', id: '', done: 3, total: 20 })).toBe(0.15);
    expect(fractionOf({ kind: 'progress', id: '', percent: 140 })).toBe(1);
    expect(fractionOf({ kind: 'progress', id: '', message: 'x' })).toBeNull();
    expect(progressParts({ kind: 'progress', id: '', label: 'Download', done: 1999, total: 2000, message: 'AAPL' }, 'en-US'))
      .toEqual({ label: 'Download', amount: '1,999/2,000 · 99%', message: 'AAPL' });
    expect(progressParts({ kind: 'progress', id: '', done: 12 }, 'en-US')).toEqual({ amount: '12' });
    expect(progressParts({ kind: 'progress', id: '', label: 'Wait' }, 'en-US')).toEqual({ label: 'Wait' });
  });

  it('read as a whole percent never one short of what they say', () => {
    expect(wholePercent({ kind: 'progress', id: '', done: 29, total: 100 })).toBe(29);
    expect(wholePercent({ kind: 'progress', id: '', done: 0.29, total: 1 })).toBe(29);
    expect(wholePercent({ kind: 'progress', id: '', percent: 57 })).toBe(57);
    expect(wholePercent({ kind: 'progress', id: '', percent: 99.99 })).toBe(99);
    expect(wholePercent({ kind: 'progress', id: '', done: 7, total: 0, percent: 140 })).toBe(100);
    expect(wholePercent({ kind: 'progress', id: '', message: 'x' })).toBeNull();
    expect(progressParts({ kind: 'progress', id: '', done: 29, total: 100 }, 'en-US')).toEqual({ amount: '29/100 · 29%' });
  });

  it('read as 100% only once complete, however large the counts', () => {
    expect(wholePercent({ kind: 'progress', id: '', done: 1e307, total: 1.5e307 })).toBe(66);
    expect(wholePercent({ kind: 'progress', id: '', done: 999_999_999_999, total: 1_000_000_000_000 })).toBe(99);
    expect(wholePercent({ kind: 'progress', id: '', percent: 99.9999999999 })).toBe(99);
    expect(wholePercent({ kind: 'progress', id: '', done: 1e307, total: 1e307 })).toBe(100);
    expect(wholePercent({ kind: 'progress', id: '', done: 5, total: 4 })).toBe(100);
    expect(wholePercent({ kind: 'progress', id: '', percent: 100 })).toBe(100);
    expect(wholePercent({ kind: 'progress', id: '', done: -1, total: 4 })).toBe(0);
  });

  it('go stale after a minute without a line, unless they ended', () => {
    const running = { kind: 'progress', id: '' };
    expect(isStale(T0, running, T0 + STALE_AFTER_MS)).toBe(false);
    expect(isStale(T0, running, T0 + STALE_AFTER_MS + 1)).toBe(true);
    expect(slotEnded({ ...running, state: 'error' })).toBe(true);
    expect(isStale(T0, { ...running, state: 'done' }, T0 + 10 * STALE_AFTER_MS)).toBe(false);
  });
});
