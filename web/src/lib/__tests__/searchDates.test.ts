// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { inBounds, readDates } from '../searchDates';

const now = new Date(2026, 2, 31, 15, 30);
const day = (y: number, m: number, d: number) => new Date(y, m - 1, d);

describe('readDates', () => {
  it.each([
    ['after:2026-02-05 margin', { since: day(2026, 2, 5), text: 'margin' }],
    ['gross before:2026-02 margin', { until: day(2026, 2, 1), text: 'gross margin' }],
    ['margin after:2025 before:today', { since: day(2025, 1, 1), until: day(2026, 3, 31), text: 'margin' }],
    ['After:7d margin', { since: day(2026, 3, 24), text: 'margin' }],
    ['after:yesterday', { since: day(2026, 3, 30), text: '' }],
    // February has no 31st.
    ['after:1m margin', { since: day(2026, 2, 28), text: 'margin' }],
  ])('reads %s', (typed, read) => expect(readDates(typed, now)).toEqual(read));

  it.each(['after:20 margin', 'after:2026-02-30', 'after: 7d', 'hereafter:7d', 'margin'])('leaves %s as words', (typed) =>
    expect(readDates(typed, now)).toEqual({ text: typed }));
});

describe('inBounds', () => {
  it('counts the first day in and the last one out, and nothing without a time', () => {
    const bounds = { since: day(2026, 2, 1), until: day(2026, 3, 1) };
    expect(inBounds(day(2026, 2, 1).toISOString(), bounds)).toBe(true);
    expect(inBounds(day(2026, 3, 1).toISOString(), bounds)).toBe(false);
    expect(inBounds(null, bounds)).toBe(false);
    expect(inBounds(null, {})).toBe(true);
  });
});
