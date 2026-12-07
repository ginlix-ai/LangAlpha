// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { CalendarDate } from '@internationalized/date';
import { instantAt } from '@/pages/Automations/utils/moments';
import { nextMarketDayAt } from '../moments';

describe('market moments', () => {
  it('resolves New York wall time on both sides of a DST change', () => {
    expect(instantAt(new CalendarDate(2026, 10, 30), { hour: 9, minute: 0 }, 'America/New_York').toISOString()).toBe('2026-10-30T13:00:00.000Z');
    expect(instantAt(new CalendarDate(2026, 11, 2), { hour: 9, minute: 0 }, 'America/New_York').toISOString()).toBe('2026-11-02T14:00:00.000Z');
  });

  it('skips the weekend to the next weekday', () => {
    // Friday 2026-09-25, 17:00 New York: the next 9:00 there is Monday's.
    const fridayEvening = new Date('2026-09-25T21:00:00Z');
    expect(nextMarketDayAt(fridayEvening, { hour: 9, minute: 0 }).toISOString()).toBe('2026-09-28T13:00:00.000Z');
  });
});
