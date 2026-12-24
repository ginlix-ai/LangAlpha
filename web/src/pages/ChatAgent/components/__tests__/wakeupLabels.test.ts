import { describe, it, expect } from 'vitest';
import type { TFunction } from 'i18next';
import type { Wakeup } from '@/types/wakeups';
import { chipLabel, nextFireAt, triggerText, wakeupsAt, zoneCity } from '../wakeupLabels';

function wakeup(over: Partial<Wakeup>): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'at', state: 'armed',
    timezone: null, cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: null, fired_at: null,
    cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
    ...over,
  };
}

describe('zoneCity', () => {
  it('reads the IANA city, and names the exchange cities in Chinese', () => {
    expect(zoneCity('America/New_York', 'en-US')).toBe('New York');
    expect(zoneCity('America/New_York', 'zh-CN')).toBe('纽约');
    expect(zoneCity('Asia/Hong_Kong', 'zh-CN')).toBe('香港');
  });

  it('falls back to the English city for any other zone', () => {
    expect(zoneCity('America/Sao_Paulo', 'zh-CN')).toBe('Sao Paulo');
  });
});

describe('nextFireAt', () => {
  it('is the soonest timed fire, or null when none is timed', () => {
    const a = wakeup({ next_fire_at: '2030-01-03T00:00:00Z' });
    const b = wakeup({ next_fire_at: '2030-01-02T00:00:00Z' });
    expect(nextFireAt([a, b, wakeup({})])).toBe('2030-01-02T00:00:00Z');
    expect(nextFireAt([wakeup({})])).toBeNull();
  });
});

describe('wakeupsAt', () => {
  it('returns the same list when no kind there has a window', () => {
    const list = [wakeup({ expires_at: '2020-01-01T00:00:00Z' }), wakeup({ kind: 'cron', expires_at: '2020-01-01T00:00:00Z' })];
    expect(wakeupsAt(list, Date.parse('2030-01-02T00:00:00Z'))).toBe(list);
  });
});

describe('chipLabel time', () => {
  // Echoes the time argument so the test reads what the chip would show.
  const t = ((_key: string, o?: { time?: string }) => o?.time ?? '') as unknown as TFunction;
  const now = Date.parse('2030-03-06T12:00:00Z');

  it('shows the clock alone for a time today, in the zone it is read in', () => {
    const w = wakeup({ state: 'armed', kind: 'at', next_fire_at: '2030-03-06T18:15:00Z' });
    expect(chipLabel([w], t, 'en-US', now, 'UTC')).toBe('6:15 PM');
  });

  it('adds the weekday for another day', () => {
    const w = wakeup({ state: 'armed', kind: 'at', next_fire_at: '2030-03-07T18:15:00Z' });
    expect(chipLabel([w], t, 'en-US', now, 'UTC')).toBe('Thu 6:15 PM');
  });

  it('judges today in the reader zone, not the machine zone', () => {
    const w = wakeup({ state: 'armed', kind: 'at', next_fire_at: '2030-03-07T01:15:00Z' });
    expect(chipLabel([w], t, 'en-US', now, 'America/New_York')).toBe('8:15 PM');
  });
});

describe('triggerText zone', () => {
  // Echoes the arguments so the test reads which zone the line names.
  const t = ((key: string, o?: { time?: string; schedule?: string; zone?: string }) =>
    [key.split('.').pop(), o?.time, o?.zone].filter(Boolean).join(' ')) as unknown as TFunction;
  const now = Date.parse('2030-03-06T12:00:00Z');
  const fields = { kind: 'cron' as const, cron: '0 9 * * 1-5', at: null };

  it('reads an at time in the user zone, not the zone it was set in', () => {
    const at = { ...fields, kind: 'at' as const, cron: null, at: '2030-03-06T18:15:00Z', timezone: 'Asia/Tokyo' };
    expect(triggerText(at, t, 'en-US', now, 'America/New_York')).toBe('labelAt 1:15 PM');
  });

  it('names a repeat zone only when it is not the user zone, a retired name matching the current one', () => {
    expect(triggerText({ ...fields, timezone: 'Asia/Tokyo' }, t, 'en-US', now, 'America/New_York'))
      .toBe('labelRepeatZone Tokyo');
    expect(triggerText({ ...fields, timezone: 'America/Indianapolis' }, t, 'en-US', now, 'America/Indiana/Indianapolis'))
      .toBe('labelRepeat');
  });
});
