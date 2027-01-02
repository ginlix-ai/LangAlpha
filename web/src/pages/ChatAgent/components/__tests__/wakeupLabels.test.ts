import { describe, it, expect } from 'vitest';
import type { TFunction } from 'i18next';
import type { Wakeup, WakeupCheck, WakeupLook } from '@/types/wakeups';
import { checkSummary, chipLabel, glanceLabel, isPending, nextFireAt, triggerText, wakeupsAt, zoneCity } from '../wakeupLabels';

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

describe('checkSummary', () => {
  // Echoes the key's last part and what it is given.
  const t = ((key: string, o?: Record<string, string>) => [key.split('.').at(-1), ...Object.values(o ?? {})].join(' ')) as unknown as TFunction;
  const now = Date.parse('2030-03-06T12:00:00Z');
  const summary = (over: Partial<WakeupCheck>) =>
    checkSummary({ kind: 'script', target: 'watch/check.py', script: null, steps: null, data: [], model: null, looks: [], ...over }, t, 'en-US', now, 'UTC');
  const look = (over: Partial<WakeupLook>): WakeupLook => ({ at: '2030-03-06T09:15:00Z', state: 'quiet', note: '', woke: false, ...over });

  it('says what it will look at until it has looked', () => {
    expect(summary({})).toBe('checkScript check.py');
    expect(summary({ kind: 'agent', target: 'Any deal?' })).toBe('checkAgent');
  });

  it('says what the newest look came to', () => {
    expect(summary({ looks: [look({}), look({ state: 'wake', woke: true })] })).toBe('checkLast 9:15 AM quiet');
  });

  it('tells a failure that woke the agent from one only logged', () => {
    expect(summary({ looks: [look({ state: 'failed' })] })).toBe('checkLast 9:15 AM failed');
    expect(summary({ looks: [look({ state: 'failed', woke: true })] })).toBe('checkLast 9:15 AM failed_woke');
  });
});

describe('glanceLabel', () => {
  const t = ((key: string, o?: Record<string, string>) => [key.split('.').slice(-2).join('.'), ...Object.values(o ?? {})].join(' ')) as unknown as TFunction;
  const now = Date.parse('2030-03-06T12:00:00Z');
  const glance = (over: Partial<Wakeup>) =>
    glanceLabel(wakeup({ kind: 'cron', next_fire_at: '2030-03-06T15:00:00Z', fires_done: 3, fires_total: 12, ...over }), t, 'en-US', now, 'UTC');
  const check = (looks: WakeupLook[]): WakeupCheck => ({ kind: 'ask', target: 'Filed?', script: null, steps: null, data: [], model: null, looks });

  it('says when it is next due, and what its last check came to', () => {
    expect(glance({})).toBe('wakeups.stateNext 3:00 PM');
    expect(glance({ check: check([]) })).toBe('wakeups.stateNext 3:00 PM');
    expect(glance({ check: check([{ at: '2030-03-06T09:00:00Z', state: 'quiet', note: 'no', woke: false }]) }))
      .toBe('wakeups.stateNext 3:00 PM · glance.quiet');
  });

  it('says where one stands that is not waiting for its time', () => {
    expect(glance({ state: 'checking' })).toBe('wakeups.stateChecking');
    expect(glance({ state: 'held_usage' })).toBe('wakeups.stateHeldUsage');
  });

  it("leaves a pack's kind to its own lines", () => {
    expect(glance({ kind: 'price' })).toBeNull();
  });
});

describe('isPending', () => {
  it('counts a wakeup whose check is running', () => {
    expect(isPending(wakeup({ state: 'checking' }))).toBe(true);
    expect(isPending(wakeup({ state: 'fired' }))).toBe(false);
  });
});
