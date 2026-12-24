// @vitest-environment node
import { describe, expect, it } from 'vitest';

import { chartFreshnessParts, lastBarLabel, venueTime } from '../venueTime';
import type { Freshness } from '@/types/market';

const f = (partial: Partial<Freshness>): Freshness =>
  ({ label: 'unknown', measured: false, ...partial }) as Freshness;

describe('lastBarLabel', () => {
  const ms = Date.UTC(2026, 8, 9, 6, 56);

  it('prints a clock time in venue time for intraday bars', () => {
    expect(lastBarLabel(f({ interval: '1min', actual_latest: ms }), '600519.SS', 'en-US', ms)).toBe('14:56');
  });

  it('dates an intraday bar from an earlier venue day', () => {
    const sunday = Date.UTC(2026, 8, 13, 2, 0);
    const label = lastBarLabel(f({ interval: '1min', actual_latest: ms }), '600519.SS', 'en-US', sunday);
    expect(label).toMatch(/14:56/);
    expect(label).not.toBe('14:56');
  });

  it('prints in the locale it is given, not the browser\'s', () => {
    // Both sides, so a host whose own locale is zh cannot pass it by default.
    expect(lastBarLabel(f({ interval: '1day', actual_latest: ms }), '600519.SS', 'zh-CN', ms)).toMatch(/9月/);
    expect(lastBarLabel(f({ interval: '1day', actual_latest: ms }), '600519.SS', 'en-US', ms)).toBe('Sep 9');
  });

  it('prints a date for every spelling of a daily interval', () => {
    for (const interval of ['1day', 'daily', '1d']) {
      expect(lastBarLabel(f({ interval, actual_latest: ms }), '600519.SS', 'en-US', ms)).not.toMatch(/\d{2}:\d{2}/);
    }
  });

  it('is null without a stamp', () => {
    expect(lastBarLabel(f({ interval: '1min' }), 'AMD', 'en-US', ms)).toBeNull();
  });
});

describe('chartFreshnessParts', () => {
  // Echo the key and its interpolation so the test pins composition, not copy.
  const t = ((k: string, o?: Record<string, unknown>) => (o ? `${k}:${JSON.stringify(o)}` : k)) as never;
  const NOW = Date.UTC(2026, 6, 14, 20, 0);

  it('returns source, state and last bar separately, null where absent', () => {
    const parts = chartFreshnessParts(
      t,
      f({ label: 'live', measured: true, source: 'tushare', interval: '1min', actual_latest: Date.UTC(2026, 6, 14, 19, 45) }),
      'ACME', 'en-US', NOW,
    );
    expect(parts.source).toBe('Tushare');
    expect(parts.state).toBe('marketView:header.chartLive');
    expect(parts.lastBar).toBe('marketView:header.chartLastBar:{"time":"15:45"}');
    expect(chartFreshnessParts(t, null, 'ACME', 'en-US', NOW)).toEqual({ source: null, state: null, lastBar: null });
  });

  it('names a daily series by key, not a provider', () => {
    expect(chartFreshnessParts(t, f({ source: 'daily' }), 'ACME', 'en-US', NOW).source).toBe('marketView:header.sourceDaily');
  });
});

describe('venueTime same-day', () => {
  it('compares calendar days on the venue clock, not the reader\'s', () => {
    // 03:00 UTC Jul 14 is still Jul 13 in New York; 05:00 UTC is 01:00 on the 14th.
    const before = Date.UTC(2026, 6, 14, 3, 0);
    const now = Date.UTC(2026, 6, 14, 5, 0);
    expect(venueTime(now, 'ACME', 'en-US', now)).toBe('01:00');
    expect(venueTime(before, 'ACME', 'en-US', now)).toMatch(/Jul 13/);
  });
});
