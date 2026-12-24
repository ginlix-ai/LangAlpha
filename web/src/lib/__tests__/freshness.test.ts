// @vitest-environment node
import { describe, expect, it } from 'vitest';

import {
  asQuoteTier,
  isLiveRow,
  lagMinutes,
  resolveChartFreshness,
  resolveFreshnessBadge,
  type FreshnessFields,
} from '../freshness';
import type { Freshness } from '@/types/market';

const f = (partial: Partial<Freshness>): Freshness =>
  ({ label: 'unknown', measured: false, ...partial }) as Freshness;

describe('resolveFreshnessBadge', () => {
  const cases: Array<[string, FreshnessFields, string | null, number | undefined]> = [
    ['no fields at all', {}, null, undefined],
    ['measured live reads realtime', { freshness: f({ label: 'live', measured: true }) }, 'marketView:header.statusRealtime', undefined],
    [
      'measured live wins over a delayed declaration',
      { tier: 'delayed_15m', freshness: f({ label: 'live', measured: true }) },
      'marketView:header.statusRealtime',
      undefined,
    ],
    ['declared realtime, nothing measured', { tier: 'realtime' }, 'marketView:header.statusRealtime', undefined],
    [
      'a daily series one session behind reads last close, not 1440 minutes',
      { freshness: f({ label: 'delayed', measured: true, lag_s: 86400, interval: '1day' }) },
      'marketView:header.statusLastClose',
      undefined,
    ],
    [
      'a declared delay the bars were too wide to measure, no tier on the row',
      { freshness: f({ label: 'delayed', measured: false, interval: '4hour' }) },
      'marketView:header.statusDelayed15m',
      undefined,
    ],
    ['declared 15-min delay, nothing measured', { tier: 'delayed_15m' }, 'marketView:header.statusDelayed15m', undefined],
    [
      'declared 15-min delay with an unmeasured freshness block',
      { tier: 'delayed_15m', freshness: f({ label: 'unknown', measured: false }) },
      'marketView:header.statusDelayed15m',
      undefined,
    ],
    [
      'measured delay rounds to whole minutes',
      { tier: 'delayed_15m', freshness: f({ label: 'delayed', measured: true, lag_s: 754 }) },
      'marketView:header.statusDelayedMin',
      13,
    ],
    [
      'a sub-minute measured delay floors at one minute',
      { freshness: f({ label: 'delayed', measured: true, lag_s: 12 }) },
      'marketView:header.statusDelayedMin',
      1,
    ],
    ['stale', { freshness: f({ label: 'stale', measured: true, lag_s: 90_000 }) }, 'marketView:header.statusStale', undefined],
    ['end-of-day tier', { tier: 'eod' }, 'marketView:header.statusLastClose', undefined],
    [
      'end-of-day reads "last close", never "stale"',
      { tier: 'eod', freshness: f({ label: 'stale', measured: true, lag_s: 90_000 }) },
      'marketView:header.statusLastClose',
      undefined,
    ],
    ['an unknown measurement with no tier says nothing', { freshness: f({ label: 'unknown', measured: true }) }, null, undefined],
    [
      'a current quote on a closed venue is the last close, not realtime',
      { tier: 'realtime', freshness: f({ label: 'live', measured: true, closed: true }) },
      'marketView:header.statusLastClose',
      undefined,
    ],
    [
      'a realtime declaration on a closed venue is the last close too',
      { tier: 'realtime', freshness: f({ label: 'live', measured: false, closed: true }) },
      'marketView:header.statusLastClose',
      undefined,
    ],
    [
      'a declared delay on a closed venue is the last close, not "delayed 15 min"',
      { tier: 'delayed_15m', freshness: f({ label: 'delayed', measured: false, closed: true }) },
      'marketView:header.statusLastClose',
      undefined,
    ],
    [
      'a stale print on a closed venue still reads stale',
      { tier: 'realtime', freshness: f({ label: 'stale', measured: true, closed: true }) },
      'marketView:header.statusStale',
      undefined,
    ],
  ];

  it.each(cases)('%s', (_name, fields, key, minutes) => {
    const spec = resolveFreshnessBadge(fields);
    expect(spec?.key ?? null).toBe(key);
    expect(spec?.minutes).toBe(minutes);
  });
});

describe('lagMinutes', () => {
  it('floors at one minute and rounds to nearest otherwise', () => {
    expect(lagMinutes(null)).toBe(1);
    expect(lagMinutes(0)).toBe(1);
    expect(lagMinutes(29)).toBe(1);
    expect(lagMinutes(90)).toBe(2);
    expect(lagMinutes(900)).toBe(15);
  });
});

describe('isLiveRow', () => {
  it('is true for measured live and for an unmeasured realtime declaration only', () => {
    expect(isLiveRow({ freshness: f({ label: 'live', measured: true }) })).toBe(true);
    expect(isLiveRow({ tier: 'realtime' })).toBe(true);
    expect(isLiveRow({ tier: 'delayed_15m' })).toBe(false);
    expect(isLiveRow({})).toBe(false);
  });

  it('is false on a closed venue, however current the row is', () => {
    expect(isLiveRow({ freshness: f({ label: 'live', measured: true, closed: true }) })).toBe(false);
    expect(isLiveRow({ tier: 'realtime', freshness: f({ label: 'live', closed: true }) })).toBe(false);
  });
});

describe('cases the header and the badge used to disagree on', () => {
  it('an eod row measured a session behind on daily bars reads last close', () => {
    const spec = resolveFreshnessBadge({
      tier: 'eod',
      freshness: f({ label: 'delayed', measured: true, lag_s: 86_400, interval: '1day' }),
    });
    expect(spec?.key).toBe('marketView:header.statusLastClose');
  });

  it.each(['1day', 'daily', '1d'])('treats %s as a daily interval', (interval) => {
    const spec = resolveFreshnessBadge({ freshness: f({ label: 'delayed', measured: true, lag_s: 86_400, interval }) });
    expect(spec?.key).toBe('marketView:header.statusLastClose');
  });

  it('an unmeasured delay reads the declared 15-minute delay', () => {
    expect(resolveFreshnessBadge({ freshness: f({ label: 'delayed', measured: false }) })?.key)
      .toBe('marketView:header.statusDelayed15m');
  });
});

describe('resolveChartFreshness', () => {
  it('phrases each state for the chart line', () => {
    expect(resolveChartFreshness(f({ label: 'live', measured: true }))?.key).toBe('marketView:header.chartLive');
    expect(resolveChartFreshness(f({ label: 'delayed', measured: true, lag_s: 600, interval: '1min' })))
      .toEqual({ key: 'marketView:header.chartDelayedMin', minutes: 10, state: 'delayed' });
    expect(resolveChartFreshness(f({ label: 'incomplete', measured: true, lag_s: 180 })))
      .toEqual({ key: 'marketView:header.chartShortOfClose', minutes: 3, state: 'incomplete' });
    expect(resolveChartFreshness(f({ label: 'stale', measured: true }))?.key).toBe('marketView:header.statusStale');
  });

  it('a complete series on a closed venue reads last close, never live', () => {
    for (const interval of ['5min', '1day']) {
      const spec = resolveChartFreshness(f({ label: 'live', measured: true, closed: true, interval }));
      expect(spec).toEqual({ key: 'marketView:header.statusLastClose', state: 'eod' });
    }
  });

  it('a daily chart a session behind reads last close, as the badge does', () => {
    expect(resolveChartFreshness(f({ label: 'delayed', measured: true, lag_s: 86_400, interval: 'daily' }))?.key)
      .toBe('marketView:header.statusLastClose');
  });

  it('says nothing when nothing was measured or declared', () => {
    expect(resolveChartFreshness(null)).toBeNull();
    expect(resolveChartFreshness(f({ label: 'unknown', measured: true }))).toBeNull();
  });
});

describe('asQuoteTier', () => {
  it('keeps the declared tiers and drops anything else', () => {
    expect(asQuoteTier('eod')).toBe('eod');
    expect(asQuoteTier('delayed_15m')).toBe('delayed_15m');
    expect(asQuoteTier('bogus')).toBeNull();
    expect(asQuoteTier(undefined)).toBeNull();
  });
});
