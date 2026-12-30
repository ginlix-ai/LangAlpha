// @vitest-environment node
import { describe, it, expect } from 'vitest';
import {
  onUSTradeCalendar,
  onUTCTradeCalendar,
  deriveMarketSession,
  effectivePhase,
  getExtendedHoursType,
  isOvernightPrint,
  isSettledDailyHead,
  isSettledDailyHeadTime,
  symbolTradeDate,
  symbolTradeDateOfChartSec,
  tradeDayChartSec,
  usTradeDateOfChartSec,
  US_SESSION_BOUNDS,
} from '../marketSession';
import type { MarketSession, MarketSessionInputs } from '../marketSession';

/** Venue wall-clock encoded as fake-UTC chart seconds (the chart's encoding). */
const chartSec = (iso: string) => Date.parse(`${iso}Z`) / 1000;

// One reference instant per venue evening/morning, expressed as REAL instants
// (with offset) so the daily settled-head date comparison exercises real tz math.
const US_MORNING = new Date('2026-07-06T08:00:00-04:00'); // pre-market ET
const US_MIDDAY = new Date('2026-07-06T12:00:00-04:00');
const US_EVENING = new Date('2026-07-06T18:55:00-04:00'); // after-hours ET
const US_NIGHT = new Date('2026-07-06T22:00:00-04:00'); // past 20:00 ET
const HK_EVENING = new Date('2026-07-06T22:00:00+08:00'); // past HK close
// The overnight session (from 2026-12-07): Monday night, and Tuesday small hours.
const ON_EVENING = new Date('2026-12-07T22:30:00-05:00');
const ON_SMALL_HOURS = new Date('2026-12-08T02:00:00-05:00');
const SATURDAY = new Date('2026-12-12T12:00:00-05:00');

const LIVE = {
  pre: { session: 'pre', settled: false },
  post: { session: 'post', settled: false },
  overnight: { session: 'overnight', settled: false },
} as const;
const SETTLED = {
  pre: { session: 'pre', settled: true },
  post: { session: 'post', settled: true },
  overnight: { session: 'overnight', settled: true },
} as const;
const SETTLED_CLOSE = { session: null, settled: true } as const;

type Row = {
  name: string;
  in: MarketSessionInputs;
  out: Partial<MarketSession>;
};

const TABLE: Row[] = [
  // --- US equity, extended-hours intervals: label follows the HEAD BAR's window ---
  {
    name: 'US 1min regular hours → default styling',
    in: { symbol: 'AMD', interval: '1min', phase: 'open', headBarTime: chartSec('2026-07-06T11:59:00'), now: US_MIDDAY },
    out: { priceMark: null, showRegularCloseLine: false },
  },
  {
    name: 'US 1min after-hours → ext-post + official-close reference line',
    in: { symbol: 'AMD', interval: '1min', phase: 'post', headBarTime: chartSec('2026-07-06T18:54:00'), now: US_EVENING },
    out: { priceMark: LIVE.post, showRegularCloseLine: true },
  },
  {
    name: 'US 1min pre-market → ext-pre, no close line',
    in: { symbol: 'AMD', interval: '1min', phase: 'pre', headBarTime: chartSec('2026-07-06T08:00:00'), now: US_MORNING },
    out: { priceMark: LIVE.pre, showRegularCloseLine: false },
  },
  {
    name: 'US 1min at 16:01 with a lagging open phase → bar time wins (ext-post now)',
    in: { symbol: 'AMD', interval: '1min', phase: 'open', headBarTime: chartSec('2026-07-06T16:01:00'), now: US_EVENING },
    out: { priceMark: LIVE.post },
  },
  {
    // The head bar is the last AH print, not the official close — the settled
    // label must say so, and the official close keeps its reference line.
    name: 'US 1min venue closed (20:00-21:00), AH head bar → settled AH close + official-close line',
    in: { symbol: 'AMD', interval: '1min', phase: 'closed', headBarTime: chartSec('2026-07-06T19:59:00'), now: US_NIGHT },
    out: { priceMark: SETTLED.post, showRegularCloseLine: true },
  },
  {
    name: 'US 1min Saturday with a 19:59 head bar → settled AH close + official-close line',
    in: { symbol: 'AMD', interval: '1min', phase: 'closed', headBarTime: chartSec('2026-12-11T19:59:00'), now: SATURDAY },
    out: { priceMark: SETTLED.post, showRegularCloseLine: true },
  },

  // --- US overnight (21:00-04:00): only an overnight head bar is live tape ---
  {
    name: 'US 1min overnight, evening head bar → ext-overnight + official-close line',
    in: { symbol: 'AMD', interval: '1min', phase: 'overnight', headBarTime: chartSec('2026-12-07T22:29:00'), now: ON_EVENING },
    out: { priceMark: LIVE.overnight, showRegularCloseLine: true, badge: 'delayed' },
  },
  {
    name: 'US 1min overnight past midnight → still ext-overnight',
    in: { symbol: 'AMD', interval: '1min', phase: 'overnight', headBarTime: chartSec('2026-12-08T01:59:00'), now: ON_SMALL_HOURS },
    out: { priceMark: LIVE.overnight, showRegularCloseLine: true },
  },
  {
    name: 'US 1min overnight, no print since the evening (AH head bar) → settled AH close, not live',
    in: { symbol: 'RNST', interval: '1min', phase: 'overnight', headBarTime: chartSec('2026-12-07T19:59:00'), now: ON_EVENING },
    out: { priceMark: SETTLED.post, showRegularCloseLine: true },
  },
  {
    name: 'US 1min overnight, regular-session head bar → settled official close',
    in: { symbol: 'COST', interval: '1min', phase: 'overnight', headBarTime: chartSec('2026-12-07T15:59:00'), now: ON_EVENING },
    out: { priceMark: SETTLED_CLOSE, showRegularCloseLine: false },
  },
  {
    name: 'US 1min pre-market whose last print was overnight → settled overnight close (the night has ended)',
    in: { symbol: 'AMD', interval: '1min', phase: 'pre', headBarTime: chartSec('2026-12-08T03:59:00'), now: new Date('2026-12-08T04:30:00-05:00') },
    out: { priceMark: SETTLED.overnight, showRegularCloseLine: true },
  },
  {
    name: 'US 1min pre-market whose last print was last evening → settled overnight close, not live tape',
    in: { symbol: 'AMD', interval: '1min', phase: 'pre', headBarTime: chartSec('2026-12-07T22:29:00'), now: new Date('2026-12-08T04:30:00-05:00') },
    out: { priceMark: SETTLED.overnight, showRegularCloseLine: true },
  },
  {
    name: 'US 1min regular session with no print since 03:59 → still the settled overnight close, not live',
    in: { symbol: 'COST', interval: '1min', phase: 'open', headBarTime: chartSec('2026-12-08T03:59:00'), now: new Date('2026-12-08T09:31:00-05:00') },
    out: { priceMark: SETTLED.overnight, showRegularCloseLine: true },
  },
  {
    name: 'US 1min after-hours with no print since 03:59 → still the settled overnight close, not live',
    in: { symbol: 'RNST', interval: '1min', phase: 'post', headBarTime: chartSec('2026-12-08T03:59:00'), now: new Date('2026-12-08T16:30:00-05:00') },
    out: { priceMark: SETTLED.overnight, showRegularCloseLine: true },
  },
  {
    name: 'US 1min the next night with no print since 03:59 → last night\'s settled close, not tonight\'s tape',
    in: { symbol: 'RNST', interval: '1min', phase: 'overnight', headBarTime: chartSec('2026-12-08T03:59:00'), now: new Date('2026-12-08T22:30:00-05:00') },
    out: { priceMark: SETTLED.overnight },
  },
  {
    name: 'US 1min pre-market whose last print was yesterday\'s pre-market → that day\'s settled close',
    in: { symbol: 'RNST', interval: '1min', phase: 'pre', headBarTime: chartSec('2026-12-07T08:00:00'), now: new Date('2026-12-08T04:30:00-05:00') },
    out: { priceMark: SETTLED.pre },
  },
  {
    name: 'US 1min closed with an overnight head bar → settled overnight close + official-close line',
    in: { symbol: 'AMD', interval: '1min', phase: 'closed', headBarTime: chartSec('2026-12-08T03:59:00'), now: SATURDAY },
    out: { priceMark: SETTLED.overnight, showRegularCloseLine: true },
  },
  {
    name: 'US index 1min overnight → settled-close, badge closed (an index never trades overnight)',
    in: { symbol: '^GSPC', interval: '1min', phase: 'overnight', headBarTime: chartSec('2026-12-07T15:59:00'), now: ON_EVENING },
    out: { priceMark: SETTLED_CLOSE, badge: 'closed' },
  },
  {
    name: 'US 1day overnight before midnight, head bar the day that just ended → settled-close, fold off',
    in: { symbol: 'AMD', interval: '1day', phase: 'overnight', headBarTime: chartSec('2026-12-07T00:00:00'), now: ON_EVENING },
    out: { priceMark: SETTLED_CLOSE, foldDailyQuote: false },
  },
  {
    name: 'US 1day overnight, head bar the coming trade date → forming, fold still off',
    in: { symbol: 'AMD', interval: '1day', phase: 'overnight', headBarTime: chartSec('2026-12-08T00:00:00'), now: ON_EVENING },
    out: { priceMark: null, foldDailyQuote: false },
  },
  {
    name: 'US 1day overnight past midnight, head bar yesterday → settled-close',
    in: { symbol: 'AMD', interval: '1day', phase: 'overnight', headBarTime: chartSec('2026-12-07T00:00:00'), now: ON_SMALL_HOURS },
    out: { priceMark: SETTLED_CLOSE, foldDailyQuote: false },
  },
  {
    name: 'US 1min closed with a pre-market head bar → settled PM close, no close line',
    in: { symbol: 'AMD', interval: '1min', phase: 'closed', headBarTime: chartSec('2026-07-06T09:15:00'), now: US_NIGHT },
    out: { priceMark: SETTLED.pre, showRegularCloseLine: false },
  },
  {
    name: 'US 1min closed with a regular-session head bar → settled official close',
    in: { symbol: 'AMD', interval: '1min', phase: 'closed', headBarTime: chartSec('2026-07-06T15:59:00'), now: US_NIGHT },
    out: { priceMark: SETTLED_CLOSE, showRegularCloseLine: false },
  },
  {
    name: 'US 4hour is not an ext interval: post phase → default styling',
    in: { symbol: 'AMD', interval: '4hour', phase: 'post', headBarTime: chartSec('2026-07-06T16:00:00'), now: US_EVENING },
    out: { priceMark: null, showRegularCloseLine: false },
  },
  {
    name: 'US 4hour closed → settled-close',
    in: { symbol: 'AMD', interval: '4hour', phase: 'closed', headBarTime: chartSec('2026-07-06T16:00:00'), now: US_NIGHT },
    out: { priceMark: SETTLED_CLOSE },
  },

  // --- Non-US / index intraday: no ext labels, phase drives the settle ---
  {
    name: 'HK 1min during lunch (legacy phase "open") → default styling',
    in: { symbol: '0700.HK', interval: '1min', phase: 'open', headBarTime: chartSec('2026-07-06T11:59:00'), now: US_MIDDAY },
    out: { priceMark: null },
  },
  {
    name: 'HK 1min evening (closed) → settled-close',
    in: { symbol: '0700.HK', interval: '1min', phase: 'closed', headBarTime: chartSec('2026-07-06T15:59:00'), now: HK_EVENING },
    out: { priceMark: SETTLED_CLOSE },
  },
  {
    name: 'HK 1min evening with a legacy null phase → no settle (pre-CMDP fallback)',
    in: { symbol: '0700.HK', interval: '1min', phase: null, headBarTime: chartSec('2026-07-06T15:59:00'), now: HK_EVENING },
    out: { priceMark: null },
  },
  {
    name: 'US index 1min closed → settled-close (no ext label for indexes)',
    in: { symbol: '^GSPC', interval: '1min', phase: 'closed', headBarTime: chartSec('2026-07-06T19:59:00'), now: US_NIGHT },
    out: { priceMark: SETTLED_CLOSE },
  },

  // --- 1day: fold gate + settled head ---
  {
    name: 'corn 1day in the morning session → live fold on',
    in: { symbol: 'ZCUSX', interval: '1day', phase: 'open', headBarTime: chartSec('2026-12-08T00:00:00'), now: new Date('2026-12-08T11:00:00-05:00') },
    out: { priceMark: null, foldDailyQuote: true },
  },
  {
    name: 'corn 1day on Sunday evening, head bar dated Sunday → forming, fold on',
    in: { symbol: 'ZCUSX', interval: '1day', phase: 'open', headBarTime: chartSec('2026-12-06T00:00:00'), now: new Date('2026-12-06T20:30:00-05:00') },
    out: { priceMark: null, foldDailyQuote: true },
  },
  {
    name: 'corn 1day after the evening reopen, head bar the day that ended → settled-close, fold off',
    in: { symbol: 'ZCUSX', interval: '1day', phase: 'open', headBarTime: chartSec('2026-12-08T00:00:00'), now: new Date('2026-12-08T20:30:00-05:00') },
    out: { priceMark: SETTLED_CLOSE, foldDailyQuote: false },
  },
  {
    name: 'US 1day mid-session → live fold on, default styling',
    in: { symbol: 'AMD', interval: '1day', phase: 'open', headBarTime: chartSec('2026-07-06T00:00:00'), now: US_MIDDAY },
    out: { priceMark: null, foldDailyQuote: true },
  },
  {
    name: 'US 1day after-hours → fold OFF (AH tape must not enter the daily candle)',
    in: { symbol: 'AMD', interval: '1day', phase: 'post', headBarTime: chartSec('2026-07-06T00:00:00'), now: US_EVENING },
    out: { priceMark: null, foldDailyQuote: false },
  },
  {
    name: 'US 1day overnight closed, head bar still venue-today → settled-close, fold off',
    in: { symbol: 'AMD', interval: '1day', phase: 'closed', headBarTime: chartSec('2026-07-06T00:00:00'), now: US_NIGHT },
    out: { priceMark: SETTLED_CLOSE, foldDailyQuote: false },
  },
  {
    name: 'US 1day pre-market with yesterday head bar → settled-close via date rule',
    in: { symbol: 'AMD', interval: '1day', phase: 'pre', headBarTime: chartSec('2026-07-02T00:00:00'), now: US_MORNING },
    out: { priceMark: SETTLED_CLOSE, foldDailyQuote: false },
  },
  {
    name: 'US 1day null phase, head bar today → fold on (pre-CMDP date-only gate)',
    in: { symbol: 'AMD', interval: '1day', phase: null, headBarTime: chartSec('2026-07-06T00:00:00'), now: US_MIDDAY },
    out: { priceMark: null, foldDailyQuote: true },
  },
  {
    name: 'US 1day null phase, head bar yesterday → settled, fold off',
    in: { symbol: 'AMD', interval: '1day', phase: null, headBarTime: chartSec('2026-07-02T00:00:00'), now: US_MORNING },
    out: { priceMark: SETTLED_CLOSE, foldDailyQuote: false },
  },
  {
    name: 'HK 1day evening (closed, head bar venue-today) → settled-close, fold off',
    in: { symbol: '0700.HK', interval: '1day', phase: 'closed', headBarTime: chartSec('2026-07-06T00:00:00'), now: HK_EVENING },
    out: { priceMark: SETTLED_CLOSE, foldDailyQuote: false },
  },

  // --- Empty series ---
  {
    name: 'empty series → nothing to mark, no fold, no close line',
    in: { symbol: 'AMD', interval: '1min', phase: 'closed', headBarTime: null, now: US_NIGHT },
    out: { priceMark: null, foldDailyQuote: false, showRegularCloseLine: false },
  },
];

describe('deriveMarketSession', () => {
  it.each(TABLE)('$name', ({ in: inputs, out }) => {
    const session = deriveMarketSession(inputs);
    for (const [key, value] of Object.entries(out)) {
      expect(session[key as keyof MarketSession], key).toEqual(value);
    }
  });

  describe('badge', () => {
    it('WS delivering wins over a stale closed phase', () => {
      const s = deriveMarketSession({
        symbol: 'AMD', interval: '1min', phase: 'closed',
        headBarTime: chartSec('2026-07-06T15:59:00'), wsLive: true, now: US_MIDDAY,
      });
      expect(s.badge).toBe('live');
    });

    it('closed phase without WS → closed', () => {
      const s = deriveMarketSession({
        symbol: '0700.HK', interval: '1min', phase: 'closed',
        headBarTime: chartSec('2026-07-06T15:59:00'), now: HK_EVENING,
      });
      expect(s.badge).toBe('closed');
    });

    it('open phase without WS → delayed; unknown phase → delayed', () => {
      const base = {
        symbol: 'AMD', interval: '1min',
        headBarTime: chartSec('2026-07-06T11:59:00'), now: US_MIDDAY,
      };
      expect(deriveMarketSession({ ...base, phase: 'open' }).badge).toBe('delayed');
      expect(deriveMarketSession({ ...base, phase: null }).badge).toBe('delayed');
    });
  });
});

describe('getExtendedHoursType', () => {
  it('classifies against the 09:30–16:00 ET regular session', () => {
    expect(getExtendedHoursType(chartSec('2026-07-06T09:29:00'))).toBe('pre');
    expect(getExtendedHoursType(chartSec('2026-07-06T09:30:00'))).toBeNull();
    expect(getExtendedHoursType(chartSec('2026-07-06T15:59:00'))).toBeNull();
    expect(getExtendedHoursType(chartSec('2026-07-06T16:00:00'))).toBe('post');
  });

  it('reads 04:00 to 20:00 as pre/post and the night either side of it as overnight', () => {
    expect(getExtendedHoursType(chartSec('2026-12-08T03:59:00'))).toBe('overnight');
    expect(getExtendedHoursType(chartSec('2026-12-08T00:00:00'))).toBe('overnight');
    expect(getExtendedHoursType(chartSec('2026-12-08T04:00:00'))).toBe('pre');
    expect(getExtendedHoursType(chartSec('2026-12-08T19:59:00'))).toBe('post');
    expect(getExtendedHoursType(chartSec('2026-12-08T20:00:00'))).toBe('overnight');
    expect(getExtendedHoursType(chartSec('2026-12-08T21:00:00'))).toBe('overnight');
  });
});

describe('usTradeDateOfChartSec', () => {
  it('names a print for the day its trade date ends: the evening rolls forward, the small hours stay', () => {
    expect(usTradeDateOfChartSec(chartSec('2026-12-06T21:00:00'))).toBe('2026-12-07'); // Sunday night is Monday's
    expect(usTradeDateOfChartSec(chartSec('2026-12-07T19:59:00'))).toBe('2026-12-07');
    expect(usTradeDateOfChartSec(chartSec('2026-12-07T23:59:00'))).toBe('2026-12-08');
    expect(usTradeDateOfChartSec(chartSec('2026-12-08T03:59:00'))).toBe('2026-12-08');
    expect(usTradeDateOfChartSec(chartSec('2026-12-31T22:00:00'))).toBe('2027-01-01');
  });
});

describe('isSettledDailyHead', () => {
  const ET = 'America/New_York';
  // Daily chart times encode the venue-local date as fake UTC midnight.
  const dayBar = (isoDate: string) => ({ time: Date.parse(`${isoDate}T00:00:00Z`) / 1000 });

  it('true during pre-market: head bar is still yesterday on the venue clock', () => {
    const preMarket = new Date('2024-03-12T11:50:00Z'); // 07:50 ET Tuesday
    expect(isSettledDailyHead([dayBar('2024-03-11')], ET, preMarket)).toBe(true);
  });

  it('false during the session: head bar is the venue-today forming bar', () => {
    const midSession = new Date('2024-03-12T15:00:00Z'); // 11:00 ET Tuesday
    expect(isSettledDailyHead([dayBar('2024-03-12')], ET, midSession)).toBe(false);
  });

  it('true on weekends: head bar is Friday, now is Saturday', () => {
    const saturday = new Date('2024-03-16T16:00:00Z');
    expect(isSettledDailyHead([dayBar('2024-03-15')], ET, saturday)).toBe(true);
  });

  it('uses the venue clock, not the viewer clock', () => {
    // 21:30 ET Tuesday == 09:30 HKT Wednesday: an HK head bar dated Wednesday
    // is live on the venue clock. In New York it is Wednesday's trade date
    // already (its overnight session opened at 21:00), so Tuesday's bar has
    // settled.
    const usEvening = new Date('2024-03-13T01:30:00Z');
    expect(isSettledDailyHead([dayBar('2024-03-13')], 'Asia/Hong_Kong', usEvening)).toBe(false);
    expect(isSettledDailyHead([dayBar('2024-03-12')], ET, usEvening)).toBe(true);
  });

  it('only the head bar matters', () => {
    const midSession = new Date('2024-03-12T15:00:00Z');
    const bars = [dayBar('2024-03-08'), dayBar('2024-03-11'), dayBar('2024-03-12')];
    expect(isSettledDailyHead(bars, ET, midSession)).toBe(false);
  });

  it('false for an empty or missing series', () => {
    expect(isSettledDailyHead([], ET)).toBe(false);
    expect(isSettledDailyHead(null, ET)).toBe(false);
    expect(isSettledDailyHead(undefined, ET)).toBe(false);
  });
});

describe('isOvernightPrint', () => {
  const at = (iso: string) => Date.parse(iso);
  const tonight = new Date('2026-12-07T22:30:00-05:00'); // Monday night: Tuesday's trade date

  it('counts a print made in the overnight session under way', () => {
    expect(isOvernightPrint(at('2026-12-07T21:15:00-05:00'), tonight)).toBe(true);
    expect(isOvernightPrint(at('2026-12-08T01:00:00-05:00'), new Date('2026-12-08T02:00:00-05:00'))).toBe(true);
  });

  it('does not count last night\'s print read tonight', () => {
    expect(isOvernightPrint(at('2026-12-07T02:00:00-05:00'), tonight)).toBe(false);
  });

  it('does not count an after-hours print from earlier this evening', () => {
    expect(isOvernightPrint(at('2026-12-07T19:59:00-05:00'), tonight)).toBe(false);
  });

  it('reads a missing time as no print', () => {
    expect(isOvernightPrint(null, tonight)).toBe(false);
    expect(isOvernightPrint(Number.NaN, tonight)).toBe(false);
  });
});

describe('tradeDayChartSec', () => {
  const ET = 'America/New_York';

  it('places a daily bar stamped 21:00 the evening before on its trade date, like one stamped at midnight', () => {
    // Thursday's bar, stamped Wednesday 21:00 New York or Thursday 00:00.
    expect(tradeDayChartSec(chartSec('2026-12-09T21:00:00'), ET)).toBe(chartSec('2026-12-10T00:00:00'));
    expect(tradeDayChartSec(chartSec('2026-12-10T00:00:00'), ET)).toBe(chartSec('2026-12-10T00:00:00'));
  });

  it('places a weekly bar stamped Sunday 21:00 on the Monday its week starts', () => {
    expect(tradeDayChartSec(chartSec('2026-12-06T21:00:00'), ET)).toBe(chartSec('2026-12-07T00:00:00'));
  });

  it('keeps another venue\'s bar on its own date', () => {
    expect(tradeDayChartSec(chartSec('2026-12-09T21:00:00'), 'Asia/Hong_Kong')).toBe(chartSec('2026-12-09T00:00:00'));
  });
});

describe('daily head bar by trade date', () => {
  const thursdayMidday = new Date('2026-12-10T12:00:00-05:00');
  const thursdayBar = chartSec('2026-12-10T00:00:00');

  it('reads Thursday\'s bar as the live head during Thursday\'s regular session, however it was stamped', () => {
    for (const stamp of [chartSec('2026-12-09T21:00:00'), chartSec('2026-12-10T00:00:00')]) {
      const session = deriveMarketSession({
        symbol: 'AMD', interval: '1day', phase: 'open', headBarTime: tradeDayChartSec(stamp, 'America/New_York'), now: thursdayMidday,
      });
      expect(session.priceMark).toBeNull();
      expect(session.foldDailyQuote).toBe(true);
    }
    expect(isSettledDailyHead([{ time: thursdayBar }], 'America/New_York', thursdayMidday)).toBe(false);
  });

  it('keeps the calendar date for a pair whose clock only falls back to New York: its day does not turn at 20:00', () => {
    // 21:30 New York: a US stock's head is the coming trade date's, a crypto pair's is still today's.
    const evening = new Date('2026-12-10T21:30:00-05:00');
    expect(isSettledDailyHeadTime(thursdayBar, 'America/New_York', evening)).toBe(true);
    expect(isSettledDailyHeadTime(thursdayBar, 'America/New_York', evening, false)).toBe(false);
    const pair = deriveMarketSession({ symbol: 'BTC-USD', interval: '1day', phase: null, headBarTime: thursdayBar, now: evening });
    const stock = deriveMarketSession({ symbol: 'AMD', interval: '1day', phase: null, headBarTime: thursdayBar, now: evening });
    expect(pair.foldDailyQuote).toBe(true);
    expect(stock.foldDailyQuote).toBe(false);
  });

  it('reads the daily head as settled from 20:00 with a legacy null phase: the next trade date has begun', () => {
    const session = deriveMarketSession({
      symbol: 'AMD', interval: '1day', phase: null, headBarTime: thursdayBar, now: new Date('2026-12-10T22:00:00-05:00'),
    });
    expect(session.priceMark).toEqual({ session: null, settled: true });
    expect(session.foldDailyQuote).toBe(false);
  });
});

describe('effectivePhase', () => {
  it('closes the night for an index or a foreign listing, and leaves a US equity overnight', () => {
    expect(effectivePhase('overnight', 'AMD')).toBe('overnight');
    expect(effectivePhase('overnight', '^GSPC')).toBe('closed');
    expect(effectivePhase('overnight', '0700.HK')).toBe('closed');
    expect(effectivePhase('open', '^GSPC')).toBe('open');
    expect(effectivePhase(null, 'AMD')).toBeNull();
  });
});

describe('US_SESSION_BOUNDS', () => {
  it('agrees with the session classifier at each bound', () => {
    const at = (mins: number) => chartSec('2026-12-08T00:00:00') + mins * 60;
    expect(getExtendedHoursType(at(US_SESSION_BOUNDS.preOpen))).toBe('pre');
    expect(getExtendedHoursType(at(US_SESSION_BOUNDS.open))).toBeNull();
    expect(getExtendedHoursType(at(US_SESSION_BOUNDS.close))).toBe('post');
    expect(getExtendedHoursType(at(US_SESSION_BOUNDS.postEnd))).toBe('overnight');
  });
});

it('recognizes protocol pair spellings without treating commodity codes as currencies', () => {
  for (const pair of ['BTCUSD', 'btcusdt', 'SHIBUSD', 'EURUSD', 'USDJPY', 'AUDNZD', 'ETH-BTC', 'EUR-CHF']) {
    expect(onUTCTradeCalendar(pair), pair).toBe(true);
    expect(onUSTradeCalendar(pair), pair).toBe(false);
  }
  for (const symbol of ['RTYUSD', 'MGCUSD', 'BRK-B', 'BTC', 'USDC', 'BTCUSD.XNAS']) {
    expect(onUTCTradeCalendar(symbol), symbol).toBe(false);
  }
});

describe('onUSTradeCalendar', () => {
  it('holds for a US listing alone, not an index, a foreign listing or an FX, futures or crypto pair', () => {
    for (const symbol of ['AAPL', 'BRK-B', 'BRK.B']) expect(onUSTradeCalendar(symbol)).toBe(true);
    for (const symbol of ['^GSPC', '0700.HK', '600519.SH', 'BTC-USD', 'ETH-USDT', 'X:BTCUSD', 'EURUSD=X', 'ES=F', 'C:EURUSD', null]) {
      expect(onUSTradeCalendar(symbol)).toBe(false);
    }
  });
});

describe('symbolTradeDateOfChartSec', () => {
  it('turns the day at 20:00 for a US listing alone: a future, pair or index keeps its calendar date', () => {
    const before = chartSec('2026-12-07T19:59:00');
    const after = chartSec('2026-12-07T20:01:00');
    expect(symbolTradeDateOfChartSec(before, 'AAPL')).toBe('2026-12-07');
    expect(symbolTradeDateOfChartSec(after, 'AAPL')).toBe('2026-12-08');
    for (const symbol of ['ES=F', 'BTC-USD', 'EURUSD=X', '^GSPC']) {
      expect(symbolTradeDateOfChartSec(after, symbol)).toBe(symbolTradeDateOfChartSec(before, symbol));
    }
    const evening = Date.parse('2026-12-07T20:30:00-05:00');
    expect(symbolTradeDate(evening, 'AAPL')).toBe('2026-12-08');
    expect(symbolTradeDate(evening, 'ES=F')).toBe('2026-12-07');
  });
});
