import { getExtendedHoursType, INTERVAL_SECONDS, onUSTradeCalendar, timezoneForSymbol } from '@/lib/bars';
import { utcMsToChartSec } from '@/lib/utils';
import { visibleProfile, type PriceBar } from './priceDisplay';

export const PROFILE_SPACING = 44;
export const MIN_PROFILE_SPACING = 13;

export function candleProfile(parts: readonly PriceBar[]) {
  if (parts.length < 2) return null;
  const p = visibleProfile(parts, 40);
  if (!p) return null;
  // Grow a contiguous value area from the busiest price toward the
  // heavier adjacent band. Include the whole band that crosses 70%.
  const { peak, rows } = p;
  let first = peak, last = peak, sum = rows[peak];
  const target = rows.reduce((a, b) => a + b, 0) * 0.7;
  while (sum < target && (first > 0 || last < rows.length - 1)) {
    sum += (rows[first - 1] ?? -1) >= (rows[last + 1] ?? -1) ? rows[--first] : rows[++last];
  }
  return { ...p, first, last };
}

export type CandleProfiles = Map<number, NonNullable<ReturnType<typeof candleProfile>>>;

// Only called for dates with a US daily candle. Intraday bars include
// after-hours trades, and the legacy feed carries no historical session end.
// The day after Thanksgiving, July 3 and Christmas Eve end at 13:00 when
// traded. XNYS also records two exceptional Fridays in the early 2000s.
function shortSession(time: number) {
  const date = new Date(time * 1000);
  const month = date.getUTCMonth() + 1, day = date.getUTCDate();
  if (month === 11) return date.getUTCDay() === 5 && day >= 23 && day <= 29;
  if (month === 7) return day === (date.getUTCFullYear() === 2002 ? 5 : 3);
  return month === 12 && (day === 24 || (date.getUTCFullYear() === 2003 && day === 26));
}

// Chart timestamps are exchange-local seconds. Match actual parent starts,
// including non-hour-aligned opens. A missing parent must leave a gap.
export function buildProfiles(parents: readonly PriceBar[], fine: readonly PriceBar[], interval: string, symbol: string) {
  const profiles: CandleProfiles = new Map();
  const regular = interval === '1day' && parents[0]?.tradeDay == null && onUSTradeCalendar(symbol);
  let j = 0;
  for (const [i, bar] of parents.entries()) {
    const duration = regular && shortSession(bar.time) ? 13 * 3600 : INTERVAL_SECONDS[interval];
    // UTC midnights can be 23 or 25 hours apart on the display clock.
    const boundary = interval === '1day' && bar.tradeDay != null
      ? utcMsToChartSec((bar.tradeDay + 86400) * 1000, timezoneForSymbol(symbol))
      : bar.time + duration;
    const end = Math.min(boundary, parents[i + 1]?.time ?? Infinity);
    while (j < fine.length && fine[j].time < bar.time) j++;
    const parts = [];
    while (j < fine.length && fine[j].time < end) {
      const part = fine[j++];
      if ((regular && getExtendedHoursType(part.time)) || !(Number(part.volume) > 0)) continue;
      // Keep out-of-session prints and adjustment mismatches outside the candle.
      if (part.low > bar.high || part.high < bar.low) continue;
      parts.push({ ...part, low: Math.max(part.low, bar.low), high: Math.min(part.high, bar.high) });
    }
    const profile = candleProfile(parts);
    if (profile) profiles.set(bar.time, profile);
  }
  return profiles;
}
