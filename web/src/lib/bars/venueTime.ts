/**
 * A quote's or a chart series' stamps on its venue's clock, which only a
 * listing's exchange can name. How current the row is stays in
 * `lib/freshness`, which these read.
 */
import type { TFunction } from 'i18next';
import { createDateFormatter } from '@/lib/format';
import { freshnessSpecText, isDailyInterval, resolveChartFreshness } from '@/lib/freshness';
import { providerLabel } from '@/lib/providerLabels';
import { dateStrInTz } from '@/lib/utils';
import type { Freshness } from '@/types/market';
import { timezoneForSymbol } from './exchanges';

type VenueShape = 'clock' | 'date' | 'dateClock';

const CLOCK: Intl.DateTimeFormatOptions = { hour: '2-digit', minute: '2-digit', hour12: false };
const VENUE_SHAPES: Record<VenueShape, Intl.DateTimeFormatOptions> = {
  clock: CLOCK,
  date: { month: 'short', day: 'numeric' },
  dateClock: { month: 'short', day: 'numeric', ...CLOCK },
};
const venueFormatters = new Map<string, (d: number, locale: string) => string>();

/** A stamp on the symbol's venue clock, in the app's language rather than the
 *  browser's, so a zh session never reads "Sep 24". */
function venueFormat(ms: number, symbol: string, shape: VenueShape, locale: string): string {
  const timeZone = timezoneForSymbol(symbol);
  const key = `${shape}|${timeZone}`;
  let format = venueFormatters.get(key);
  if (!format) {
    format = createDateFormatter({ ...VENUE_SHAPES[shape], timeZone });
    venueFormatters.set(key, format);
  }
  return format(ms, locale);
}

/** `HH:MM` on the symbol's venue clock, prefixed with the date when that is not
 *  the venue's today (a Thursday close read on Sunday), or null for no stamp. */
export function venueTime(
  ms: number | null | undefined,
  symbol: string,
  locale: string,
  now: number,
): string | null {
  if (typeof ms !== 'number' || ms <= 0) return null;
  const tz = timezoneForSymbol(symbol);
  const sameDay = dateStrInTz(ms, tz) === dateStrInTz(now, tz);
  return venueFormat(ms, symbol, sameDay ? 'clock' : 'dateClock', locale);
}

/** The last bar's stamp in venue time: a date for a daily series, a time otherwise. */
export function lastBarLabel(
  freshness: Freshness | null | undefined,
  symbol: string,
  locale: string,
  now: number,
): string | null {
  const ms = freshness?.actual_latest;
  if (typeof ms !== 'number' || ms <= 0) return null;
  return isDailyInterval(freshness?.interval)
    ? venueFormat(ms, symbol, 'date', locale)
    : venueTime(ms, symbol, locale, now);
}

export interface ChartFreshnessParts {
  source: string | null;
  state: string | null;
  lastBar: string | null;
}

/** The chart series' source, state and last bar as separate strings, so the
 *  header (joined on one line) and the badge tooltip (one line each) cannot
 *  order or word them differently. */
export function chartFreshnessParts(
  t: TFunction,
  freshness: Freshness | null | undefined,
  symbol: string,
  locale: string,
  now: number,
): ChartFreshnessParts {
  const bar = lastBarLabel(freshness, symbol, locale, now);
  return {
    source: providerLabel(freshness?.source, t),
    state: freshnessSpecText(t, resolveChartFreshness(freshness)),
    lastBar: bar ? t('marketView:header.chartLastBar', { time: bar }) : null,
  };
}
