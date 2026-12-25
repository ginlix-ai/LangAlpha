import { createDateFormatter, createFormatter } from '@/lib/format';
import { formatMoney } from '@/lib/bars';
import { isDailyInterval } from './replayModel';

const signedPercent = createFormatter({ style: 'percent', minimumFractionDigits: 1, maximumFractionDigits: 1, signDisplay: 'exceptZero' });
const quantity = createFormatter({ maximumFractionDigits: 4 });
const smallQuantity = createFormatter({ maximumSignificantDigits: 4 });
// Chart times are the venue's wall clock written as UTC, so they are read in UTC.
const barDate = createDateFormatter({ year: 'numeric', month: 'short', day: 'numeric', timeZone: 'UTC' });
const barDateTime = createDateFormatter({ year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hourCycle: 'h23', timeZone: 'UTC' });

export function formatReplayPercent(fraction: number, locale: string): string {
  return signedPercent(fraction, locale);
}

/** Four decimals, or four digits under one unit, so a sliver of a coin never reads as zero. */
export function formatReplayQty(qty: number, locale: string): string {
  return (Math.abs(qty) < 1 ? smallQuantity : quantity)(qty, locale);
}

/** Whole units past a thousand, cents below it. */
export function formatReplayMoney(value: number | null, currency: string | undefined, locale: string, signed = false): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return formatMoney(value, currency ?? null, locale, { signed, decimals: Math.abs(value) >= 1000 ? 0 : 2 });
}

/**
 * A per-unit price, cents and up to `places` where it has them (a listing's
 * `quotePlaces`); one under a unit keeps four, as a quote does.
 */
export function formatReplayPrice(value: number, currency: string | null | undefined, locale: string, places = 4): string {
  return formatMoney(value, currency ?? null, locale, { upTo: Math.abs(value) < 1 ? Math.max(places, 4) : places });
}

/** A bar's time on the chart's clock: its date, and its time of day below a day. */
export function formatBarTime(chartSeconds: number, interval: string, locale: string): string {
  return (isDailyInterval(interval) ? barDate : barDateTime)(chartSeconds * 1000, locale);
}
