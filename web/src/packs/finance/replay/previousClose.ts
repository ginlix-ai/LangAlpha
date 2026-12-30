/** The close a replayed intraday bar's change is measured from: the session before its own, not the bar before. */
import { barRequestDate } from '@/lib/bars/chartDataLoaders';
import { isCommodity, timezoneForSymbol, US_MARKET_TZ } from '@/lib/bars/exchanges';
import { commoditySessionDate, getExtendedHoursType, onUSTradeCalendar } from '@/lib/bars/marketSession';
import { onClock, type TapeBar } from './replayModel';

/** A symbol's daily closes, oldest first. */
export interface DailyCloses {
  symbol: string;
  days: readonly { date: string; close: number }[];
  /** What is taken out of the prices, where the source says; closes on another basis than the bars are of no use to them. */
  priceTreatment?: string;
}

/** A trade date turns on a half hour of any venue's clock, so a bar's date holds for the ones beside it. */
const HALF_HOUR = 1800;

/**
 * Per bar of an intraday `tape`, the close of the last session on an earlier
 * trade date, so every bar of a day has the same one; null where neither the
 * bars nor `daily` reach back that far. A day turns on the venue's calendar: a
 * US listing's overnight bars belong to the next date, and so do a commodity's
 * from its evening reopen. The daily close is the
 * official one, which the day's last bar can miss (a closing auction). Where
 * there is none for that session, its last bar inside regular hours stands in,
 * a half day's as if it ran to the usual close: early closes are not known here.
 */
export function previousCloses(tape: readonly TapeBar[], symbol: string, chartTz?: string, daily?: DailyCloses | null): (number | null)[] {
  const us = onUSTradeCalendar(symbol);
  const venueClock = chartTz && chartTz !== timezoneForSymbol(symbol) ? (t: number) => onClock(t, chartTz, US_MARKET_TZ) : (t: number) => t;
  const commodity = isCommodity(symbol);
  // FMP dates some commodities' Sunday evenings as a day of their own, which closes no session.
  const days = (daily?.days ?? []).filter((day) => !commodity || new Date(day.date).getUTCDay() !== 0);
  let next = 0;
  let slot = NaN;
  let slotDate = '';
  let date = '';
  let close: number | null = null;
  let regular: { date: string; close: number } | null = null;
  return tape.map((bar) => {
    const half = Math.floor(bar.time / HALF_HOUR);
    if (half !== slot) {
      slot = half;
      slotDate = commodity ? commoditySessionDate(venueClock(bar.time)) : barRequestDate(symbol, bar.time, chartTz);
    }
    if (slotDate !== date) {
      date = slotDate;
      while (next < days.length && days[next].date < date) next++;
      // The first day of the tape has only the daily bars to go by: where they stop short of it, sessions between may be missing.
      const official = next > 0 && (regular || next < days.length) ? days[next - 1] : null;
      close = (official && (!regular || official.date >= regular.date) ? official : regular)?.close ?? null;
    }
    if (!us || getExtendedHoursType(venueClock(bar.time)) === null) regular = { date, close: bar.close };
    return close;
  });
}
