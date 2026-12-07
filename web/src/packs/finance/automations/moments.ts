import { isWeekend } from '@internationalized/date';
import { US_MARKET_TZ } from '@/lib/bars/exchanges';
import type { PackMoment } from '@/packs/slots/automationForms';
import { dayIn, instantAt } from '@/pages/Automations/utils/moments';
import type { TimeOfDay } from '@/pages/Automations/utils/timeOfDay';

/** The next weekday on which the US market's clock reaches `t` after `now`.
 *  Exchange holidays are not known here; the pick shows its date, so a
 *  closed day is visible before it is chosen. */
export function nextMarketDayAt(now: Date, t: TimeOfDay, tz = US_MARKET_TZ): Date {
  for (let day = dayIn(now, tz); ; day = day.add({ days: 1 })) {
    const at = instantAt(day, t, tz);
    // The US market's weekend, not the reader's: `isWeekend` reads it off
    // the locale's region, and in some regions it starts on Friday.
    if (at > now && !isWeekend(day, 'en-US')) return at;
  }
}

/** Half an hour before the 9:30 open, and a quarter hour after the 4:00
 *  close, once closing prints have settled. */
const BEFORE_OPEN: TimeOfDay = { hour: 9, minute: 0 };
const AFTER_CLOSE: TimeOfDay = { hour: 16, minute: 15 };

export const MARKET_MOMENTS: readonly PackMoment[] = [
  { id: 'beforeOpen', labelKey: 'automation:quickBeforeOpen', at: (now) => nextMarketDayAt(now, BEFORE_OPEN) },
  { id: 'afterClose', labelKey: 'automation:quickAfterClose', at: (now) => nextMarketDayAt(now, AFTER_CLOSE) },
];
