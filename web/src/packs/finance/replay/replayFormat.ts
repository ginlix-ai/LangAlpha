import { createDateFormatter } from '@/lib/format';
import { isDailyInterval } from './replayModel';

// Chart times are the venue's wall clock written as UTC, so they are read in UTC.
const barDate = createDateFormatter({ year: 'numeric', month: 'short', day: 'numeric', timeZone: 'UTC' });
const barDateTime = createDateFormatter({ year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hourCycle: 'h23', timeZone: 'UTC' });

/** A bar's time on the chart's clock: its date, and its time of day below a day. */
export function formatBarTime(chartSeconds: number, interval: string, locale: string): string {
  return (isDailyInterval(interval) ? barDate : barDateTime)(chartSeconds * 1000, locale);
}
