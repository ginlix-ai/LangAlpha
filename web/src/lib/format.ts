/**
 * Locale-aware number/date formatters.
 *
 * Every formatter takes the locale as an argument (`useLocale()` in a
 * component), and `relativeTime` takes the time (`useNow()`), instead of
 * reading `i18n.language` or the clock itself. The React Compiler caches a call
 * on its arguments, so an input read behind its back pins the output at the
 * first value it saw: the old language after a switch, or a clock that never
 * moves. Intl instances are cached per locale, so a hot render path pays for
 * one construction per locale, not per call.
 */

// Defensive: if the locale is briefly empty or invalid (transient
// changeLanguage state, a broken cookie), the Intl constructor throws, and
// every formatted widget on the dashboard would crash at once. The fallback
// uses the host default locale, cached under the bad key so the construction
// is not retried on every call.
function perLocale<T>(make: (locale: string | undefined) => T): (locale: string) => T {
  const made = new Map<string, T>();
  return (locale) => {
    let value = made.get(locale);
    if (value === undefined) {
      try {
        value = make(locale);
      } catch {
        value = make(undefined);
      }
      made.set(locale, value);
    }
    return value;
  };
}

/** A figure given as text keeps every digit it carries, past what a float holds. */
export function createFormatter(
  opts: Intl.NumberFormatOptions,
): (n: number | Intl.StringNumericLiteral, locale: string) => string {
  const format = perLocale((locale) => new Intl.NumberFormat(locale, opts));
  return (n, locale) => format(locale).format(n);
}

export function createDateFormatter(
  opts: Intl.DateTimeFormatOptions,
): (d: Date | number, locale: string) => string {
  const format = perLocale((locale) => new Intl.DateTimeFormat(locale, opts));
  return (d, locale) => format(locale).format(d);
}

/** Orders names as people read them in `locale`: `file2` before `file10`, case and accents aside. */
export const nameCollator = perLocale((locale) => new Intl.Collator(locale, { numeric: true, sensitivity: 'base' }));

// Option sets shared by several components.
export const shortMonthDay = createDateFormatter({ month: 'short', day: 'numeric' });
export const clockTime = createDateFormatter({ hour: 'numeric', minute: '2-digit' });
export const paddedClockTime = createDateFormatter({ hour: '2-digit', minute: '2-digit' });
export const mediumDate = createDateFormatter({ dateStyle: 'medium' });
export const mediumDateTime = createDateFormatter({ dateStyle: 'medium', timeStyle: 'short' });
export const mediumTime = createDateFormatter({ timeStyle: 'medium' });
export const shortWeekday = createDateFormatter({ weekday: 'short' });
export const weekdayMonthDay = createDateFormatter({ weekday: 'long', month: 'short', day: 'numeric' });

// The fields Date#toLocaleString() prints by default.
const dateTime = createDateFormatter({
  year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric',
});

/** A timestamp string as a date and time in `locale`. An unparseable one comes
 *  back as written, since Intl throws a RangeError on an invalid Date. */
export function formatTimestamp(ts: string | null | undefined, locale: string, format = dateTime): string {
  if (!ts) return '';
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return ts;
  return format(d, locale);
}

const listFormat = perLocale((locale) => new Intl.ListFormat(locale, { type: 'conjunction' }));
// Not `type: 'unit'`, which Chinese joins with no separator at all.
const bareListFormat = perLocale((locale) => new Intl.ListFormat(locale, { type: 'conjunction', style: 'narrow' }));

/** Names listed with no conjunction, as the locale says "A, B, C". */
export function formatUnitList(items: readonly string[], locale: string): string {
  return bareListFormat(locale).format(items);
}

/** Names joined as the locale says "A, B and C". A Chinese conjunction is a
 *  word and is spaced from a Latin name or a number beside it (`moomoo 和
 *  Webull`), but not from Chinese (`2 个连接器和 2 个技能`), where a space
 *  reads as a gap; the enumeration comma needs no space. */
export function formatList(items: readonly string[], locale: string): string {
  const parts = listFormat(locale).formatToParts(items);
  const han = (ch: string | undefined) => !!ch && /\p{Script=Han}/u.test(ch);
  return parts
    .map((part, i) => {
      if (part.type !== 'literal' || !/^\p{Script=Han}+$/u.test(part.value)) return part.value;
      const before = han(parts[i - 1]?.value.at(-1)) ? '' : ' ';
      const after = han(parts[i + 1]?.value.at(0)) ? '' : ' ';
      return `${before}${part.value}${after}`;
    })
    .join('');
}

const zoneNames = new Map<string, string>();

/** A zone's name in `locale` ("Eastern Time", "中国标准时间"). UTC stays
 *  "UTC", which Intl would call "GMT". The short style names the country where
 *  a zone is a whole one ("Germany Time"). */
export function formatTimezoneName(
  tz: string,
  locale: string,
  style: 'longGeneric' | 'shortGeneric' = 'longGeneric',
): string {
  if (tz === 'UTC' || tz === 'Etc/UTC') return 'UTC';
  const key = `${locale}|${style}|${tz}`;
  let name = zoneNames.get(key);
  if (name === undefined) {
    try {
      const opts: Intl.DateTimeFormatOptions = { timeZone: tz, timeZoneName: style };
      let zone: Intl.DateTimeFormat;
      try {
        zone = new Intl.DateTimeFormat(locale, opts);
      } catch {
        zone = new Intl.DateTimeFormat(undefined, opts);
      }
      name = zone.formatToParts(new Date()).find((p) => p.type === 'timeZoneName')?.value ?? tz;
    } catch {
      name = tz;
    }
    zoneNames.set(key, name);
  }
  return name;
}

// Compact short-form integer formatter — `1234 → "1.2K"`, `5_142 → "5.1K"`,
// `1_500_000 → "1.5M"`. Locale-aware via Intl. Numbers under 1000 render in
// full; suffix style follows the active locale (en `K`, zh `万`, etc).
export const compactNumber = createFormatter({ notation: 'compact', maximumFractionDigits: 1 });

// Grouped, for a figure read in the locale's own style (`1,234.50`). `grouped`
// is `toLocaleString()`'s default digits; `integer` is a count. Not `fixed2`,
// which turns grouping off.
export const grouped = createFormatter({ maximumFractionDigits: 3 });
export const grouped2 = createFormatter({ minimumFractionDigits: 2, maximumFractionDigits: 2 });
export const integer = createFormatter({ maximumFractionDigits: 0 });
export const oneDecimal = createFormatter({ maximumFractionDigits: 1 });
// A share as a whole percent, from a ratio: `0.284 → "28%"`.
export const percent = createFormatter({ style: 'percent', maximumFractionDigits: 0 });

// The quote-strip variants. Two fixed decimals so a column of figures keeps
// its width from one tick to the next; grouping off because a stock price
// reads as one number (`1234.50`, not `1,234.50`). Null is the reader's
// concern: these take a number, the caller decides what an absent one shows.
export const fixed2 = createFormatter({ minimumFractionDigits: 2, maximumFractionDigits: 2, useGrouping: false });
// `exceptZero` rather than `always`: a flat or sub-cent move prints `0.00`, not `-0.00`.
export const signedFixed2 = createFormatter({ minimumFractionDigits: 2, maximumFractionDigits: 2, useGrouping: false, signDisplay: 'exceptZero' });
/** The placeholder a quote figure prints while it has no value. */
export const DASH = '—';
export const compactNumberFixed2 = createFormatter({ notation: 'compact', minimumFractionDigits: 2, maximumFractionDigits: 2 });

// Calendar days, as a market's daily bar is dated: a `YYYY-MM-DD` with no
// clock. Read at UTC midnight and printed in UTC, so no reader's offset moves
// the day.
const calendarDayRange = perLocale((locale) => new Intl.DateTimeFormat(locale, {
  year: 'numeric', month: 'short', day: 'numeric', timeZone: 'UTC',
}));
export const calendarMonthDay = createDateFormatter({ month: 'short', day: 'numeric', timeZone: 'UTC' });

/** `YYYY-MM-DD` as a UTC Date, or null for anything else. */
export function parseCalendarDay(day: string): Date | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(day);
  return m ? new Date(Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]))) : null;
}

/** "Oct 23", for a day whose year is said elsewhere; a string that is not a
 *  calendar day prints as it came. */
export function formatCalendarMonthDay(day: string, locale: string): string {
  const date = parseCalendarDay(day);
  return date ? calendarMonthDay(date, locale) : day;
}

/** "Oct 23, 2026"; a string that is not a calendar day prints as it came. */
export function formatCalendarDay(day: string, locale: string): string {
  const date = parseCalendarDay(day);
  return date ? calendarDayRange(locale).format(date) : day;
}

/** "Oct 5 – 23, 2026": the locale decides what the two ends share. */
export function formatCalendarDayRange(from: string, to: string, locale: string): string {
  const a = parseCalendarDay(from);
  const b = parseCalendarDay(to);
  if (!a || !b) return [from, to].filter(Boolean).join(' – ');
  // Older engines throw on a reversed range rather than printing it.
  return a <= b ? calendarDayRange(locale).formatRange(a, b) : calendarDayRange(locale).formatRange(b, a);
}

// A chart's wall clock: seconds that write the exchange's local time as if it
// were UTC (an intraday bar's time), so printed in UTC to keep the clock.
const wallClockRange = perLocale((locale) => new Intl.DateTimeFormat(locale, {
  month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit', timeZone: 'UTC',
}));

/** "Mar 31, 10:30 AM – 3:00 PM" for two wall-clock times in chart seconds. */
export function formatWallClockRange(fromSecs: number, toSecs: number, locale: string): string {
  const [a, b] = fromSecs <= toSecs ? [fromSecs, toSecs] : [toSecs, fromSecs];
  return wallClockRange(locale).formatRange(new Date(a * 1000), new Date(b * 1000));
}

const utf8 = new TextEncoder();

/** The bytes `text` takes as UTF-8, which is how the server counts a size limit. */
export const byteLength = (text: string): number => utf8.encode(text).length;

const BYTE_UNITS = ['B', 'KB', 'MB', 'GB', 'TB'] as const;

// A byte count in the largest binary unit it reaches, one decimal under ten
// (`40960 → "40 KB"`, `1536 → "1.5 KB"`). The number follows the locale; the
// unit symbols are the same everywhere, spaced so zh-CN reads `256 MB` too.
export function formatBytes(bytes: number, locale: string): string {
  if (!Number.isFinite(bytes) || bytes < 0) return `${oneDecimal(0, locale)} B`;
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < BYTE_UNITS.length - 1) {
    value /= 1024;
    unit += 1;
  }
  // 1023.7 KB would print as "1,024 KB"; carry it into the next unit instead.
  if (unit > 0 && unit < BYTE_UNITS.length - 1 && Math.round(value) >= 1024) {
    value /= 1024;
    unit += 1;
  }
  const shown = unit === 0 || value >= 10 ? Math.round(value) : Math.round(value * 10) / 10;
  return `${oneDecimal(shown, locale)} ${BYTE_UNITS[unit]}`;
}

const _RELATIVE_STEPS: Array<[Intl.RelativeTimeFormatUnit, number]> = [
  ['year', 31536000],
  ['month', 2592000],
  ['week', 604800],
  ['day', 86400],
  ['hour', 3600],
  ['minute', 60],
];

const relativeFormats = perLocale((locale) => ({
  counts: new Intl.RelativeTimeFormat(locale, { numeric: 'auto', style: 'narrow' }),
  phrases: new Intl.RelativeTimeFormat(locale, { numeric: 'auto', style: 'long' }),
}));

/**
 * Locale-aware relative time from `now` — `"5m ago"`, `"yesterday"`,
 * `"in 3d"`, `"next month"`, `"昨天"`. Signed, so future timestamps read as
 * future; sub-minute deltas collapse to the locale's "now" phrasing.
 *
 * A count is compact (`"in 3mo"`), but a phrase is spelled out: `numeric:
 * 'auto'` words a step of one as a phrase, and the narrow style would clip
 * its words to `"next mo."`.
 *
 * Missing and unparseable inputs return `''` rather than a plausible-looking
 * "now" — every call site renders this straight into the DOM, so a bad
 * timestamp has to read as absent, not as fresh.
 */
export function relativeTime(
  d: Date | number | string | null | undefined,
  locale: string,
  now: number,
): string {
  if (d === null || d === undefined || d === '') return '';
  const ms = new Date(d).getTime();
  if (Number.isNaN(ms)) return '';
  const { counts, phrases } = relativeFormats(locale);
  const seconds = (ms - now) / 1000;
  const abs = Math.abs(seconds);
  for (const [unit, unitSeconds] of _RELATIVE_STEPS) {
    if (abs < unitSeconds) continue;
    const n = Math.round(seconds / unitSeconds);
    const isCount = counts.formatToParts(n, unit).some((p) => p.type === 'integer');
    return (isCount ? counts : phrases).format(n, unit);
  }
  return counts.format(0, 'second');
}

const weekdayClockTime = createDateFormatter({ weekday: 'long', hour: 'numeric', minute: '2-digit' });
export const monthDay = createDateFormatter({ month: 'short', day: 'numeric' });
export const monthDayClockTime = createDateFormatter({ month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
export const fullMonthDayClockTime = createDateFormatter({ year: 'numeric', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
export const fullDateTime = createDateFormatter({ dateStyle: 'full', timeStyle: 'long' });

/** Midnight of the local day `ms` falls on, or of the one `days` after it: two
 *  times share a day when these match. By the calendar, since a day the clocks
 *  change on is 23 or 25 hours long. */
export function localDayStart(ms: number, days = 0): number {
  const d = new Date(ms);
  // Built at midnight: moving the date with its hour kept can land in an hour the clocks skip, a day out.
  return new Date(d.getFullYear(), d.getMonth(), d.getDate() + days).getTime();
}

const dayOfMonth = createDateFormatter({ day: 'numeric' });
const yearMonthDay = createDateFormatter({ year: 'numeric', month: 'short', day: 'numeric' });

/**
 * The two ends of a span of days, the second as short as the first leaves
 * it: "Nov 26" and "27" in one month, "Nov 30" and "Dec 2" across months,
 * with years across years. Null when both fall on one local day. The caller
 * joins them in its own words ("{{from}} to {{to}}").
 */
export function dayRangeEnds(fromMs: number, toMs: number, locale: string): { from: string; to: string } | null {
  if (localDayStart(fromMs) === localDayStart(toMs)) return null;
  const a = new Date(fromMs);
  const b = new Date(toMs);
  if (a.getFullYear() !== b.getFullYear()) return { from: yearMonthDay(a, locale), to: yearMonthDay(b, locale) };
  if (a.getMonth() !== b.getMonth()) return { from: shortMonthDay(a, locale), to: shortMonthDay(b, locale) };
  return { from: shortMonthDay(a, locale), to: dayOfMonth(b, locale) };
}

/** A chat message's time against `now`: the clock alone today ("8:43 PM"),
 *  the weekday within the week ("Tuesday 2:28 PM"), the date before that
 *  ("Oct 14, 2:28 PM"), with the year only when it isn't this one. */
export function chatTime(ms: number, locale: string, now: number): string {
  // Rounded: a day across a DST change is 23 or 25 hours.
  const days = Math.round((localDayStart(now) - localDayStart(ms)) / 86_400_000);
  if (days === 0) return clockTime(ms, locale);
  if (days > 0 && days < 7) return weekdayClockTime(ms, locale);
  return new Date(ms).getFullYear() === new Date(now).getFullYear()
    ? monthDayClockTime(ms, locale)
    : fullMonthDayClockTime(ms, locale);
}

/** A time against `now` as briefly as it reads: the clock alone today
 *  ("3:12 PM"), the date this year ("Nov 29"), the full date before that. */
export function clockOrDate(ms: number, locale: string, now: number): string {
  if (localDayStart(ms) === localDayStart(now)) return clockTime(ms, locale);
  return new Date(ms).getFullYear() === new Date(now).getFullYear() ? shortMonthDay(ms, locale) : mediumDate(ms, locale);
}

const usdWhole = createFormatter({ style: 'currency', currency: 'USD', maximumFractionDigits: 0 });
const usdCents = createFormatter({ style: 'currency', currency: 'USD', minimumFractionDigits: 2, maximumFractionDigits: 2 });

const usdSmall = new Map<number, (n: number, locale: string) => string>();

/** A list price in USD per 1M tokens: whole dollars where it has no cents
 *  ("$2"), cents where it has them or is under a dollar ("$0.30", "$1.25").
 *  Under a dime, cents would misstate it ("$0.075" as "$0.08") or zero it, so
 *  it takes up to three decimals and always one significant digit. */
export function formatTokenPrice(value: number, locale: string): string {
  if (value > 0 && value < 0.1) {
    const digits = Math.min(20, Math.max(3, Math.ceil(-Math.log10(value))));
    let format = usdSmall.get(digits);
    if (!format) {
      format = createFormatter({ style: 'currency', currency: 'USD', minimumFractionDigits: 2, maximumFractionDigits: digits });
      usdSmall.set(digits, format);
    }
    return format(value, locale);
  }
  return (value < 1 || !Number.isInteger(value) ? usdCents : usdWhole)(value, locale);
}

const twoDecimals = createFormatter({ maximumFractionDigits: 2 });

/** A spend in USD, in cents. Under a cent it reads "<$0.01" rather than a
 *  zero, which would say the work was free. */
export function formatSpendUsd(value: number, locale: string): string {
  if (value > 0 && value < 0.01) return `<${usdCents(0.01, locale)}`;
  return usdCents(value, locale);
}

/** A count of credits: decimals only while they are a visible share of it,
 *  compact once the digits stop being read one by one. Under a hundredth it
 *  reads "<0.01" rather than a zero, as a spend does. */
export function formatCredits(value: number, locale: string): string {
  if (value >= 10_000) return compactNumber(value, locale);
  if (value >= 10) return integer(value, locale);
  if (value > 0 && value < 0.01) return `<${twoDecimals(0.01, locale)}`;
  return twoDecimals(value, locale);
}
