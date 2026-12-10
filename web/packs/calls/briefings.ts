/**
 * Briefings & Alerts as automations: a few fields a person fills in, turned
 * into the cron and the instruction an automation runs. The instruction is
 * the agent's protocol and stays English; it names the language to write in.
 */

/** The key under an automation's `metadata` that marks it as a briefing. */
export const BRIEFING_TAG = 'calls_briefing';

export type BriefingKind = 'morning' | 'earnings_recap' | 'week_ahead' | 'alert';
export type Cadence = 'weekdays' | 'daily' | 'weekly';

export interface BriefingSpec {
  kind: BriefingKind;
  tickers: string[];
  /** Free text: themes, sectors, competitors, what to watch for. */
  topics: string;
  cadence: Cadence;
  /** `HH:MM`, in `timezone`. */
  time: string;
  /** 0 = Sunday … 6 = Saturday; read only when `cadence` is weekly. */
  weekday: number;
  /** A language code as the language picker offers it, or 'auto'. */
  language: string;
  /** An alert speaks only when something material happened. */
  quiet: boolean;
}

export const KIND_DEFAULTS: Record<BriefingKind, Pick<BriefingSpec, 'cadence' | 'time' | 'weekday' | 'quiet'>> = {
  morning: { cadence: 'weekdays', time: '07:30', weekday: 1, quiet: false },
  earnings_recap: { cadence: 'weekdays', time: '18:00', weekday: 1, quiet: true },
  week_ahead: { cadence: 'weekly', time: '18:00', weekday: 0, quiet: false },
  alert: { cadence: 'daily', time: '12:00', weekday: 1, quiet: true },
};

export function cronOf(spec: Pick<BriefingSpec, 'cadence' | 'time' | 'weekday'>): string {
  const [h, m] = spec.time.split(':').map((part) => Number.parseInt(part, 10));
  const hour = Number.isFinite(h) ? Math.min(Math.max(h, 0), 23) : 7;
  const minute = Number.isFinite(m) ? Math.min(Math.max(m, 0), 59) : 0;
  const days = spec.cadence === 'weekdays' ? '1-5' : spec.cadence === 'weekly' ? String(spec.weekday) : '*';
  return `${minute} ${hour} * * ${days}`;
}

const SCOPE = (spec: BriefingSpec) =>
  [
    spec.tickers.length > 0 ? `Tickers: ${spec.tickers.join(', ')}.` : 'Tickers: the ones the user tracks on the call calendar (see CallCalendar).',
    spec.topics.trim() ? `Topics to cover: ${spec.topics.trim()}` : '',
  ]
    .filter(Boolean)
    .join('\n');

const BODIES: Record<BriefingKind, string> = {
  morning:
    'Write a pre-market briefing. For each ticker: overnight and pre-market price move, material news since the last close, ' +
    'analyst actions, and anything scheduled today. Then list today\'s calls from CallCalendar. Lead with what needs attention.',
  earnings_recap:
    'Check CallCalendar for earnings reported today by these tickers. For each one that reported, give results versus ' +
    'estimates, guidance changes, the stock\'s reaction and the two or three points from the call that matter most.',
  week_ahead:
    'Preview the coming week: earnings dates for these tickers and their consensus estimates, the user\'s booked calls ' +
    'from CallCalendar, and macro releases that could move them. End with what to prepare before each call.',
  alert:
    'Scan for material developments on these tickers and topics since the last run: guidance changes, M&A, management ' +
    'changes, regulatory actions, large price moves, or anything matching the topics.',
};

/** The instruction names the language in English, whatever the app's own is. */
const LANGUAGE_NAMES: Record<string, string> = {
  en: 'English',
  zh: 'Simplified Chinese',
  'zh-TW': 'Traditional Chinese',
  ja: 'Japanese',
  ko: 'Korean',
  vi: 'Vietnamese',
  fr: 'French',
  de: 'German',
  es: 'Spanish',
};

export function instructionOf(spec: BriefingSpec): string {
  const language = LANGUAGE_NAMES[spec.language] ?? "the user's usual language";
  const quiet = spec.quiet
    ? 'If nothing material happened, reply with one line saying so and nothing else.'
    : 'Keep it under one screen, in short sections with bullets.';
  return [BODIES[spec.kind], SCOPE(spec), `Write in ${language}. Cite sources with links. ${quiet}`].join('\n\n');
}
