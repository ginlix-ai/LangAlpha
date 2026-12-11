/**
 * What the chart's session styling shows, as data: the last-value line's
 * colour and title, and the dashed official-close line's price. `MarketChart`
 * only applies it to the series.
 */
import type { ExtendedHoursType, MarketSession, PriceMark } from '@/lib/bars/marketSession';
import { sessionFields } from '@/lib/quotes/quoteAdapters';
import { splitSession } from '@/packs/finance/quotes/sessionSplit';
import type { SnapshotData } from '@/types/market';
import { CLOSE_LINE_COLOR, EXT_COLOR_OVERNIGHT, EXT_COLOR_POST, EXT_COLOR_PRE } from './chartConstants';

/** Each extended session's last-value line: its hue while the tape is live, and which tape ended there once it is settled. */
const SESSION_LINE: Record<ExtendedHoursType, { color: string; liveTitle: string; settledTitle: string }> = {
  pre: { color: EXT_COLOR_PRE, liveTitle: 'Pre', settledTitle: 'PM Close' },
  post: { color: EXT_COLOR_POST, liveTitle: 'After', settledTitle: 'AH Close' },
  overnight: { color: EXT_COLOR_OVERNIGHT, liveTitle: 'Overnight', settledTitle: 'ON Close' },
};

/**
 * The series' default last-value styling. lightweight-charts' applyOptions
 * merge SKIPS undefined values, so the reset must pass '', priceLineColor's
 * true default, which falls back to the last-bar color. Passing undefined
 * leaves the previous color stuck (a grey "Close" pill surviving a symbol
 * switch).
 */
export const PRICE_LINE_RESET = { priceLineColor: '', title: '' } as const;

export interface SessionPresentation {
  /** Series options for the last-value line. */
  line: { priceLineColor: string; title: string };
  /** The dashed official-close line's price, or null for none. */
  closePrice: number | null;
  /** Equal for two presentations that draw the same, so a repeat apply is skipped. */
  signature: string;
}

/** A price mark as a stable string. */
export function priceMarkKey(mark: PriceMark): string {
  return mark ? `${mark.session ?? 'regular'}:${mark.settled ? 'settled' : 'live'}` : 'none';
}

/**
 * The presentation of a derived session. A settled extended head bar is NOT
 * the official close: its line says which tape ended there, and the reference
 * line carries the real close. That line shows while the head bar is
 * after-hours or overnight, at the close the session split leads with (the
 * regular close after hours; overnight, by the phase or the head bar, the
 * last official close). Pre-market shows none: the "Prev Close" annotation
 * already marks the same value.
 */
export function sessionPresentation(
  session: Pick<MarketSession, 'priceMark' | 'showRegularCloseLine'>,
  phase: string | null,
  snap: SnapshotData | null | undefined,
): SessionPresentation {
  const mark = session.priceMark;
  const look = mark?.session ? SESSION_LINE[mark.session] : null;
  const line = mark?.settled ? { priceLineColor: CLOSE_LINE_COLOR, title: look?.settledTitle ?? 'Close' }
    : look ? { priceLineColor: look.color, title: look.liveTitle }
      : PRICE_LINE_RESET;
  const overnight = phase === 'overnight' || mark?.session === 'overnight';
  const closePrice = session.showRegularCloseLine && snap
    ? (splitSession(sessionFields(snap), overnight ? 'overnight' : 'post').headline?.price ?? null)
    : null;
  return { line, closePrice, signature: `${priceMarkKey(mark)}|${closePrice ?? ''}` };
}
