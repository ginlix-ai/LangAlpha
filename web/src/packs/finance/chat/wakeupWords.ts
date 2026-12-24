/**
 * How the transcript words the wakeup kinds the market adds: a price
 * crossing a level or moving, and an order filling or ending. A price's row
 * reads as a price alert always has.
 */
import type { TFunction } from 'i18next';
import { isIndexListing } from '@/lib/bars/exchanges';
import { epochMs } from '@/lib/elapsed';
import { clockTime } from '@/lib/format';
import { conditionLabel, orderOutcomeLabel, priceFormat } from '../wakeups/words';
import type { WakeupArrival } from '@/types/chat';
import type { WakeNotice } from '@/types/wakeups';

/** What happened to an order, else the order itself, else the notice's own
 *  name: a notice may arrive without its order. */
export function orderText(notice: WakeNotice, t: TFunction, locale: string): string {
  const order = notice.order;
  if (!order) return notice.label ?? notice.short_id;
  return orderOutcomeLabel(order, t, locale) ?? t('chatView:chat.wakeups.labelOrder', { order: order.summary });
}

/** `205.12 at 1:05 PM`, or whichever half is known. */
function pricedAt(price: number | null, at: string | null, t: TFunction, locale: string): string {
  const ms = epochMs(at);
  const priced = price !== null ? priceFormat(price, locale) : null;
  if (priced && ms !== null) return t('chatView:chat.marketAlert.pricedAt', { price: priced, time: clockTime(ms, locale) });
  if (ms !== null) return t('chatView:chat.marketAlert.at', { time: clockTime(ms, locale) });
  return priced ?? '';
}

/** A price notice as a sentence, `NVDA crossed above 205.00 · 205.12 at
 *  1:05 PM`, or '' for one too old to name its condition. */
export function priceSentence(notice: WakeNotice, t: TFunction, locale: string): string {
  const price = notice.price;
  if (!price) return '';
  const { symbol, kind, value } = price;
  if (notice.notice === 'lapse') {
    const condition = conditionLabel(kind, value, locale);
    const ms = epochMs(price.expires_at);
    return ms !== null
      ? t('chatView:chat.marketAlert.expiring', { symbol, condition, time: clockTime(ms, locale) })
      : t('chatView:chat.marketAlert.expiringSoon', { symbol, condition });
  }
  let what: string;
  if (kind === 'above' || kind === 'below') {
    const level = priceFormat(value, locale);
    what = kind === 'above'
      ? t('chatView:chat.marketAlert.crossedAbove', { symbol, level })
      : t('chatView:chat.marketAlert.crossedBelow', { symbol, level });
  } else {
    const move = conditionLabel(kind, value, locale);
    what = price.pct_from === 'now'
      ? t('chatView:chat.marketAlert.movedFromSet', { symbol, move })
      : t('chatView:chat.marketAlert.movedFromClose', { symbol, move });
  }
  const detail = pricedAt(price.fired_price, notice.fired_at || null, t, locale);
  return detail ? `${what} · ${detail}` : what;
}

/**
 * Whether the row reads as a price alert, as one always has: every notice a
 * price's that names its condition, or a target's notice from before
 * wakeups, which reads as the generic alert even when it names nothing.
 */
export function isPriceArrival(arrival: WakeupArrival): boolean {
  if (arrival.legacy) return true;
  return arrival.notices.length > 0 && arrival.notices.every((n) => n.kind === 'price' && n.price);
}

/** The one listing a price alert is about, whose logo stands in for its bell:
 *  null for any other wakeup, a legacy notice that names nothing, several
 *  listings, or an index, which has no logo to show. */
export function priceAlertSymbol(arrival: WakeupArrival): string | null {
  if (arrival.legacy || !isPriceArrival(arrival)) return null;
  const symbols = new Set(arrival.notices.map((n) => n.price?.symbol));
  const [symbol] = symbols.size === 1 ? symbols : [];
  return symbol && !isIndexListing(symbol) ? symbol : null;
}

/** A price alert's row text. A notice that names no condition says nothing
 *  specific, so the row falls back to the generic label rather than to the
 *  model's text. */
export function priceAlertText(arrival: WakeupArrival, t: TFunction, locale: string): string {
  const text = arrival.notices.map((n) => priceSentence(n, t, locale)).filter(Boolean).join('; ');
  if (arrival.source === 'wake') {
    return text ? t('chatView:chat.marketAlert.woke', { alert: text }) : t('chatView:chat.marketAlert.wokeGeneric');
  }
  return text || t('chatView:chat.marketAlert.generic');
}
