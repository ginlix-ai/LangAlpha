/**
 * How a price or an order wakeup reads: its condition, how far a price is
 * from going off, how an order ended. The Status panel, the tray's chip and
 * the transcript compose their lines from these, so the three say one wakeup
 * the same way. Pure: the caller hands in `t` and the locale.
 */
import type { TFunction } from 'i18next';
import { createFormatter } from '@/lib/format';
import type { Wakeup } from '@/types/wakeups';
import type { WakeupOrder, WakeupPrice } from './types';

// A level as the agent set it (205, 190.5), a traded price with its cents
// (205.12), and a move with its sign (+3%, -2.5%).
const levelFormat = createFormatter({ maximumFractionDigits: 4 });
export const priceFormat = createFormatter({ minimumFractionDigits: 2, maximumFractionDigits: 4 });
const moveFormat = createFormatter({ style: 'percent', signDisplay: 'always', maximumFractionDigits: 2 });
const qtyFormat = createFormatter({ maximumFractionDigits: 6 });

const currencyFormats = new Map<string, (n: number, locale: string) => string>();
/** A price in the order's own currency, plain when none is named or the code
 *  is not one Intl knows. */
function orderPrice(n: number, currency: string | null | undefined, locale: string): string {
  if (!currency) return priceFormat(n, locale);
  let format = currencyFormats.get(currency);
  if (!format) {
    try {
      format = createFormatter({ style: 'currency', currency, minimumFractionDigits: 2, maximumFractionDigits: 4 });
      format(1, 'en-US');
    } catch {
      format = priceFormat;
    }
    currencyFormats.set(currency, format);
  }
  return format(n, locale);
}

/** The compact condition: `≥ 205`, `≤ 190.5`, `+3%`, `-3%`. */
export function conditionLabel(kind: WakeupPrice['kind'], value: number, locale: string): string {
  switch (kind) {
    case 'above':
      return `≥ ${levelFormat(value, locale)}`;
    case 'below':
      return `≤ ${levelFormat(value, locale)}`;
    case 'pct_up':
      return moveFormat(value / 100, locale);
    case 'pct_down':
      return moveFormat(-value / 100, locale);
    default:
      return kind satisfies never;
  }
}

/** Whether the condition is a move, which names the level it works out to. */
export function isMove(price: Pick<WakeupPrice, 'kind'>): boolean {
  return price.kind === 'pct_up' || price.kind === 'pct_down';
}

/** Where a price wakeup stands against the price it is read at. */
export interface PriceDistance {
  /** The price it is read at. */
  last: number;
  /** The price that sets it off. */
  target: number;
  /** How far the price still has to move, as a share of it; 0 once there. */
  away: number;
  /** The way covered from the price it was set at, 0 to 1; null when that price is unknown. */
  progress: number | null;
}

/**
 * How far a price wakeup is from going off: against `live`, the price the
 * chat streams, else the monitor's own last reading, and the level it fires
 * at, which for a move rolls with the close it measures from. Null until a
 * price and a level are known.
 */
export function priceDistance(
  price: Pick<WakeupPrice, 'kind' | 'armed_price' | 'last' | 'level'>,
  live: number | null = null,
): PriceDistance | null {
  const last = live ?? price.last;
  const target = price.level;
  if (last == null || !(last > 0) || target == null) return null;
  const rising = price.kind === 'above' || price.kind === 'pct_up';
  const away = Math.max(0, (rising ? target - last : last - target) / last);
  const from = price.armed_price;
  const progress = from != null && from !== target
    ? Math.min(1, Math.max(0, (last - from) / (target - from)))
    : null;
  return { last, target, away, progress };
}

/** The price an armed price wakeup waits on, or null for any other wakeup. */
export function armedPrice(w: Pick<Wakeup, 'kind' | 'state' | 'price'>): WakeupPrice | null {
  return w.kind === 'price' && w.state === 'armed' && w.price ? w.price : null;
}

const awayFormat = createFormatter({ style: 'percent', minimumFractionDigits: 1, maximumFractionDigits: 1 });
// A worked-out level and a last trade, to the cent.
const centsFormat = createFormatter({ minimumFractionDigits: 2, maximumFractionDigits: 2 });

/** How far a price wakeup is from going off, for the line under its name. */
export function distanceLabel(distance: PriceDistance, showTarget: boolean, t: TFunction, locale: string): string {
  const values = {
    price: centsFormat(distance.last, locale),
    target: centsFormat(distance.target, locale),
    away: awayFormat(distance.away, locale),
  };
  if (distance.away === 0) return t('chatView:chat.wakeups.distanceReached', values);
  return showTarget ? t('chatView:chat.wakeups.distanceToTarget', values) : t('chatView:chat.wakeups.distance', values);
}

/** The chip's few words on the same distance. */
export function awayLabel(distance: PriceDistance, t: TFunction, locale: string): string {
  return t('chatView:chat.wakeups.away', { away: awayPercent(distance, locale) });
}

/** The distance alone, `17.9%`, for a tray chip with room for nothing else. */
export function awayPercent(distance: PriceDistance, locale: string): string {
  return awayFormat(distance.away, locale);
}

/** A price condition in full: a move says what it is measured from. */
export function priceConditionLabel(
  price: Pick<WakeupPrice, 'kind' | 'value' | 'pct_from' | 'armed_price'>,
  t: TFunction,
  locale: string,
): string {
  const condition = conditionLabel(price.kind, price.value, locale);
  if (price.kind === 'above' || price.kind === 'below') return condition;
  if (price.pct_from === 'now') {
    return price.armed_price !== null
      ? t('chatView:chat.marketWatch.pctFromPrice', { move: condition, price: priceFormat(price.armed_price, locale) })
      : t('chatView:chat.marketWatch.pctFromSet', { move: condition });
  }
  return t('chatView:chat.marketWatch.pctFromClose', { move: condition });
}

/** An order's ending in words, for a row or a chat line. */
export function orderOutcomeLabel(order: WakeupOrder, t: TFunction, locale: string): string | null {
  const name = order.summary;
  const filled = order.filled_qty ?? 0;
  const qty = order.qty ?? 0;
  const quantities = { order: name, filled: qtyFormat(filled, locale), qty: qtyFormat(qty, locale) };
  switch (order.outcome) {
    case 'filled':
      return order.avg_fill_price != null
        ? t('chatView:chat.wakeups.orderFilled', { order: name, price: orderPrice(order.avg_fill_price, order.currency, locale) })
        : t('chatView:chat.wakeups.orderFilledWithoutPrice', { order: name });
    case 'partial':
      return t('chatView:chat.wakeups.orderPartial', quantities);
    case 'partial_cancelled':
      return t('chatView:chat.wakeups.orderPartialCancelled', quantities);
    case 'cancelled':
      return t('chatView:chat.wakeups.orderCancelled', { order: name });
    case 'rejected':
      return t('chatView:chat.wakeups.orderRejected', { order: name });
    case 'failed':
      return t('chatView:chat.wakeups.orderFailed', { order: name });
    case 'partial_expired':
      return t('chatView:chat.wakeups.orderPartialExpired', quantities);
    case 'expired':
      return t('chatView:chat.wakeups.orderExpired', { order: name });
    case 'confirmed':
      return t('chatView:chat.wakeups.orderConfirmed', { order: name });
    case 'handed_off':
      return t('chatView:chat.wakeups.orderHandedOff', { order: name });
    default:
      return null;
  }
}
