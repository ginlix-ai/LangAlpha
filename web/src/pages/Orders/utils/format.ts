import type { TFunction } from 'i18next';
import { HIDDEN, money, orderAmount, orderCurrency } from '@/components/orders/format';
import { instrumentLabel } from '@/components/orders/instrument';
import { ORDER_SIDE_KEY, ORDER_TYPE_KEY } from '@/components/orders/labels';
import { createDateFormatter, localDayStart, mediumDate, weekdayMonthDay } from '@/lib/format';
import type { OrderAmendment, OrderAttempt, OrderSummary } from '@/pages/ChatAgent/utils/api';
import { AMENDMENT_KEY, AMENDS, ORDER_ACTION_KEY } from './labels';
import { tradeOf } from './trade';

interface Reading {
  hidden: boolean;
  locale: string;
}

/** A US listing by its symbol alone: the venue is what a reader assumes. */
function tradeInstrument(order: OrderSummary | null): string {
  const instrument = order?.instrument;
  if (instrument?.kind === 'equity' && instrument.venue === 'US') return instrument.symbol;
  return instrumentLabel(instrument);
}

/**
 * The trade as a person would say it: "Buy 40 NVDA", and a call about one as
 * that call: "Cancel: Buy 40 NVDA". One with no side (an exercise) leads with
 * what was done, and a call about an order nobody can name falls back to the
 * id it carries.
 */
export function orderTitle(t: TFunction, attempt: OrderAttempt, opts: Reading): string {
  const trade = tradeOf(attempt);
  const action = attempt.action ? t(ORDER_ACTION_KEY[attempt.action] ?? attempt.action) : '';
  const instrument = tradeInstrument(trade);
  if (!instrument) return [action, trade?.target_ref].filter(Boolean).join(' ') || t('orders:detail.title');
  const amends = !!attempt.action && AMENDS.has(attempt.action);
  const side = trade?.side ? t(ORDER_SIDE_KEY[trade.side] ?? trade.side) : amends ? '' : action;
  const words = [side, orderSize(trade, opts), instrument].filter(Boolean).join(' ');
  return amends ? t('orders:amendTitle', { action, trade: words }) : words;
}

/** The type with its price: "Limit $182.50", or the stop where that is the only one. */
export function orderTerms(t: TFunction, order: OrderSummary | null, opts: Reading): string {
  const type = order?.order_type ? t(ORDER_TYPE_KEY[order.order_type] ?? order.order_type) : '';
  const price = orderLimitPrice(order, opts) || orderStopPrice(order, opts);
  return [type, price].filter(Boolean).join(' ');
}

/** What was asked of an order since: "Change to 12 at $175.00 sent". Its price is
 *  in the order's currency, which the call does not name. */
export function amendmentText(t: TFunction, order: OrderAttempt, amendment: OrderAmendment, opts: Reading): string {
  const key = AMENDMENT_KEY[amendment.action];
  if (!key) return '';
  const asked = { ...amendment.order, currency: amendment.order?.currency ?? order.order?.currency };
  const qty = orderSize(asked, opts);
  const limit = orderLimitPrice(asked, opts);
  const stop = orderStopPrice(asked, opts);
  const price = limit && stop ? `${limit} (${t('orders:stopAt', { price: stop })})` : limit || stop;
  return t(key, { terms: qty && price ? t('orders:amendment.terms', { qty, price }) : qty || price });
}

/** The heading a day's orders sit under. */
export function orderDayLabel(t: TFunction, start: number | null, now: number, locale: string): string {
  if (start === null) return t('orders:undated');
  const today = localDayStart(now);
  if (start === today) return t('orders:today');
  // Midnight less an hour is yesterday whatever the clocks did.
  if (start === localDayStart(today - 3_600_000)) return t('orders:yesterday');
  return new Date(start).getFullYear() === new Date(now).getFullYear()
    ? weekdayMonthDay(start, locale)
    : mediumDate(start, locale);
}

/** A stored decimal without the zeros its column pads it with. */
export function plainQuantity(value: string): string {
  return /^-?\d+\.\d+$/.test(value) ? value.replace(/\.?0+$/, '') : value;
}

/**
 * The size of an order: a share count, or the dollar amount for a broker that
 * takes one instead. Exactly one of the two is ever set.
 */
export function orderSize(
  order: OrderSummary | null | undefined,
  opts: { hidden: boolean; locale: string },
): string {
  if (!order) return '';
  if (opts.hidden && (order.qty != null || order.notional != null)) return HIDDEN;
  if (order.qty != null) return plainQuantity(order.qty);
  if (order.notional?.amount != null) {
    return money(order.notional.amount, order.notional.currency, opts.locale);
  }
  return '';
}

/**
 * The limit and the stop are read apart because a stop-limit order carries
 * both and they answer different questions: the stop is the price that
 * triggers it, the limit the worst it may then fill at. Empty when the order
 * carries none, the same contract `orderSize` and `orderAmount` keep.
 */
export function orderLimitPrice(
  order: OrderSummary | null | undefined,
  opts: { hidden: boolean; locale: string },
): string {
  if (!order) return '';
  return orderAmount(order.limit_price, orderCurrency(order), opts);
}

export function orderStopPrice(
  order: OrderSummary | null | undefined,
  opts: { hidden: boolean; locale: string },
): string {
  if (!order) return '';
  return orderAmount(order.stop_price, orderCurrency(order), opts);
}

const orderDate = createDateFormatter({
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
});

/** The moment in the viewer's locale, or the empty string when there is none. */
export function formatOrderTime(value: string | null | undefined, locale: string): string {
  if (!value) return '';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '';
  return orderDate(date, locale);
}
