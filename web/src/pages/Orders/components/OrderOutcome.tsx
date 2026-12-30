import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { orderAmount, orderCurrency } from '@/components/orders/format';
import { orderFailureText } from '@/components/orders/failure';
import { OrderActionLink } from '@/components/orders/OrderActionLink';
import { orderStatusTone, type OrderStatusTone } from '@/components/orders/OrderStatusPill';
import { clockOrDate } from '@/lib/format';
import { orderStatusLabel, orderStatusShortLabel, vendorNamedEnd } from '@/components/orders/status';
import { buttonSlot } from '@/components/ui/button-class';
import { fillFigure, isOrderLive, isOrderOpen, type OrderAttempt } from '@/pages/ChatAgent/utils/api';
import { plainQuantity } from '../utils/format';
import { threadPath } from '@/pages/ChatAgent/utils/chatRoutes';
import { orderThreadState } from '@/packs/finance/orderThread';
import { tradeOf } from '../utils/trade';

const TONE: Record<OrderStatusTone, string | undefined> = {
  muted: undefined,
  warning: 'var(--color-warning)',
  profit: 'var(--color-profit)',
  loss: 'var(--color-loss)',
};

/** The reason without the prefix the gate writes for the agent, which the verdict beside it already says. */
function failureText(t: TFunction, attempt: OrderAttempt): string {
  return orderFailureText(t, attempt).replace(/^Refused:\s*/, '');
}

/**
 * How an order stands, at the end of its row: the one thing it waits on the
 * user for, else the verdict with the figure or the reason behind it.
 */
export function OrderOutcome({
  order,
  vendorLabel,
  hidden,
  locale,
  now,
}: {
  order: OrderAttempt;
  vendorLabel: string;
  hidden: boolean;
  locale: string;
  now: number;
}) {
  const { t } = useTranslation();

  if (order.status === 'proposed' && order.thread_id) {
    return (
      <Link
        to={threadPath(order.thread_id)}
        state={orderThreadState(order)}
        {...buttonSlot('default')}
        className="order-act tap-target"
        data-testid="order-review"
      >
        {t('orders:review')}
      </Link>
    );
  }
  const trade = tradeOf(order);
  const named = vendorNamedEnd(order.unlisted_at);
  const sentence = orderStatusLabel(order.status, order.mode, vendorLabel, named);
  const filled = fillFigure(order.filled_qty);
  // Asked for another size, it fills against one nobody here can be sure of.
  const resized = order.amendments?.some((a) => a.order?.qty != null && Number(a.order.qty) !== Number(trade?.qty));
  const total = resized ? null : trade?.qty;
  // Part of it traded, whether or not the rest still can.
  const part = !!filled && order.status !== 'filled';
  const quantity = !part
    ? ''
    : hidden
      ? t(orderStatusShortLabel('partially_filled'))
      : total
        ? t('orders:filledOf', { filled: plainQuantity(filled), total: plainQuantity(total) })
        : t('orders:filledQty', { filled: plainQuantity(filled) });
  const live = isOrderLive(order);
  const stale = !!order.stale_reason;
  const progress =
    live && !stale && part && !hidden && total && order.status === 'partially_filled' && Number(total) > 0
      ? Math.min(100, (Number(filled) / Number(total)) * 100)
      : null;
  const price = orderAmount(fillFigure(order.avg_fill_price), trade && orderCurrency(trade), { hidden, locale });
  // The size in the title is the one first asked for, so another is said.
  const size = filled && !hidden && Number(filled) !== Number(trade?.qty) ? plainQuantity(filled) : '';
  const fill = size
    ? price ? t('orders:detail.filledAt', { qty: size, price }) : t('orders:filledQty', { filled: size })
    : price && t('orders:at', { price });
  const stood = Date.parse(order.updated_at ?? '');
  // An open status nothing reads any more, or nothing can, is a dated one.
  const asOf = (stale || (!live && isOrderOpen(order.status))) && !Number.isNaN(stood)
    ? t(stale ? 'orders:lastUpdated' : 'orders:asOf', { time: clockOrDate(stood, locale, now) })
    : '';
  const sub = (text: string) => <span className="order-sub" title={text}>{text}</span>;
  if (order.action_url && isOrderOpen(order.status)) {
    return (
      <>
        <OrderActionLink href={order.action_url} vendorLabel={vendorLabel} status={order.status} />
        {stale && asOf && sub(asOf)}
      </>
    );
  }
  const detail = order.status === 'filled' ? fill : asOf || quantity || failureText(t, order);
  return (
    <>
      <span
        className="order-verdict"
        style={{ color: TONE[orderStatusTone(order.status)] }}
        title={t(sentence.key, sentence.params)}
        data-testid={`order-status-${order.status}`}
      >
        {order.status === 'partially_filled' && quantity
          ? quantity
          : t(orderStatusShortLabel(order.status, order.mode, named))}
      </span>
      {progress !== null ? (
        <span className="order-progress" aria-hidden="true">
          <span style={{ width: `${progress}%` }} />
        </span>
      ) : detail ? sub(detail) : null}
    </>
  );
}
