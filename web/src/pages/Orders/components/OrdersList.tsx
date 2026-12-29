import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { instrumentLabel, instrumentLogoSymbol } from '@/components/orders/instrument';
import { OrderModeBadge } from '@/components/orders/OrderModeBadge';
import { TickerLogo } from '@/components/TickerLogo';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { clockOrDate, clockTime } from '@/lib/format';
import { tickerInitial } from '@/lib/tickerLogo';
import { cn } from '@/lib/utils';
import { useDirectToolVendorLabel } from '@/pages/ChatAgent/components/mcp/useDirectToolVendor';
import { isOrderLive, type OrderAttempt } from '@/pages/ChatAgent/utils/api';
import { accountLabel } from '../utils/account';
import { amendmentText, formatOrderTime, orderDayLabel, orderStopPrice, orderTerms, orderTitle } from '../utils/format';
import { groupOrders } from '../utils/rows';
import { tradeOf } from '../utils/trade';
import { OrderOutcome } from './OrderOutcome';
import { DisconnectedNotice } from './StaleNotice';

function OrderRow({
  order,
  hidden,
  now,
  onOpen,
}: {
  order: OrderAttempt;
  hidden: boolean;
  now: number;
  onOpen: (attemptId: string) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const vendorLabel = useDirectToolVendorLabel(order.vendor);
  const opts = { hidden, locale };
  const trade = tradeOf(order);
  const logo = instrumentLogoSymbol(trade?.instrument);
  const open = isOrderLive(order);
  // The first price is the limit where there is one, so a stop-limit's
  // trigger is said beside it: the row is the only place most are read.
  const stop = trade?.limit_price ? orderStopPrice(trade, opts) : '';
  // A cancellation has no terms of its own: the price is the order's it ends.
  const terms = order.action === 'cancel' || order.action === 'unstage' ? '' : orderTerms(t, trade, opts);
  // The last thing asked of it. A cancel only while it is unanswered: after,
  // the verdict says how it went.
  const amendment = order.amendments?.findLast((a) => open || a.action === 'replace');
  const created = Date.parse(order.created_at ?? '');

  return (
    <li
      className={cn('order-row', !open && order.status !== 'filled' && order.status !== 'handed_off' && 'is-void')}
      data-testid={`order-row-${order.attempt_id}`}
    >
      {logo ? (
        <TickerLogo symbol={logo} className="order-logo" />
      ) : (
        <span className="ticker-logo order-logo" data-letter={tickerInitial(instrumentLabel(trade?.instrument))} aria-hidden="true" />
      )}
      <div className="order-main">
        <div className="order-title">
          {/* Its hit area is the row's; a link at the row's end sits above it. */}
          <button type="button" className="order-open" onClick={() => onOpen(order.attempt_id)}>
            {orderTitle(t, order, opts)}
          </button>
          {/* Live is what an order is taken for, so only the others say so. */}
          {order.mode && order.mode !== 'live' && <OrderModeBadge mode={order.mode} />}
        </div>
        <div className="order-sub">
          {[order.action === 'watch' && t('orders:watched'), terms, stop && t('orders:stopAt', { price: stop }), amendment && amendmentText(t, order, amendment, opts), accountLabel(order, vendorLabel)]
            .filter(Boolean)
            .join(' · ')}
        </div>
      </div>
      <div className="order-outcome">
        <OrderOutcome order={order} vendorLabel={vendorLabel} hidden={hidden} locale={locale} now={now} />
      </div>
      <time className="order-time" dateTime={order.created_at ?? undefined} title={formatOrderTime(order.created_at, locale)}>
        {Number.isNaN(created) ? '' : open ? clockOrDate(created, locale, now) : clockTime(created, locale)}
      </time>
    </li>
  );
}

function Group({ title, count, children }: { title: string; count?: number; children: React.ReactNode }) {
  const id = useId();
  return (
    <section className="order-group" aria-labelledby={id}>
      <h2 id={id} className="order-group-title">
        {title}
        {count !== undefined && <span>{count}</span>}
      </h2>
      <ul>{children}</ul>
    </section>
  );
}

/**
 * The user's orders as sentences, one per attempt: what was traded, on what
 * terms and where, and at the end how it stands. The ones that can still move
 * come first whatever their age; the rest sit under the day they were
 * proposed on.
 */
export function OrdersList({
  orders,
  hasMore,
  valuesHidden,
  onOpen,
}: {
  orders: readonly OrderAttempt[];
  /** Whether the server has rows past these. */
  hasMore: boolean;
  valuesHidden: boolean;
  onOpen: (attemptId: string) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { open, days } = groupOrders(orders);
  const disconnected = [...new Set(open.filter((o) => o.stale_reason === 'disconnected').map((o) => o.vendor))];
  const row = (order: OrderAttempt) => (
    <OrderRow key={order.attempt_id} order={order} hidden={valuesHidden} now={now} onOpen={onOpen} />
  );
  return (
    <div>
      {disconnected.map((vendor) => (
        <DisconnectedNotice key={vendor} vendor={vendor} />
      ))}
      {/* The open ones come first, so they are all here once anything else is. */}
      {open.length > 0 && (
        <Group title={t('orders:openOrders')} count={days.length > 0 || !hasMore ? open.length : undefined}>
          {open.map(row)}
        </Group>
      )}
      {days.map((day) => (
        <Group key={day.start ?? 'undated'} title={orderDayLabel(t, day.start, now, locale)}>
          {day.orders.map(row)}
        </Group>
      ))}
    </div>
  );
}
