import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { ListError, ListSkeleton } from '@/components/mcp/McpPrimitives';
import { orderFailureText } from '@/components/orders/failure';
import { orderPlanText } from '@/components/orders/plan';
import { HIDDEN, orderAmount, orderCurrency } from '@/components/orders/format';
import { instrumentLabel } from '@/components/orders/instrument';
import { ORDER_ASSET_CLASS_KEY, ORDER_SESSION_KEY, ORDER_TIME_IN_FORCE_KEY } from '@/components/orders/labels';
import { OrderActionLink } from '@/components/orders/OrderActionLink';
import { OrderModeBadge } from '@/components/orders/OrderModeBadge';
import { OrderStatusPill } from '@/components/orders/OrderStatusPill';
import { orderStatusLabel, orderStatusShortLabel, vendorNamedEnd } from '@/components/orders/status';
import { Disclosure } from '@/components/ui/Disclosure';
import { FoldArrow } from '@/components/ui/fold-arrow';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import { isDefinitiveOrderError, useOrder } from '@/hooks/useOrders';
import { useDirectToolVendorLabel } from '@/pages/ChatAgent/components/mcp/useDirectToolVendor';
import type { OrderRationale } from '@/types/orders';
import { fillFigure, isOrderLive, isOrderOpen, type OrderAttempt } from '@/pages/ChatAgent/utils/api';
import { DetailOverlay } from '@/pages/Plugins/components/DetailOverlay';
import { accountLabel } from '../utils/account';
import { amendmentText, formatOrderTime, orderStopPrice, orderTerms, orderTitle, plainQuantity } from '../utils/format';
import { StaleOrderNotice } from './StaleNotice';
import { threadPath } from '@/pages/ChatAgent/utils/chatRoutes';
import { orderThreadState } from '@/packs/finance/orderThread';
import { tradeOf } from '../utils/trade';
import { RationaleBlock } from '@/packs/finance/orderRationale/RationaleBlock';
import { hasRationale, rationaleWords } from '@/packs/finance/orderRationale/rationaleWords';
import { KeptFileRows } from '@/packs/finance/orderRationale/KeptFileList';
import { KeptFileHeader, KeptFileView } from '@/packs/finance/orderRationale/KeptFileView';
import { keptFileId, type KeptFile } from '@/packs/finance/orderRationale/keptFiles';

/** Label and value pairs, each left out where the record has nothing for it. */
function Facts({ rows, technical = false }: { rows: [label: string, value: ReactNode][]; technical?: boolean }) {
  const held = rows.filter(([, value]) => value);
  if (held.length === 0) return null;
  return (
    <dl className={technical ? 'order-facts is-technical' : 'order-facts'}>
      {held.map(([label, value]) => (
        <div key={label} className="contents">
          <dt>{label}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}

interface Step {
  label: string;
  at?: string | null;
  note?: string | null;
  /** The plan a change went out under, where what it rested on names another or none. */
  under?: string | null;
  /** What a change to the order rested on, its reason apart: the files kept
   *  with that call, and the plan it followed where its order followed another. */
  rested?: { id: string; rationale: OrderRationale } | null;
  /** Not reached yet: what the order is waiting on. */
  next?: boolean;
}

/** What happened to the order, in the order it happened, ending on what it waits for. */
function stepsOf(t: TFunction, order: OrderAttempt, vendorLabel: string, opts: { hidden: boolean; locale: string }): Step[] {
  const steps: Step[] = [
    { label: t(order.action === 'watch' ? 'orders:action.watch' : 'orders:detail.proposed'), at: order.created_at },
  ];
  if (order.status === 'proposed') {
    return [...steps, { label: t('orders:detail.waitingApproval'), next: true }];
  }
  if (order.status === 'rejected_by_user') {
    return [...steps, { label: t('orders:detail.declined'), at: order.decided_at, note: order.decision_message }];
  }
  // A refusal is the app's own answer and stamps the same time a person's
  // would, so only an order that went on says somebody approved it.
  if (order.approval_required && order.decided_at && order.status !== 'refused') {
    steps.push({ label: t('orders:detail.approved'), at: order.decided_at, note: order.decision_message });
  }
  // An approval spent on a call that never left the host is not one the broker
  // got, and which it was decides whether trying again risks a second order.
  if (order.dispatched_at) {
    steps.push({
      label: t('orders:detail.sent', { vendor: vendorLabel }),
      at: order.dispatched_at,
      note: order.approval_required || order.plan ? null : t('orders:detail.noApproval'),
    });
  }
  for (const amendment of order.amendments ?? []) {
    const label = amendmentText(t, order, amendment, opts);
    const rationale = amendment.rationale;
    if (!label) continue;
    const plan = rationale?.plan?.plan_id === order.rationale?.plan?.plan_id ? null : rationale?.plan;
    const rested = { files: rationale?.files ?? [], plan };
    steps.push({
      label,
      at: amendment.dispatched_at,
      note: rationale?.reason && rationaleWords(rationale.reason, { account: order.account_ref, hidden: opts.hidden }),
      under: amendment.plan && !amendment.plan.miss && amendment.plan.plan_id !== rationale?.plan?.plan_id
        ? orderPlanText(t, amendment.plan, opts)
        : null,
      rested: hasRationale(rested) ? { id: amendment.attempt_id, rationale: rested } : null,
    });
  }
  const named = vendorNamedEnd(order.unlisted_at);
  if (!isOrderOpen(order.status)) {
    return [...steps, { label: t(orderStatusShortLabel(order.status, order.mode, named)), at: order.completed_at }];
  }
  // Those words say it was sent, which the step above has said. A staged one
  // waits on the user instead, and its sentence says where.
  const waiting = order.dispatched_at && ['submitting', 'submitted'].includes(order.status) && order.mode !== 'staged';
  if (order.stale_reason && waiting) return steps;
  if (!isOrderLive(order) || order.stale_reason) {
    // A change can have been sent since the order was last heard of.
    const heard = Date.parse(order.updated_at ?? '');
    const later = steps.findIndex((step) => Date.parse(step.at ?? '') > heard);
    return steps.toSpliced(later < 0 ? steps.length : later, 0, {
      label: t(orderStatusShortLabel(order.status, order.mode, named)),
      at: order.updated_at,
    });
  }
  const { key, params } = orderStatusLabel(order.status, order.mode, vendorLabel, named);
  return [...steps, { label: waiting ? t('orders:detail.waitingBroker', { vendor: vendorLabel }) : t(key, params), next: true }];
}

/** What one call rested on. `id` is the call's own, which its files were kept under. */
function Rested({ id, rationale, order, hidden, onOpenFile }: {
  id: string;
  rationale: OrderRationale;
  order: OrderAttempt;
  hidden: boolean;
  onOpenFile: (kept: KeptFile) => void;
}) {
  return (
    <RationaleBlock
      rationale={rationale}
      account={order.account_ref}
      hidden={hidden}
      files={(files) => <KeptFileRows by={{ kind: 'order', id }} files={files} onOpen={onOpenFile} />}
    />
  );
}

function Steps({ order, vendorLabel, valuesHidden, onOpenFile }: BodyProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <ol className="order-steps" aria-label={t('orders:detail.timeline')}>
      {stepsOf(t, order, vendorLabel, { hidden: valuesHidden, locale }).map((step) => (
        <li key={`${step.label} ${step.at}`} className={step.next ? 'is-next' : undefined}>
          <div className="order-step">
            <span>{step.label}</span>
            {step.at && <time dateTime={step.at}>{formatOrderTime(step.at, locale)}</time>}
          </div>
          {step.note && <p className="order-step-note">{step.note}</p>}
          {step.under && <p className="order-step-note">{step.under}</p>}
          {step.rested && <div className="pt-1.5"><Rested {...step.rested} order={order} hidden={valuesHidden} onOpenFile={onOpenFile} /></div>}
        </li>
      ))}
    </ol>
  );
}

function Technical({ order }: { order: OrderAttempt }) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const id = useId();
  const trade = tradeOf(order);
  const assetClass = trade?.asset_class;
  return (
    <div>
      <button type="button" className="order-technical tap-target" aria-expanded={open} aria-controls={id} onClick={() => setOpen((v) => !v)}>
        <FoldArrow open={open} />
        {t('orders:detail.technical')}
      </button>
      <Disclosure open={open} id={id} className="pt-3">
        <Facts
          technical
          rows={[
            [t('orders:detail.instrument'), instrumentLabel(trade?.instrument)],
            [t('orders:detail.assetClass'), assetClass && t(ORDER_ASSET_CLASS_KEY[assetClass] ?? assetClass)],
            [t('orders:detail.tool'), order.tool],
            [
              t(
                order.vendor_order_id && order.vendor_order_id === order.route?.approval_id
                  ? 'orders:detail.approvalId'
                  : 'orders:detail.vendorOrderId',
              ),
              order.vendor_order_id,
            ],
            [t('orders:detail.target'), order.order?.target_ref],
            [t('orders:detail.parent'), order.parent_attempt_id],
            [t('orders:detail.attemptId'), order.attempt_id],
            [t('orders:detail.failureKind'), order.failure?.kind],
            [t('orders:detail.failureCode'), order.failure?.code],
            [t('orders:detail.failureMessage'), orderFailureText(t, order) !== order.failure?.message && order.failure?.message],
            ...Object.entries(order.route ?? {}).map(([key, value]): [string, ReactNode] => [
              t('orders:detail.route', { key }),
              String(value),
            ]),
          ]}
        />
      </Disclosure>
    </div>
  );
}

interface BodyProps {
  order: OrderAttempt;
  vendorLabel: string;
  valuesHidden: boolean;
  onOpenFile: (kept: KeptFile) => void;
}

function Body({ order, vendorLabel, valuesHidden, onOpenFile }: BodyProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const opts = { hidden: valuesHidden, locale };
  const trade = tradeOf(order);
  const currency = trade && orderCurrency(trade);
  const filled = fillFigure(order.filled_qty);
  const price = orderAmount(fillFigure(order.avg_fill_price), currency, opts);
  const qty = filled && (valuesHidden ? HIDDEN : plainQuantity(filled));
  const reason = orderFailureText(t, order);
  const rationale = hasRationale(order.rationale) ? order.rationale : null;
  const duration = [
    trade?.time_in_force && t(ORDER_TIME_IN_FORCE_KEY[trade.time_in_force] ?? trade.time_in_force),
    trade?.session && t(ORDER_SESSION_KEY[trade.session] ?? trade.session),
  ];
  return (
    <>
      {order.stale_reason && <StaleOrderNotice order={order} vendorLabel={vendorLabel} />}
      {reason && <p className="order-reason">{reason}</p>}
      <Facts
        rows={[
          [t('orders:detail.order'), orderTerms(t, trade, opts)],
          // Beside a limit it is the price that triggers the order; alone, it
          // is already the one in the line above.
          [t('orders:detail.stop'), trade?.limit_price && orderStopPrice(trade, opts)],
          [t('orders:detail.filled'), qty && price ? t('orders:detail.filledAt', { qty, price }) : qty || price],
          [t('orders:detail.fees'), orderAmount(order.fees?.amount, order.fees?.currency, opts)],
          [t('orders:detail.duration'), duration.filter(Boolean).join(' · ')],
          [t('orders:detail.account'), accountLabel(order, vendorLabel)],
          // The plan that let it out is named with its thesis below, unless the order follows another.
          [t('orders:detail.plan'), order.plan && !(rationale?.plan?.plan_id === order.plan.plan_id && !order.plan.miss) && orderPlanText(t, order.plan, opts)],
          [t('orders:detail.note'), trade?.note],
        ]}
      />
      {rationale && (
        <div className="order-rationale">
          <Rested id={order.attempt_id} rationale={rationale} order={order} hidden={valuesHidden} onOpenFile={onOpenFile} />
        </div>
      )}
      <Steps order={order} vendorLabel={vendorLabel} valuesHidden={valuesHidden} onOpenFile={onOpenFile} />
      <Technical order={order} />
    </>
  );
}

/**
 * One attempt in full, opened from `?detail=order:<attempt_id>` beside the
 * list it came from.
 *
 * Fetched by id rather than read off the row that opened it: the link is
 * shareable with the user's own other tab, where no page of the list has
 * necessarily loaded, and the row is a summary either way.
 */
export function OrderDetail({
  attemptId,
  valuesHidden,
  onClose,
}: {
  attemptId: string;
  valuesHidden: boolean;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const labelId = useId();
  const { data: order, isLoading, error } = useOrder(attemptId, { poll: true });
  const vendorLabel = useDirectToolVendorLabel(order?.vendor || '');
  // A file the order rested on, open in the order's place; back returns to it.
  const [file, setFile] = useState<KeptFile | null>(null);
  const back = useRef<HTMLButtonElement>(null);
  const opened = useRef<string | null>(null);
  // The focus goes in with the file and comes back to its row.
  useEffect(() => {
    if (file) back.current?.focus();
    else if (opened.current) [...document.querySelectorAll<HTMLElement>('[data-kept]')].find((row) => row.dataset.kept === opened.current)?.focus();
    opened.current = file && keptFileId(file);
  }, [file]);

  if (file) {
    return (
      <DetailOverlay
        labelId={labelId}
        onClose={onClose}
        anchor="side"
        density="page"
        header={<KeptFileHeader kept={file} labelId={labelId} onBack={() => setFile(null)} backRef={back} />}
      >
        <KeptFileView kept={file} />
      </DetailOverlay>
    );
  }
  return (
    <DetailOverlay
      labelId={labelId}
      onClose={onClose}
      anchor="side"
      header={
        <div className="flex flex-col gap-2 pr-8">
          <h2 id={labelId} className="text-lg font-semibold leading-tight" style={{ color: 'var(--color-text-primary)' }}>
            {order ? orderTitle(t, order, { hidden: valuesHidden, locale }) : t('orders:detail.title')}
          </h2>
          {order && (
            <div className="flex items-center gap-2 flex-wrap">
              <OrderStatusPill
                status={order.status}
                mode={order.mode}
                vendorLabel={vendorLabel}
                unlistedAt={order.unlisted_at}
                surface="detail"
              />
              <OrderModeBadge mode={order.mode} />
            </div>
          )}
          {/* An instruction the broker is only holding is not an order until
              the user opens it there, so the way out sits with the verdict
              rather than among the fields further down. */}
          {order?.action_url && (
            <div>
              <OrderActionLink href={order.action_url} vendorLabel={vendorLabel} status={order.status} />
            </div>
          )}
        </div>
      }
      footer={
        order?.thread_id && (
          <Link
            to={threadPath(order.thread_id)}
            state={orderThreadState(order)}
            className={cn('tap-target', order.status === 'proposed' ? 'order-act' : 'text-sm font-medium underline underline-offset-4')}
          >
            {t(order.status === 'proposed' ? 'orders:detail.reviewThread' : 'orders:detail.openThread')}
          </Link>
        )
      }
    >
      {isLoading ? (
        <ListSkeleton rows={4} />
      ) : error && !isDefinitiveOrderError(error) ? (
        // A backend that faltered is not an order that does not exist, and the
        // poll is still asking, so say that rather than denying the row.
        <ListError>{t('orders:detail.loadFailed')}</ListError>
      ) : error || !order ? (
        <ListError>{t('orders:detail.notFound')}</ListError>
      ) : (
        <Body order={order} vendorLabel={vendorLabel} valuesHidden={valuesHidden} onOpenFile={setFile} />
      )}
    </DetailOverlay>
  );
}
