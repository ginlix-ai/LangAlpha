import React, { useState } from 'react';
import { AlertTriangle, Check, MinusCircle, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { OrderStatusPill } from '@/components/orders/OrderStatusPill';
import { OrdersPageLink } from '@/components/orders/OrdersPageLink';
import { orderPlanText } from '@/components/orders/plan';
import { useLocale } from '@/hooks/useLocale';
import { useOrder } from '@/hooks/useOrders';
import { useNoteOrderExists } from '@/hooks/useOrdersVisible';
import type { ApprovalCardProps } from '@/packs/slots/chat';
import type { OrderStatus } from '@/types/orders';
import type { OrderProposal } from '@/types/sse';
import { ArgsTable } from '@/pages/ChatAgent/components/mcp/ArgsTable';
import { StatusPill } from '@/components/mcp/McpPrimitives';
import { OrderModeBadge } from '@/components/orders/OrderModeBadge';
import { OrderCard } from './OrderCard';
import { RationaleBlock } from '../../orderRationale/RationaleBlock';
import { hasRationale } from '../../orderRationale/rationaleWords';
import { KeptFileChips } from '../../orderRationale/KeptFileList';
import { useOpenKeptFile } from '../../orderRationale/useOpenKeptFile';
import { maskAccountId } from '@/pages/ChatAgent/utils/directTools';
import { ORDER_ACTION_KEY, orderReadFully, orderTicket } from './orderSummary';
import { SettledStep } from '@/pages/ChatAgent/components/SettledStep';
import { Disclosure } from '@/components/ui/Disclosure';
import { FoldChevron, ResolveSwap } from '@/pages/ChatAgent/components/decisionCardMotion';
import { useDirectToolVendorLabel } from '@/pages/ChatAgent/components/mcp/useDirectToolVendor';

/**
 * The question a person answers before an order is sent, asked in the shape of
 * the receipt it becomes.
 *
 * An order has one card in a thread and it is the receipt, so the card that
 * asks looks like the record that answers: the same header, the same ticket,
 * the same footer line. Only the pill and the footer change as the order
 * moves, which is what makes approving feel like watching one thing settle
 * rather than one card being replaced by another.
 *
 * Unlike the receipt, the card draws sizes and prices even while
 * `readValuesHidden` says to hide them: a person approving an order has to see
 * the size and prices they are approving.
 *
 * What the order rests on is in full under it, for the same reason: it is
 * part of what is being approved.
 *
 * The arguments are not on the card. They are the exact frame the vendor will
 * see and they fold under it, because the summary above them is the question
 * being answered and a JSON dump beside a live order buries it. They start
 * open only when the adapter could not read the whole order, since then they
 * are the only full account of it.
 *
 * Once settled the step is a one-line record like every other tool call, with
 * the arguments behind its fold. The receipt above it is the copy of the trade,
 * so an always-open card here would state the same order twice.
 */
export function OrderApprovalCard({
  data,
  onApprove,
  onReject,
  resultPending = false,
  resultLost = false,
}: ApprovalCardProps): React.ReactElement {
  // Drawn only for a call whose `order` claimed it (`chat.approvals`).
  const order = data.order as OrderProposal;
  const { t } = useTranslation();
  const locale = useLocale();
  const [reason, setReason] = useState('');
  // The arguments are the only full account of an order the adapter could
  // not read, and of a spread's legs, which the ticket names only by count or
  // strategy, so for those they start open rather than one click away.
  const readFully = orderReadFully(order);
  const [argsOpen, setArgsOpen] = useState(!readFully || order.instrument?.kind === 'combo');
  // The order names its own vendor; the server row is the fallback for a
  // vendor the shipped brokerage list does not carry.
  const vendorLabel = useDirectToolVendorLabel(order.vendor || data.server || '');
  // The gate writes the attempt before it raises the interrupt that drew this
  // card, so an attempt id here is already a row the Orders page can show.
  useNoteOrderExists(!!data.attemptId);

  const isApproved = data.status === 'approved';
  const isRejected = data.status === 'rejected';
  // An approved order whose call never answered has no receipt to hand the
  // outcome to, and the sweep may have settled it against the brokerage's own
  // book since. Read the ledger for that one case only: the id is nulled
  // otherwise, which is what keeps this off every ordinary settled card.
  const orphaned = isApproved && resultLost && !resultPending;
  const { data: ledgerRow } = useOrder(orphaned ? data.attemptId ?? null : null, { poll: true });
  const canAct = !!onApprove || !!onReject;
  const files = useOpenKeptFile();
  const argsTable = (
    <ArgsTable
      args={data.args || {}}
      emptyLabel={t('toolArtifact:directTool.noArguments')}
      hideEmpty
    />
  );

  const settled = (
    <SettledOrderStep
      order={order}
      approved={isApproved}
      reason={data.reason}
      args={argsTable}
      // The verdict alone would read as the whole story on a card whose
      // order may have filled. The pill rides the verdict line; the link out
      // cannot, because that line is a button and a link inside one fights
      // the fold it opens.
      status={ledgerRow?.status}
      unlistedAt={ledgerRow?.unlisted_at}
      attemptId={ledgerRow ? data.attemptId : undefined}
    />
  );

  const pill = isApproved ? (
    // The window between the click and the brokerage's answer. The receipt
    // owns every state after it, and this is the same word it uses for this
    // one, so nothing changes as the card hands over.
    <OrderStatusPill status="submitting" surface="receipt" />
  ) : canAct ? (
    <OrderStatusPill status="proposed" surface="receipt" />
  ) : (
    // A pending card on a replayed turn: a record of a stop nobody can answer
    // now, so it names that rather than asking.
    <StatusPill
      icon={MinusCircle}
      label={t('toolArtifact:directTool.orderApproval.notAnswered')}
      color="var(--color-text-tertiary)"
      bg="var(--color-bg-tag)"
      testid="order-status-unanswered"
    />
  );

  return (
    <>
    <ResolveSwap resolved={isRejected || (isApproved && !resultPending)} settled={settled}>
      <div
        data-testid="order-approval-card"
        data-order-state={isApproved ? 'sending' : canAct ? 'pending' : 'unanswered'}
      >
        <OrderCard
          vendor={order.vendor || data.server || ''}
          action={order.action}
          mode={order.mode}
          vendorLabel={[vendorLabel, order.broker_label].filter(Boolean).join(' · ')}
          account={order.account_ref ? maskAccountId(order.account_ref) : null}
          pill={pill}
          ticket={orderTicket(order, { hidden: false, locale })}
          notice={
            <>
              {hasRationale(order.rationale) && (
                <div className="pt-3">
                  <RationaleBlock
                    rationale={order.rationale}
                    account={order.account_ref}
                    files={(kept) => (
                      <KeptFileChips
                        by={data.attemptId ? { kind: 'order', id: data.attemptId } : null}
                        files={kept}
                        onOpen={files.open}
                      />
                    )}
                  />
                </div>
              )}
              {order.plan && canAct && (
                <p className="pt-2 text-xs leading-relaxed text-(--color-text-secondary)" data-testid="order-plan">
                  {orderPlanText(t, order.plan, { locale })}
                </p>
              )}
              {!readFully && <IncompleteNotice />}
            </>
          }
          testid="order-approval"
          footer={
            canAct && !isApproved ? (
              <div className="flex items-center gap-2 flex-wrap">
                <input
                  type="text"
                  value={reason}
                  onChange={(e) => setReason(e.target.value)}
                  maxLength={200}
                  placeholder={t('toolArtifact:directTool.orderApproval.reasonPlaceholder')}
                  aria-label={t('toolArtifact:directTool.orderApproval.reasonPlaceholder')}
                  className="flex-1 min-w-40 text-sm px-3 py-1.5 rounded-md bg-transparent"
                  style={{ border: '1px solid var(--color-border-muted)', color: 'var(--color-text-primary)' }}
                />
                <button
                  type="button"
                  onClick={(e: React.MouseEvent) => {
                    e.stopPropagation();
                    onReject?.(reason.trim() || undefined);
                  }}
                  disabled={!onReject}
                  className="press flex items-center gap-1.5 text-sm px-4 py-1.5 rounded-md font-medium disabled:opacity-50"
                  style={{ backgroundColor: 'var(--color-border-muted)', color: 'var(--color-text-tertiary)' }}
                >
                  <X className="h-3.5 w-3.5" />
                  {t('toolArtifact:directTool.reject')}
                </button>
                <button
                  type="button"
                  onClick={(e: React.MouseEvent) => {
                    e.stopPropagation();
                    onApprove?.();
                  }}
                  disabled={!onApprove}
                  className="press flex items-center gap-1.5 text-sm px-4 py-1.5 rounded-md font-medium hover:brightness-110 disabled:opacity-50"
                  style={{ backgroundColor: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }}
                >
                  <Check className="h-3.5 w-3.5 stroke-[2.5]" />
                  {t('toolArtifact:directTool.approve')}
                </button>
              </div>
            ) : null
          }
        />
        <ArgsDisclosure open={argsOpen} onToggle={() => setArgsOpen((v) => !v)}>
          {argsTable}
        </ArgsDisclosure>
      </div>
    </ResolveSwap>
    {files.dialog}
    </>
  );
}

/**
 * What is left of the step once the order has an answer: the shared settled
 * row, saying which order was answered and how it was to be placed.
 */
function SettledOrderStep({
  order,
  approved,
  reason,
  args,
  status,
  unlistedAt,
  attemptId,
}: {
  order: OrderProposal;
  approved: boolean;
  reason?: string | null;
  args: React.ReactNode;
  /** What the ledger says became of the order. Drawn only where no receipt
   *  will ever say it, so the verdict is not left standing as the whole story. */
  status?: OrderStatus;
  /** The row's `unlisted_at`, for the pill to say how a handed-off order ended. */
  unlistedAt?: string | null;
  /** The row the rest of the outcome is written on. Present only beside a
   *  ledger status, since without one there is nothing more to read. */
  attemptId?: string;
}): React.ReactElement {
  const { t } = useTranslation();
  const verb = approved
    ? t('toolArtifact:directTool.orderApproval.approved')
    : t('toolArtifact:directTool.orderApproval.rejected');
  const step = (
    <SettledStep
      verdict={approved ? 'approved' : 'rejected'}
      order
      reason={reason}
      label={`${verb} · ${t(ORDER_ACTION_KEY[order.action] || ORDER_ACTION_KEY.place)}`}
      badge={
        <>
          <OrderModeBadge mode={order.mode} />
          {status && (
            <OrderStatusPill status={status} mode={order.mode} unlistedAt={unlistedAt} />
          )}
        </>
      }
    >
      <div className="rounded-lg px-4 py-3" style={{ border: '1px solid var(--color-border-muted)' }}>
        {args}
      </div>
    </SettledStep>
  );
  if (!attemptId) return step;
  // Outside the row, because the row is the button that opens the fold and a
  // link inside one fights the click it sits in.
  return (
    <div data-testid="order-approval-orphaned">
      {step}
      <div className="pl-6 pt-0.5">
        <OrdersPageLink attemptId={attemptId} />
      </div>
    </div>
  );
}

/** Said when the ticket above is shorter than the order: what it leaves out
 *  is in the arguments, which open with it. */
function IncompleteNotice(): React.ReactElement {
  const { t } = useTranslation();
  return (
    <p
      className="flex gap-1.5 pt-2 text-xs leading-relaxed"
      style={{ color: 'var(--color-warning)' }}
      data-testid="order-incomplete"
    >
      <AlertTriangle className="h-3.5 w-3.5 shrink-0 mt-[3px]" aria-hidden="true" />
      <span>{t('toolArtifact:directTool.orderApproval.incomplete')}</span>
    </p>
  );
}

/** The frame the vendor sees, one click under the card that summarizes it. */
function ArgsDisclosure({
  open,
  onToggle,
  children,
}: {
  open: boolean;
  onToggle: () => void;
  children: React.ReactNode;
}): React.ReactElement {
  const { t } = useTranslation();
  return (
    <div className="pt-1.5">
      <button
        type="button"
        onClick={(e) => {
          e.stopPropagation();
          onToggle();
        }}
        className="flex items-center gap-1 text-xs py-0.5 cursor-pointer"
        style={{ color: 'var(--color-text-tertiary)' }}
        aria-expanded={open}
      >
        <FoldChevron open={open} className="h-3 w-3" />
        {t('toolArtifact:directTool.orderApproval.arguments')}
      </button>
      <Disclosure open={open} className="pt-2 pl-4">
        {children}
      </Disclosure>
    </div>
  );
}
