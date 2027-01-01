import { useEffect, useRef, useState, type ReactElement } from 'react';
import { Check, Clock, MinusCircle, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { StatusPill } from '@/components/mcp/McpPrimitives';
import { OrderModeBadge } from '@/components/orders/OrderModeBadge';
import type { ApprovalCardProps } from '@/packs/slots/chat';
import { SettledStep } from '@/pages/ChatAgent/components/SettledStep';
import { ResolveSwap } from '@/pages/ChatAgent/components/decisionCardMotion';
import { PlanLimits } from './PlanLimits';
import { PlanLimitsForm } from './PlanLimitsForm';
import { ShortSales } from './ShortSales';
import { PLAN_STATUS_KEY, shownReason } from './planWords';
import { useTradingPlan } from './useTradingPlans';
import type { TradingPlan } from './types';
import { KeptFileChips } from '../orderRationale/KeptFileList';
import { useOpenKeptFile } from '../orderRationale/useOpenKeptFile';

/**
 * A trading plan waiting on a person, in the shape an order is asked in.
 *
 * The agent's reason is the plan's thesis, which its orders rest on, so it
 * stays once the user has changed the limits, marked as written before.
 *
 * What it shows is what approving allows: the yes carries the limits on the
 * card, and those are what come into force. They are read from the plan as the
 * server holds it, so an edit saved in another tab shows here, and there is no
 * approving until that read is in. While the fields are open there is no
 * Approve, which leaves no limit half typed under a plan going into force.
 *
 * A plan that expired or was turned off while it waited keeps Reject alone: the
 * turn still needs its answer. One answered in another tab keeps nothing.
 *
 * Answered, the step keeps what the agent asked for. What came into force is
 * the receipt's (`TradingPlanReceipt`), since the two differ after an edit.
 */
export function TradingPlanCard({ data, onApprove, onReject, resultPending = false }: ApprovalCardProps): ReactElement {
  const { t } = useTranslation();
  // Drawn only for a call whose `tradingPlan` claimed it (`chat.approvals`).
  const asked = data.tradingPlan as TradingPlan;
  const canAct = (!!onApprove || !!onReject) && data.status === 'pending';
  const read = useTradingPlan(asked.plan_id, canAct);
  const stored = canAct || data.status === 'approved' ? read.data : undefined;
  const plan = stored ?? asked;
  const unread = canAct && !stored && read.isError;
  const ended = canAct && stored && (stored.expired || stored.status !== 'proposed') ? stored : null;
  const waits = canAct && !ended;
  const [editing, setEditing] = useState(false);
  const kept = useOpenKeptFile();
  const files = !!asked.files?.length && (
    <div className="mt-3">
      <p className="pb-1.5 text-xs text-(--color-text-tertiary)">{t('orders:rationale.basedOn')}</p>
      <KeptFileChips by={{ kind: 'plan', id: asked.plan_id }} files={asked.files} onOpen={kept.open} />
    </div>
  );
  const [reason, setReason] = useState('');
  // Ticked here, or in the limits as they were saved; never by the agent.
  const [ticked, setTicked] = useState<boolean | null>(null);
  const sells = plan.terms.sides.includes('sell');
  const allowShort = sells && (ticked ?? plan.terms.allow_short);
  const editButton = useRef<HTMLButtonElement>(null);
  const edited = useRef(false);
  // The fields take the focus when they open, and hand it back.
  useEffect(() => {
    if (!editing && edited.current) editButton.current?.focus();
    edited.current = editing;
  }, [editing]);
  const approved = data.status === 'approved';
  const rejected = data.status === 'rejected';

  const settled = (
    <SettledStep
      verdict={approved ? 'approved' : 'rejected'}
      reason={data.reason}
      label={`${t(approved ? 'tradingPlans:card.approved' : 'tradingPlans:card.rejected')} · ${asked.name}`}
      badge={<OrderModeBadge mode={asked.terms.mode} />}
      testId="trading-plan-settled"
    >
      <div className="rounded-lg border border-(--color-border-muted) px-4 py-3">
        <p className="mb-2 text-xs text-(--color-text-tertiary)">{t('tradingPlans:card.asked')}</p>
        <PlanLimits terms={{ ...asked.terms, allow_short: asked.asked_short }} />
        {files}
      </div>
    </SettledStep>
  );

  return (
    <>
    <ResolveSwap resolved={rejected || (approved && !resultPending)} settled={settled}>
      <div
        className="rounded-lg border border-(--color-border-muted) bg-(--color-bg-card) px-4 py-3"
        data-testid="trading-plan-card"
      >
        <div className="flex flex-wrap items-center gap-2 pb-2">
          <span className="text-sm font-medium text-(--color-text-primary)">{t('tradingPlans:title')}</span>
          <OrderModeBadge mode={plan.terms.mode} />
          <span className="ml-auto">
            {waits || approved ? (
              <StatusPill
                icon={Clock}
                label={t(approved ? 'common.saving' : 'tradingPlans:status.proposed')}
                color="var(--color-text-secondary)"
                bg="var(--color-bg-tag)"
              />
            ) : (
              <StatusPill
                icon={MinusCircle}
                label={t(
                  ended?.expired
                    ? 'tradingPlans:status.expired'
                    : ended ? PLAN_STATUS_KEY[ended.status] : 'toolArtifact:directTool.orderApproval.notAnswered',
                )}
                color="var(--color-text-tertiary)"
                bg="var(--color-bg-tag)"
              />
            )}
          </span>
        </div>
        <h3 className="text-[0.9375rem] font-semibold leading-snug text-(--color-text-primary) [overflow-wrap:anywhere]">{plan.name}</h3>
        <div className="mb-3 mt-0.5 text-xs leading-relaxed">
          <p className="whitespace-pre-line text-(--color-text-secondary) [overflow-wrap:anywhere]">{shownReason(plan)}</p>
          {stored?.edited && <p className="text-(--color-text-tertiary)">{t('tradingPlans:card.edited')}</p>}
        </div>
        {editing && waits ? (
          <PlanLimitsForm
            plan={{ ...plan, terms: { ...plan.terms, allow_short: allowShort } }}
            onSaved={() => setTicked(null)}
            onDone={() => setEditing(false)}
          />
        ) : (
          <>
            <PlanLimits terms={waits ? { ...plan.terms, allow_short: allowShort } : plan.terms} />
            {waits && sells && (plan.asked_short || plan.terms.allow_short) && (
              <div className="mt-3">
                <ShortSales mode={plan.terms.mode} terms={plan.terms} allowed={allowShort} onChange={setTicked} />
              </div>
            )}
            {files}
            {(waits || ended?.expired || ended?.status === 'refused') && (
              <div className="mt-2.5 border-t border-(--color-border-muted) pt-2.5">
                {waits && !unread && (
                  <p className="mb-2.5 text-xs leading-relaxed text-(--color-text-tertiary)">{t('tradingPlans:card.asksFirst')}</p>
                )}
                {unread && (
                  <p role="alert" className="mb-2.5 text-xs leading-relaxed text-(--color-loss)">
                    {t('tradingPlans:card.loadFailed')}{' '}
                    <button type="button" onClick={() => void read.refetch()} className="underline underline-offset-2 text-(--color-text-secondary)">
                      {t('common.retry')}
                    </button>
                  </p>
                )}
                <div className="flex flex-wrap items-center gap-2">
                  <input
                    type="text"
                    value={reason}
                    onChange={(e) => setReason(e.target.value)}
                    maxLength={200}
                    placeholder={t('tradingPlans:card.reasonPlaceholder')}
                    aria-label={t('tradingPlans:card.reasonPlaceholder')}
                    className="min-w-40 flex-1 rounded-md border border-(--color-border-muted) bg-transparent px-3 py-1.5 text-sm text-(--color-text-primary)"
                  />
                  <button
                    type="button"
                    onClick={(e) => { e.stopPropagation(); onReject?.(reason.trim() || undefined); }}
                    disabled={!onReject}
                    className="press tap-target flex items-center gap-1.5 rounded-md bg-(--color-border-muted) px-4 py-1.5 text-sm font-medium text-(--color-text-tertiary) disabled:opacity-50"
                  >
                    <X className="h-3.5 w-3.5" />
                    {t('toolArtifact:directTool.reject')}
                  </button>
                  {waits && (
                    <>
                      <button
                        ref={editButton}
                        type="button"
                        onClick={(e) => { e.stopPropagation(); setEditing(true); }}
                        disabled={!stored}
                        className="press tap-target rounded-md border border-(--color-border-default) px-4 py-1.5 text-sm font-medium text-(--color-text-primary) hover:bg-(--color-bg-hover) disabled:opacity-50"
                      >
                        {t('tradingPlans:card.edit')}
                      </button>
                      <button
                        type="button"
                        onClick={(e) => { e.stopPropagation(); onApprove?.({ ...plan.terms, allow_short: allowShort }); }}
                        disabled={!onApprove || !stored}
                        className="press tap-target flex items-center gap-1.5 rounded-md bg-(--color-btn-primary-bg) px-4 py-1.5 text-sm font-medium text-(--color-btn-primary-text) hover:brightness-110 disabled:opacity-50"
                      >
                        <Check className="h-3.5 w-3.5 stroke-[2.5]" />
                        {t('tradingPlans:card.approve')}
                      </button>
                    </>
                  )}
                </div>
              </div>
            )}
          </>
        )}
      </div>
    </ResolveSwap>
    {kept.dialog}
    </>
  );
}
