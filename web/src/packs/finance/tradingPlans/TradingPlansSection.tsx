import { useId, useState } from 'react';
import { CircleAlert } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { Button } from '@/components/ui/button';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import { NoticePanel } from '@/components/ui/notice-panel';
import { OrderModeBadge } from '@/components/orders/OrderModeBadge';
import { useToast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useTradingPermission } from '@/hooks/useTradingPermission';
import { usePlanLimits } from './PlanLimits';
import { TRADING_PLANS_ANCHOR } from './link';
import { PLAN_STATUS_KEY, planSentence, planUsage } from './planWords';
import { useTradingPlans, useUpdatePlanStatus } from './useTradingPlans';
import type { StoredTradingPlan } from './types';

/**
 * The plans orders can go out under, where the user ends or pauses one. Drawn
 * while a level takes plans, and past that for as long as one is paused, so a
 * plan a stricter level stopped is still here to resume or end.
 */
export function TradingPlansSection() {
  const { t } = useTranslation();
  const { toast } = useToast();
  const headingId = useId();
  const level = useTradingPermission();
  const permission = level.data;
  const plans = useTradingPlans();
  const update = useUpdatePlanStatus();
  const [stopping, setStopping] = useState<StoredTradingPlan | null>(null);
  const items = plans.data ?? [];
  const takesPlans = permission?.level === 'plan_first' || permission?.paper_level === 'plan_first';
  // Drawn once and whole: a link here scrolls to it as soon as it is on the page.
  if (level.isPending || plans.isPending) return null;
  // A list that could not be read may hold a plan in force, whatever the level.
  if (!takesPlans && !items.length && !plans.isError) return null;

  const change = (planId: string, status: 'active' | 'paused' | 'stopped') =>
    update.mutateAsync({ planId, status }).catch(() => {
      toast({
        variant: 'destructive',
        title: t('common.error'),
        description: t('tradingPlans:settings.changeFailed'),
      });
    });

  return (
    <section id={TRADING_PLANS_ANCHOR} aria-labelledby={headingId} className="space-y-2">
      <div className="mx-0.5">
        <h2 id={headingId} className="settings-group-title open-style:label-voice">{t('tradingPlans:settings.title')}</h2>
        <p className="settings-group-desc">{t('tradingPlans:settings.desc')}</p>
      </div>
      {plans.isError && (
        <NoticePanel
          icon={CircleAlert}
          tone="danger"
          role="alert"
          title={t('tradingPlans:settings.loadFailed')}
          actions={<Button onClick={() => void plans.refetch()}>{t('common.retry')}</Button>}
        />
      )}
      {/* The plans read before a failed refresh stay: one of them may need stopping. */}
      {(!plans.isError || items.length > 0) && (
        <div className="settings-card">
          {items.map((plan) => (
            <PlanRow
              key={plan.plan_id}
              plan={plan}
              // Resuming where the level takes no plans is refused, so it is not offered.
              resumable={permission?.[plan.terms.mode === 'live' ? 'level' : 'paper_level'] === 'plan_first'}
              busy={update.isPending}
              onChange={(status) => void change(plan.plan_id, status)}
              onStop={() => setStopping(plan)}
            />
          ))}
          {!items.length && (
            <p className="settings-card-body text-xs text-(--color-text-tertiary)">{t('tradingPlans:settings.empty')}</p>
          )}
        </div>
      )}
      <ConfirmDialog
        open={stopping !== null}
        title={t('tradingPlans:settings.stopTitle')}
        message={t('tradingPlans:settings.stopBody')}
        confirmLabel={t('tradingPlans:settings.stop')}
        onConfirm={async () => { if (stopping) await change(stopping.plan_id, 'stopped'); }}
        onOpenChange={(open) => { if (!open) setStopping(null); }}
      />
    </section>
  );
}

function PlanRow({
  plan,
  resumable,
  busy,
  onChange,
  onStop,
}: {
  plan: StoredTradingPlan;
  resumable: boolean;
  busy: boolean;
  onChange: (status: 'active' | 'paused') => void;
  onStop: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const limits = usePlanLimits(plan.terms);
  const usage = planUsage(plan, t, locale);
  const paused = plan.status === 'paused';
  const state = plan.expired
    ? t('tradingPlans:status.expired')
    : paused && plan.status_reason === 'level'
      ? t('tradingPlans:settings.pausedByLevel')
      : paused ? t(PLAN_STATUS_KEY.paused) : null;
  const quiet = 'press tap-target rounded-md px-2.5 py-1 text-xs font-medium text-(--color-text-secondary) hover:bg-(--color-bg-hover) disabled:opacity-50';
  return (
    <div className="settings-row" data-testid="trading-plan-row" data-status={plan.expired ? 'expired' : plan.status}>
      <div className="settings-row-text">
        <span className="settings-row-label">
          <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
            <span className="[overflow-wrap:anywhere]">{plan.name}</span>
            <OrderModeBadge mode={plan.terms.mode} />
          </span>
        </span>
        <p className="settings-row-desc [overflow-wrap:anywhere]">{planSentence(limits)}</p>
        {(usage || state) && (
          <p className="settings-row-desc tabular-nums">
            {state && <span style={{ color: 'var(--color-warning)' }}>{state}</span>}
            {state && usage && ' · '}
            {usage}
          </p>
        )}
      </div>
      {/* Under the limits in a narrow card, where a row's control would come before them. */}
      <div className="settings-row-control order-4! flex-wrap items-center gap-1 max-sm:-ml-2.5">
        {plan.thread_id && (
          <Link to={`/chat/t/${plan.thread_id}`} className={quiet}>{t('tradingPlans:settings.openChat')}</Link>
        )}
        {!plan.expired && !paused && (
          <button type="button" className={quiet} disabled={busy} onClick={() => onChange('paused')}>{t('tradingPlans:settings.pause')}</button>
        )}
        {!plan.expired && paused && resumable && (
          <button type="button" className={quiet} disabled={busy} onClick={() => onChange('active')}>{t('tradingPlans:settings.resume')}</button>
        )}
        <button
          type="button"
          disabled={busy}
          onClick={onStop}
          className="press tap-target rounded-md border border-(--color-border-default) px-3 py-1 text-xs font-medium text-(--color-text-primary) hover:bg-(--color-bg-hover) disabled:opacity-50"
        >
          {t('tradingPlans:settings.stop')}
        </button>
      </div>
    </div>
  );
}
