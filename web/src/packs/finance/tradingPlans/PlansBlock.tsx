import { ChevronRight } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { OrderModeBadge } from '@/components/orders/OrderModeBadge';
import { hideFigures } from '@/components/orders/format';
import { useValuesHidden } from '@/components/orders/valuesHidden';
import { useRule } from '@/hooks/useAccount';
import { useLocale } from '@/hooks/useLocale';
import { useTradingPermission } from '@/hooks/useTradingPermission';
import { RULE } from '@/lib/accountRules';
import { percent } from '@/lib/format';
import { RetryNote } from '@/pages/Plugins/components/RetryNote';
import { TRADING_PLANS_HREF } from './link';
import { PLAN_STATUS_KEY, isWide, nearestTotal } from './planWords';
import { useTradingPlans } from './useTradingPlans';
import type { StoredTradingPlan } from './types';

/** As many as fit beside a screen of orders; Settings has them all. */
const SHOWN = 5;

/**
 * The plans in force, read beside the orders they let out. Changing one is
 * Settings' to do; a name here opens the chat the plan was approved in.
 */
export function PlansBlock() {
  const { t } = useTranslation();
  // The block above grows once the level is in, and would push these down.
  const level = useTradingPermission();
  const { data: plans = [], isError, refetch } = useTradingPlans();
  const trading = useRule(RULE.trading);
  const held = plans.filter((plan) => !plan.expired);
  if (level.isPending || !trading.allowed || (!held.length && !isError)) return null;
  // One that is paused lets nothing out, so it gives up its place first.
  const shown = [...held].sort((a, b) => Number(a.status === 'paused') - Number(b.status === 'paused')).slice(0, SHOWN);
  return (
    <section className="detail-aside-block" data-testid="plans-block">
      <h3>{t('tradingPlans:settings.title')}</h3>
      {/* Not said to be none: one in force may be letting orders out. */}
      {!held.length && <RetryNote text={t('tradingPlans:settings.loadFailed')} onRetry={() => void refetch()} />}
      <ul className="flex flex-col gap-3">
        {shown.map((plan) => <PlanItem key={plan.plan_id} plan={plan} />)}
      </ul>
      <Link to={TRADING_PLANS_HREF} className="trading-manage">
        {held.length > SHOWN ? t('tradingPlans:aside.all', { count: held.length }) : t('tradingPlans:manage')}
        <ChevronRight className="h-3.5 w-3.5" aria-hidden />
      </Link>
    </section>
  );
}

function PlanItem({ plan }: { plan: StoredTradingPlan }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const [hidden] = useValuesHidden();
  const paused = plan.status === 'paused';
  const name = hidden ? hideFigures(plan.name) : plan.name;
  const near = paused ? null : nearestTotal(plan, t, locale);
  const said = paused
    ? t(PLAN_STATUS_KEY.paused)
    : near ? (hidden ? t('tradingPlans:usedShare', { percent: percent(near.share, locale) }) : near.text) : isWide(plan.terms) && t('tradingPlans:any.amount');
  return (
    <li className="min-w-0" data-status={plan.status}>
      <div className="flex min-w-0 items-center gap-1.5 text-[0.8125rem] leading-snug text-(--color-text-primary)">
        {plan.thread_id
          ? <Link to={`/chat/t/${plan.thread_id}`} title={name} className="truncate hover:underline underline-offset-2">{name}</Link>
          : <span title={name} className="truncate">{name}</span>}
        {/* Live is what a plan is taken for, as an order is in the list. */}
        {plan.terms.mode === 'paper' && <OrderModeBadge mode="paper" />}
      </div>
      {near && (
        <div aria-hidden="true" className="mt-1.5 h-[3px] overflow-hidden rounded-full bg-(--color-border-default)">
          <div className="h-full rounded-full bg-(--color-text-secondary)" style={{ width: `${near.share * 100}%` }} />
        </div>
      )}
      {said && <p className="accounts-aside-text mt-1! tabular-nums">{said}</p>}
    </li>
  );
}
