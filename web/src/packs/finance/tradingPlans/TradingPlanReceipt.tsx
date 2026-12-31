import type { ReactElement } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { ORDER_MODE_KEY } from '@/components/orders/mode';
import { useLocale } from '@/hooks/useLocale';
import { useServedPacks } from '@/hooks/useServerPacks';
import { TermCard, TermKV, TermStatus, TermTag, type TermTone } from '@/pages/ChatAgent/components/charts/TermCard';
import type { InlineCardProps } from '@/pages/ChatAgent/components/charts/cardReaders';
import { useCardNarrow } from '@/pages/ChatAgent/components/charts/termContext';
import { PlanLimitValue, usePlanLimits } from './PlanLimits';
import { TRADING_PLANS_HREF } from './link';
import { PLAN_STATUS_KEY, planUsage } from './planWords';
import { useTradingPlan } from './useTradingPlans';
import type { PlanStatus, TradingPlan } from './types';
import '../chat/orders/orderReceiptCard.css';

const TONE: Partial<Record<PlanStatus, TermTone>> = { active: 'success', paused: 'warning', rejected: 'danger' };

function planOf(artifact: Record<string, unknown>): TradingPlan | null {
  const plan = artifact.trading_plan as TradingPlan | undefined;
  return plan?.plan_id && plan.terms ? plan : null;
}

/**
 * What came of a proposal: the limits in force, and where the plan stands now.
 * The result froze the first; the second is read from the plan, since it can be
 * paused, stopped or used up long after the turn that proposed it.
 */
export function TradingPlanReceipt({ artifact }: InlineCardProps): ReactElement | null {
  const plan = planOf(artifact);
  return plan && <Receipt plan={plan} />;
}

function Receipt({ plan }: { plan: TradingPlan }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const narrow = useCardNarrow();
  const limits = usePlanLimits(plan.terms);
  const served = useServedPacks()?.has('finance') === true;
  // One that never came into force cannot move again.
  const live = plan.status === 'active' || plan.status === 'paused';
  const { data } = useTradingPlan(plan.plan_id, served && live);
  // Still waiting is what the card read before the answer this result gives.
  const stored = data?.status === 'proposed' ? undefined : data;
  const status = stored?.status ?? plan.status;
  const usage = stored && planUsage(stored, t, locale);
  const ended = stored?.expired && status !== 'stopped';
  return (
    <TermCard
      title={t('tradingPlans:title')}
      meta={
        <>
          <span>
            <TermTag tone={plan.terms.mode === 'live' ? 'warning' : undefined}>{t(ORDER_MODE_KEY[plan.terms.mode])}</TermTag>
          </span>
          <span>
            <TermStatus tone={ended ? 'faint' : TONE[status] ?? 'faint'} testid={`plan-status-${ended ? 'expired' : status}`}>
              {t(ended ? 'tradingPlans:status.expired' : PLAN_STATUS_KEY[status])}
            </TermStatus>
          </span>
        </>
      }
      testid="trading-plan-receipt"
    >
      <div className="order-term-ticket">
        <span className="term-big term-word order-term-headline">{plan.name}</span>
      </div>
      <div className="order-term-rest">
        <TermKV
          cols={narrow ? 1 : 2}
          pairs={limits.map((limit) => [limit.label, <PlanLimitValue key={limit.field} limit={limit} />] as const)}
        />
        {live && (
          <div className="order-term-foot mt-2">
            <span className="order-term-prose term-t2">{usage}</span>
            <span className="order-term-links">
              <Link to={TRADING_PLANS_HREF} className="order-term-link">{t('tradingPlans:manage')}</Link>
            </span>
          </div>
        )}
      </div>
    </TermCard>
  );
}
