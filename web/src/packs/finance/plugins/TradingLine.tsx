import { useTranslation } from 'react-i18next';
import { ChevronRight } from 'lucide-react';
import { Link } from 'react-router';
import { useRule } from '@/hooks/useAccount';
import { useTradingPermission } from '@/hooks/useTradingPermission';
import { RULE } from '@/lib/accountRules';
import { TRADING_LEVEL_INFO, TRADING_PERMISSION_HREF } from '@/lib/tradingPermission';
import { useTradingPlans } from '../tradingPlans/useTradingPlans';

/**
 * `TradingAside` in one line, for a page too narrow for it. The line keeps its
 * height while it loads, and cuts short rather than wraps: a list sits under it.
 */
export function TradingLine() {
  const { t } = useTranslation();
  const { data } = useTradingPermission();
  const plans = useTradingPlans();
  const trading = useRule(RULE.trading);
  if (!trading.allowed) return null;
  const active = (plans.data ?? []).filter((plan) => plan.status === 'active' && !plan.expired).length;
  const same = data?.level === data?.paper_level;
  const said = data && [
    t(same ? 'settings:tradingPermission.bothShort' : 'settings:tradingPermission.liveShort', { level: t(TRADING_LEVEL_INFO[data.level].labelKey) }),
    !same && data.paper_level && t('settings:tradingPermission.paperShort', { level: t(TRADING_LEVEL_INFO[data.paper_level].labelKey) }),
    active > 0 && t('settings:tradingPermission.activePlans', { count: active }),
  ].filter(Boolean).join(' · ');
  return (
    <p className="trading-line" data-testid="trading-line">
      {said && (
        <Link to={TRADING_PERMISSION_HREF} className="tap-target">
          <span>{said}</span>
          <ChevronRight aria-hidden="true" />
        </Link>
      )}
    </p>
  );
}
