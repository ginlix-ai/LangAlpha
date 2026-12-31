import { lazy, Suspense } from 'react';
import { useRule } from '@/hooks/useAccount';
import { RULE } from '@/lib/accountRules';
import { TradingPermissionSection } from '@/pages/Settings/panels/TradingPermissionSection';
import { withCopy } from '@/i18n';

const TradingPlansSection = lazy(withCopy(
  () => import('./TradingPlansSection').then((m) => ({ default: m.TradingPlansSection })),
  ['mcp', 'orders', 'plugins', 'tradingPlans'],
));

/** Settings > Trading: how far the agent may go, then the plans it may go by. */
export function TradingPanel() {
  const trading = useRule(RULE.trading);
  return (
    <>
      <TradingPermissionSection />
      {trading.allowed && <Suspense><TradingPlansSection /></Suspense>}
    </>
  );
}
