import { lazy, Suspense } from 'react';
import { withCopy } from '@/i18n';
import { TradingPermissionBlock } from './TradingPermissionBlock';

const PlansBlock = lazy(withCopy(
  () => import('../tradingPlans/PlansBlock').then((m) => ({ default: m.PlansBlock })),
  ['tradingPlans', 'orders'],
));

/** Beside the orders and the connections: how far the agent may go, then the plans it goes by. */
export function TradingAside() {
  return (
    <>
      <TradingPermissionBlock />
      <Suspense><PlansBlock /></Suspense>
    </>
  );
}
