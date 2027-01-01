import type { TFunction } from 'i18next';
import type { OrderFailure, OrderStatus } from '@/types/orders';

const KEY = 'toolArtifact:directTool.orderFailure';

/** Why an order went nowhere where it was the app that stopped it, by the code
 *  the ledger keeps. Its sentence there is written for the agent. */
const OWN: Record<string, string> = {
  unclear_order: `${KEY}.unclearOrder`,
  account_unverified: `${KEY}.accountUnverified`,
  not_approved: `${KEY}.notApproved`,
  execution_unavailable: `${KEY}.executionUnavailable`,
  connection_changed: `${KEY}.connectionChanged`,
  approval_changed: `${KEY}.approvalChanged`,
  trading_disabled: `${KEY}.tradingDisabled`,
  plan_ended: `${KEY}.planEnded`,
  holdings_old: `${KEY}.holdingsOld`,
  reason_required: `${KEY}.reasonRequired`,
  rationale_refused: `${KEY}.rationaleRefused`,
  thread_deleted: `${KEY}.threadDeleted`,
  turn_replaced: `${KEY}.turnReplaced`,
  never_executed: `${KEY}.neverSent`,
  never_dispatched: `${KEY}.neverSent`,
  never_decided: `${KEY}.neverDecided`,
  not_found: `${KEY}.notFound`,
  vendor_question_declined: `${KEY}.questionDeclined`,
  nothing_queued: `${KEY}.nothingQueued`,
};

/** The first three were kept with no code until they had these, and are known
 *  by the sentence instead. The last takes whatever was wrong with the order. */
const UNCODED: readonly (readonly [said: RegExp, key: string])[] = [
  [/ was not approved, so it was not sent\.$/, OWN.not_approved],
  [/^Refused: Could not verify the selected account's trading mode\./, OWN.account_unverified],
  [/^Refused: .+\. The order was not sent\.$/s, OWN.unclear_order],
];

type Failure = { [K in keyof OrderFailure]?: OrderFailure[K] | null };

/** An order as the ledger or a receipt has it, down to what says why it failed. */
export interface FailedOrder {
  vendor?: string | null;
  status: OrderStatus;
  failure?: Failure | null;
}

/** Whether the code is one of ours, so there is nothing to look up at the broker.
 *  A brokerage's own code can be spelled the same, except the one its adapter
 *  writes for a cancel that found nothing. */
export function isOwnFailure(failure: Failure | null | undefined): boolean {
  if (!failure?.code || !(failure.code in OWN)) return false;
  return failure.kind !== 'vendor' || failure.code === 'nothing_queued';
}

/** Why an order failed, for a reader: ours in their language, and the
 *  brokerage's as it wrote it. A call the ledger files under `transport` got no
 *  answer it knows for the brokerage's, and `failed` is one that never left. */
export function orderFailureText(t: TFunction, { status, failure }: FailedOrder): string {
  if (!failure) return '';
  if (failure.code && isOwnFailure(failure)) return t(OWN[failure.code]);
  const message = failure.message ?? '';
  if (failure.kind === 'transport') return t(`${KEY}.${status === 'failed' ? 'notReached' : 'noAnswer'}`);
  const key = failure.kind === 'policy' && UNCODED.find(([said]) => said.test(message))?.[1];
  return key ? t(key) : message;
}
