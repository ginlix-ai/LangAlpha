/**
 * A wake notice's price and order, read off its untrusted form (query
 * metadata or a delivered entry), and a price target set before wakeups read
 * as the notice a price wakeup's is, so one row draws either.
 */
import type { LegacyTargetReader } from '@/packs/slots/wakeups';
import type { PackWakeupFields } from '@/packs/wire';
import type { OrderOutcome, WakeupOrder, WakeupPrice } from './types';

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function asNumber(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function asString(value: unknown): string | null {
  return typeof value === 'string' && value ? value : null;
}

const PRICE_KINDS: readonly WakeupPrice['kind'][] = ['above', 'below', 'pct_up', 'pct_down'];
const OUTCOMES: readonly OrderOutcome[] = [
  'filled',
  'partial',
  'partial_cancelled',
  'cancelled',
  'rejected',
  'failed',
  'partial_expired',
  'expired',
  'confirmed',
  'handed_off',
];

function coercePrice(raw: unknown): WakeupPrice | null {
  if (!isRecord(raw)) return null;
  const symbol = asString(raw.symbol);
  const kind = PRICE_KINDS.find((k) => k === raw.kind);
  const value = asNumber(raw.value);
  if (!symbol || !kind || value === null) return null;
  return {
    symbol,
    kind,
    value,
    pct_from: raw.pct_from === 'previous_close' || raw.pct_from === 'now' ? raw.pct_from : null,
    armed_price: asNumber(raw.armed_price),
    fired_price: asNumber(raw.fired_price),
    expires_at: asString(raw.expires_at),
  };
}

function coerceOrder(raw: unknown): WakeupOrder | null {
  if (!isRecord(raw)) return null;
  return {
    vendor_order_id: asString(raw.vendor_order_id) ?? '',
    summary: asString(raw.summary) ?? '',
    outcome: OUTCOMES.find((o) => o === raw.outcome) ?? null,
    filled_qty: asNumber(raw.filled_qty),
    qty: asNumber(raw.qty),
    avg_fill_price: asNumber(raw.avg_fill_price),
    currency: asString(raw.currency),
    reason: asString(raw.reason),
  };
}

/** Every notice's price and order, null on a notice that carries none. */
export function noticeFields(raw: Readonly<Record<string, unknown>>): PackWakeupFields {
  return { price: coercePrice(raw.price), order: coerceOrder(raw.order) };
}

/** A target's notice is a price's: its condition sits on the notice itself,
 *  and one too old to name it keeps no price. */
export const priceTargets: LegacyTargetReader = {
  kind: 'price',
  fields: (raw) => ({ price: coercePrice(raw), order: null }),
};
