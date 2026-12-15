import type { DeskSetup } from './api';

/**
 * Where the live price sits against one setup's levels. The Desk does not see
 * fills, so these name the price's place, never a position's result: "at TP1"
 * says the price reached the first target, not that anyone banked it.
 */
export type LevelState =
  | { kind: 'no_price' }
  | {
      kind: 'waiting';
      /** Distance from the price to the nearest edge of the entry, as a fraction of price. */
      away: number;
      /** Where the price sits against the entry: above it or below it. */
      price: 'above' | 'below';
    }
  | { kind: 'in_zone' }
  /** In the zone of a setup that waits on a trigger (a close through a level). */
  | { kind: 'trigger' }
  /** Through the entry the trade's way, short of the first target. */
  | { kind: 'running'; /** 1-based: the target the price is moving toward. */ toward: number }
  | { kind: 'past_stop' }
  | { kind: 'target'; /** 1-based: the furthest target the price has reached. */ index: number };

export function entryBounds(setup: DeskSetup): [number, number] {
  const high = setup.entry_high ?? setup.entry_low;
  return [Math.min(setup.entry_low, high), Math.max(setup.entry_low, high)];
}

/**
 * `reference` is the price the plan was written at. It tells an entry the
 * price has yet to reach from one it has passed: a short waiting to sell a
 * bounce, written with the price already under its first target, has reached
 * nothing. Without it (plans recorded before it was kept) the price is read
 * against the levels alone. The Desk sees no path between two prices, so a
 * price that went through the entry and came back reads as waiting again.
 */
export function levelState(
  setup: DeskSetup,
  price: number | null | undefined,
  reference?: number | null,
): LevelState {
  if (price == null || !Number.isFinite(price) || price <= 0) return { kind: 'no_price' };
  const [low, high] = entryBounds(setup);
  const long = setup.side === 'long';
  const waiting = (): LevelState => ({
    kind: 'waiting',
    away: Math.abs((price < low ? low : high) - price) / price,
    price: price < low ? 'below' : 'above',
  });

  const known = reference != null && Number.isFinite(reference) && reference > 0;
  if (known && ((reference < low && price < low) || (reference > high && price > high))) return waiting();
  if (price >= low && price <= high) return setup.trigger ? { kind: 'trigger' } : { kind: 'in_zone' };

  // A setup that waits on a trigger has not started while the price sits
  // short of its entry, even beyond the stop: a breakout long's stop sits
  // under its entry yet above where the price may still be.
  const beyondStop = long ? price <= setup.stop : price >= setup.stop;
  const shortOfEntry = long ? price < low : price > high;
  if (beyondStop && !(setup.trigger && shortOfEntry)) return { kind: 'past_stop' };
  let reached = 0;
  setup.targets.forEach((target, i) => {
    if (long ? price >= target : price <= target) reached = i + 1;
  });
  if (reached > 0) return { kind: 'target', index: reached };
  // Through the entry the trade's way: only the reference says the price got
  // there by moving rather than starting there.
  if (known && !shortOfEntry) return { kind: 'running', toward: 1 };
  return waiting();
}

/**
 * Each target's reward in R, from the middle of the entry zone, as the server
 * computes it (`packs/desk/plans.py`), for a setup that came without its own.
 */
export function rMultiples(setup: DeskSetup): number[] {
  if (setup.r_multiples?.length) return setup.r_multiples;
  const [low, high] = entryBounds(setup);
  const mid = (low + high) / 2;
  const risk = Math.abs(mid - setup.stop);
  return risk > 0 ? setup.targets.map((t) => Math.round((Math.abs(t - mid) / risk) * 100) / 100) : [];
}

/** The span a setup's rail draws: every level and the price, with a little room each side. */
export function railSpan(setup: DeskSetup, price: number | null | undefined): [number, number] {
  const values = [setup.stop, ...entryBounds(setup), ...setup.targets];
  if (price != null && Number.isFinite(price) && price > 0) values.push(price);
  const min = Math.min(...values);
  const max = Math.max(...values);
  const pad = (max - min || max * 0.01) * 0.06;
  return [min - pad, max + pad];
}

/** A value's place on a rail from `span[0]` to `span[1]`, 0 to 1. */
export function railAt(value: number, span: [number, number]): number {
  const [min, max] = span;
  return max > min ? Math.min(1, Math.max(0, (value - min) / (max - min))) : 0.5;
}

/** Whether a plan's last day is behind `today` (a `YYYY-MM-DD` in the reader's zone). */
export function isExpired(validUntil: string, today: string): boolean {
  return validUntil < today;
}
