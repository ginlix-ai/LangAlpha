// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { DeskSetup } from '../api';
import { levelState, railAt, railSpan, rMultiples } from '../levels';

const base = { entry_high: null, window: null, kill_if: null, counter_trend: false, trigger: null } as const;
const longLimit: DeskSetup = { ...base, label: 'Buy the dip', side: 'long', entry_low: 3685, entry_high: 3715, stop: 3622, targets: [3845, 3878] };
const shortZone: DeskSetup = { ...base, label: 'Sell the high', side: 'short', entry_low: 3848, entry_high: 3885, stop: 3952, targets: [3715, 3640] };
const longBreakout: DeskSetup = {
  ...base, label: 'Breakout', side: 'long', entry_low: 3945, stop: 3872, targets: [4060, 4149], trigger: 'daily close above 3,935',
};

describe('levelState', () => {
  it('says where the price sits against the entry, not a position', () => {
    expect(levelState(longLimit, 3700)).toEqual({ kind: 'in_zone' });
    expect(levelState(longLimit, 3730)).toMatchObject({ kind: 'waiting', price: 'above' });
    expect(levelState(shortZone, 3716)).toMatchObject({ kind: 'waiting', price: 'below' });
  });

  it('marks the furthest target reached, and a limit entry the price ran through to its stop', () => {
    expect(levelState(longLimit, 3880)).toEqual({ kind: 'target', index: 2 });
    expect(levelState(shortZone, 3700)).toEqual({ kind: 'target', index: 1 });
    expect(levelState(longLimit, 3600)).toEqual({ kind: 'past_stop' });
    expect(levelState(shortZone, 3960)).toEqual({ kind: 'past_stop' });
  });

  it('keeps a triggered breakout waiting while the price is short of its entry, even below its stop', () => {
    // The screenshot's case: price 3,716 under a breakout long's 3,872 stop.
    expect(levelState(longBreakout, 3716)).toMatchObject({ kind: 'waiting', price: 'below' });
    expect(levelState(longBreakout, 3950)).toMatchObject({ kind: 'waiting', price: 'above' });
  });

  it('draws nothing it cannot know', () => {
    expect(levelState(longLimit, null)).toEqual({ kind: 'no_price' });
    expect(levelState(longLimit, Number.NaN)).toEqual({ kind: 'no_price' });
  });
});

describe('levelState with the price the plan was written at', () => {
  // The EURUSD plan of 15 Dec, written with the price at 1.0740.
  const sellTheBounce: DeskSetup = {
    ...base, label: 'Sell the bounce', side: 'short', entry_low: 1.0845, entry_high: 1.089, stop: 1.0932, targets: [1.076, 1.07],
  };
  const breakdown: DeskSetup = {
    ...base, label: 'Breakdown short', side: 'short', entry_low: 1.0735, entry_high: 1.076, stop: 1.0805,
    targets: [1.0652, 1.0604], trigger: 'daily close below 1.0735',
  };

  it('keeps an entry the price has yet to reach waiting, though the price sits past its first target', () => {
    expect(levelState(sellTheBounce, 1.0741, 1.074)).toMatchObject({ kind: 'waiting', price: 'below' });
    // Without the reference the price alone would read as the target reached.
    expect(levelState(sellTheBounce, 1.0741)).toEqual({ kind: 'target', index: 1 });
  });

  it('reads a trigger setup in its zone as waiting for the trigger, not as entered', () => {
    expect(levelState(breakdown, 1.0741, 1.074)).toEqual({ kind: 'trigger' });
  });

  it("reads a move through the entry the trade's way as running toward the first target", () => {
    expect(levelState(breakdown, 1.07, 1.074)).toEqual({ kind: 'running', toward: 1 });
    expect(levelState(sellTheBounce, 1.0865, 1.074)).toEqual({ kind: 'in_zone' });
  });
});

describe('rail', () => {
  it('spans every level and the price, and places a value inside it', () => {
    const span = railSpan(longLimit, 3600);
    expect(span[0]).toBeLessThan(3600);
    expect(span[1]).toBeGreaterThan(3878);
    expect(railAt(3600, span)).toBeGreaterThan(0);
    expect(railAt(5000, span)).toBe(1);
  });
});

describe('rMultiples', () => {
  it('computes R from the middle of the entry zone, as the server does', () => {
    const filled: DeskSetup = { ...longLimit, entry_low: 3700, entry_high: null };
    expect(rMultiples(filled)).toEqual([1.86, 2.28]);
    expect(rMultiples({ ...filled, r_multiples: [9] })).toEqual([9]);
  });
});
