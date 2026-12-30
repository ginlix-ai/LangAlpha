import { PriceScaleMode } from 'lightweight-charts';
import * as z from 'zod/mini';

import { readSavedJson } from '@/lib/savedJson';
import { userLocalStorage } from '@/lib/userStorage';
import { candleTypes, volumeTypes } from '@/packs/finance/marketLayouts/model.mjs';
import { MA_CONFIGS } from './chartConstants';

// --- localStorage persistence helpers (shared across MarketView components) ---
const STORAGE_PREFIX = 'market-chart:';

/** The saved value, or `fallback` when there is none or it is not what `schema` says. */
export function loadPref<S extends z.core.$ZodType>(key: string, schema: S, fallback: z.output<S>): z.output<S> {
  const saved = readSavedJson(() => userLocalStorage.getItem(STORAGE_PREFIX + key), schema);
  return saved === undefined ? fallback : saved;
}

export function savePref(key: string, value: unknown): void {
  userLocalStorage.setItem(STORAGE_PREFIX + key, JSON.stringify(value));
}

// The chart's own settings, for it to read and the snapshot page's writer to be held to.
const isDistinct = (values: readonly unknown[]) => new Set(values).size === values.length;
/** Only averages the chart has a line for: another would be fetched for and never drawn. */
export const maPeriodsPref = z.array(z.literal(MA_CONFIGS.map(({ period }) => period))).check(z.refine(isDistinct));
export const priceScaleModePref = z.enum(PriceScaleMode);
export const priceStylePref = z.object({
  candle: z.catch(z.enum(candleTypes), 'standard'),
  volumeOverlays: z.catch(z.array(z.enum(volumeTypes)).check(z.refine(isDistinct)), ['session']),
});
export const overlayVisibilityPref = z.object({
  earnings: z.catch(z.boolean(), false),
  grades: z.catch(z.boolean(), false),
  priceTargets: z.catch(z.boolean(), false),
});

const rsiPeriod = z.int().check(z.minimum(2), z.maximum(200));
const rsiPref = z.object({
  period: z.catch(rsiPeriod, 14),
  shown: z.catch(z.boolean(), false),
});
export type RsiPref = z.infer<typeof rsiPref>;

/**
 * RSI is off until the user turns it on. The chart used to write its old
 * default, on, to `showRsi` just by opening, so that key alone says nothing
 * about what the user wants. A period other than 14 was picked by hand, so
 * that chart keeps its RSI.
 */
export function loadRsiPref(): RsiPref {
  const saved = loadPref('rsi', z.nullable(rsiPref), null);
  if (saved) return saved;
  const period = loadPref('rsiPeriod', rsiPeriod, 14);
  return { period, shown: period !== 14 && loadPref('showRsi', z.boolean(), true) };
}
