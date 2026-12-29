import * as z from 'zod/mini';

import { userLocalStorage } from '@/lib/userStorage';

// --- localStorage persistence helpers (shared across MarketView components) ---
const STORAGE_PREFIX = 'market-chart:';

export function loadPref<T>(key: string, fallback: T): T {
  const raw = userLocalStorage.getItem(STORAGE_PREFIX + key);
  try {
    return raw !== null ? (JSON.parse(raw) as T) : fallback;
  } catch { return fallback; }
}

export function savePref(key: string, value: unknown): void {
  userLocalStorage.setItem(STORAGE_PREFIX + key, JSON.stringify(value));
}

const rsiPref = z.object({
  period: z.catch(z.int().check(z.minimum(2), z.maximum(200)), 14),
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
  const saved = rsiPref.safeParse(loadPref('rsi', null));
  if (saved.success) return saved.data;
  const old = rsiPref.safeParse({ period: loadPref('rsiPeriod', 14), shown: loadPref('showRsi', true) });
  return old.success && old.data.period !== 14 ? old.data : { period: 14, shown: false };
}
