import { createContext, useContext } from 'react';
import type { PackThreadReadings } from '@/packs/wire';

/**
 * What the thread's surfaces read live beside its status, from a pack's
 * provider around the thread: the tray's chips, a wakeup's row.
 */
export interface ThreadReadings extends PackThreadReadings {
  /** The price a price wakeup's distance is read at, which follows its
   *  ticker closer than the listing; null for the monitor's own reading. */
  wakeupPrice(symbol: string): number | null;
}

const NO_READINGS: ThreadReadings = { wakeupPrice: () => null };

export const ThreadReadingsContext = createContext<ThreadReadings>(NO_READINGS);

export function useThreadReadings(): ThreadReadings {
  return useContext(ThreadReadingsContext);
}
