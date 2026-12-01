import { createContext, useContext } from 'react';
import type { PackThreadReadings } from '@/packs/wire';

/**
 * What the thread's surfaces read live beside its status, from a pack's
 * provider around the thread: the tray's chips, a wakeup's row. Nothing
 * without one.
 */
export type ThreadReadings = PackThreadReadings;

const NO_READINGS: ThreadReadings = {};

export const ThreadReadingsContext = createContext<ThreadReadings>(NO_READINGS);

export function useThreadReadings(): ThreadReadings {
  return useContext(ThreadReadingsContext);
}
