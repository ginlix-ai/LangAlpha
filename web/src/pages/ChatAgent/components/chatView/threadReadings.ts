import { createContext, createElement, useContext, useMemo, type ComponentType } from 'react';
import { PackClash } from '@/packs/types';
import type { ThreadReadingsProps } from '@/packs/slots/chatView';
import type { PackThreadReadings } from '@/packs/wire';

/**
 * What the thread's surfaces read live beside its status, from a pack's
 * provider around the thread: the tray's chips, a wakeup's row. Nothing
 * without one.
 */
export type ThreadReadings = PackThreadReadings;

const NO_READINGS: ThreadReadings = {};

const ThreadReadingsContext = createContext<ThreadReadings>(NO_READINGS);

export function useThreadReadings(): ThreadReadings {
  return useContext(ThreadReadingsContext);
}

const reported = new Set<string>();

/**
 * The provider a pack's thread provider hands its readings to, bound to the
 * keys the pack declares, which no other pack holds (`PackThreadProviders`
 * claims them at load). Each adds to what the packs around it supply, so the
 * surfaces read one value. A key the pack did not declare is a `PackClash`
 * in a development build or a test; a production build drops it and reports
 * it once rather than break the thread.
 */
export function threadReadingsProvider(pack: string, keys: readonly string[]): ComponentType<ThreadReadingsProps> {
  const declared = new Set(keys);
  function Readings({ value, children }: ThreadReadingsProps) {
    const outer = useContext(ThreadReadingsContext);
    const merged = useMemo(() => {
      let own: ThreadReadings = value;
      const stray = Object.keys(value).filter((key) => !declared.has(key));
      if (stray.length) {
        const clash = new PackClash(`thread readings: ${pack} supplies "${stray.join('", "')}", which it does not declare`);
        if (import.meta.env.DEV) throw clash;
        if (!reported.has(clash.message)) {
          reported.add(clash.message);
          console.error(clash);
        }
        own = Object.fromEntries(Object.entries(value).filter(([key]) => declared.has(key)));
      }
      return outer === NO_READINGS ? own : { ...outer, ...own };
    }, [outer, value]);
    return createElement(ThreadReadingsContext, { value: merged }, children);
  }
  return Readings;
}
