import { useEffect, useRef } from 'react';
import { savePref } from '../utils/prefs';

/**
 * Saves a chart preference when it changes, never the value it opened with: a
 * default written down as a choice would outlive a later change to the default.
 */
export function useSavePref(key: string, value: unknown): void {
  const saved = useRef(value);
  useEffect(() => {
    if (saved.current === value) return;
    saved.current = value;
    savePref(key, value);
  }, [key, value]);
}
