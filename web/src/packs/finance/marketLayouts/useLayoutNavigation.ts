import { useCallback, useLayoutEffect, useRef, useState } from 'react';
import { skipToken, useQuery, useQueryClient } from '@tanstack/react-query';
import { chartHistory } from './queryKeys';
import type { LogicalRange } from 'lightweight-charts';
import { userLocalStorage, useStorageUser } from '@/lib/userStorage';
import type { Layout } from './model.mjs';
import type { Selection } from './HistoryPanel';

// Switching between desktop and mobile remounts the entire page. Hold the
// selected dates briefly across that remount, scoped to one ticker and draft.
export function useLayoutSelection(key: string) {
  const client = useQueryClient();
  const user = useStorageUser();
  const { data = null } = useQuery<Selection | null>({
    queryKey: chartHistory.selection(user, key), queryFn: skipToken, gcTime: 2000,
  });
  const update = useCallback((period: Selection | null) => {
    client.setQueryData(chartHistory.selection(user, key), period);
  }, [client, user, key]);
  return [data, update] as const;
}

type WindowRange = { from: number; to: number };
export type Viewport = WindowRange & { manual: boolean };

type ManualWindow = { first: number; last: number; leftOffset: number; rightOffset: number };

export function useLayoutNavigation(layout: Layout, dates: readonly number[] | undefined, preset: WindowRange, identity: string) {
  const key = 'market-chart:sync:' + identity;
  const user = useStorageUser();
  const readPreference = () => ({ user, linked: userLocalStorage.getItem(key) !== 'false' });
  const [preference, setPreference] = useState(readPreference);
  if (user !== preference.user) setPreference(readPreference());
  const linked = preference.linked;
  const driverRef = useRef<number | null>(null);
  const [cursor, setCursor] = useState<{ index: number; time: number } | null>(null);
  const [active, setActive] = useState(0);
  // A rebuild can add or remove sessions between the two visible edges.
  const [windows, setWindows] = useState<(ManualWindow | undefined)[]>([]);
  const views = layout.panes.map((_, i): Viewport => {
    const w = windows[i];
    if (!w || !dates?.length) return { ...preset, manual: false };
    const first = dates.indexOf(w.first);
    const last = dates.indexOf(w.last, first);
    // Use the selected preset until both requested sessions are available.
    if (first < 0 || last < 0) return { ...preset, manual: false };
    return { from: first + w.leftOffset, to: last + w.rightOffset, manual: true };
  });

  useLayoutEffect(() => {
    // Data replacement can emit an intermediate range before the chart
    // applies the adjusted indices. It isn't a navigation gesture.
    driverRef.current = null;
  }, [dates]);

  const reset = useCallback(() => {
    driverRef.current = null;
    setWindows([]);
    setCursor(null);
    setActive(0);
  }, []);
  function toggle() {
    driverRef.current = null;
    setCursor(null);
    if (!linked) setWindows(layout.panes.map(() => windows[active]));
    setPreference({ user, linked: !linked });
    userLocalStorage.setItem(key, String(!linked));
  }
  function navigate(index: number, range: LogicalRange) {
    if (!dates?.length) return;
    // Match the dates reported to chat. Keep partial bars and whitespace
    // relative to their own edge, even when zoomed to less than one bar.
    const first = Math.max(0, Math.min(dates.length - 1, Math.ceil(range.from)));
    const last = Math.max(first, Math.min(dates.length - 1, Math.floor(range.to)));
    const next = {
      first: dates[first], last: dates[last],
      leftOffset: range.from - first, rightOffset: range.to - last,
    };
    setActive(index);
    setWindows(prev => layout.panes.map((_, i) => linked || index === i ? next : prev[i]));
  }
  const hover = useCallback((index: number, time: number | null) => {
    setCursor(prev => time == null ? (prev?.index === index ? null : prev)
      : prev?.index === index && prev.time === time ? prev : { index, time });
  }, []);
  return { linked, toggle, views, windows, active, cursor, hover, driverRef, navigate, reset };
}
