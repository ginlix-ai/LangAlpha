import { useCallback, useLayoutEffect, useRef, useState } from 'react';
import { skipToken, useQuery, useQueryClient } from '@tanstack/react-query';
import { chartHistory } from './queryKeys';
import type { LogicalRange } from 'lightweight-charts';
import { userLocalStorage, useStorageUser } from '@/lib/userStorage';
import type { Timeframe } from '@/lib/bars/chartId';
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

type ManualWindow = { timeframe: Timeframe; first: number; last: number; leftOffset: number; rightOffset: number };

export type PaneAxis = { timeframe: Timeframe; dates?: readonly number[]; end?: number; preset: WindowRange };

export function useLayoutNavigation(axes: PaneAxis[], identity: string) {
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
  // On joining a linked axis, take the window of a pane already on it.
  // Never reuse the numeric offsets or cursor from the previous interval.
  const intervals = axes.map(a => a.timeframe);
  const [previousIntervals, setPreviousIntervals] = useState(intervals);
  if (intervals.some((tf, i) => tf !== previousIntervals[i])) {
    setPreviousIntervals(intervals);
    setCursor(null);
    setWindows(intervals.map((tf, i) => {
      if (tf === previousIntervals[i]) return windows[i];
      const peer = intervals.findIndex((next, j) => next === tf && previousIntervals[j] === tf);
      return linked && peer >= 0 ? windows[peer] : undefined;
    }));
  }
  const views = axes.map(({ dates, preset, timeframe, end }, i): Viewport => {
    const w = windows[i];
    if (w?.timeframe !== timeframe || !dates?.length) return { ...preset, manual: false };
    const first = dates.indexOf(w.first);
    const last = dates.indexOf(w.last, first);
    // Use the selected preset until both requested sessions are available.
    if (first < 0 || last < 0 || last >= (end ?? dates.length)) return { ...preset, manual: false };
    return { from: first + w.leftOffset, to: last + w.rightOffset, manual: true };
  });

  const previous = useRef(axes);
  useLayoutEffect(() => {
    // Data replacement can emit an intermediate range before the chart
    // applies the adjusted indices. It isn't a navigation gesture.
    const i = driverRef.current;
    if (i != null && (previous.current[i]?.timeframe !== axes[i]?.timeframe ||
        previous.current[i]?.dates !== axes[i]?.dates || previous.current[i]?.end !== axes[i]?.end)) {
      driverRef.current = null;
    }
    previous.current = axes;
  });

  const reset = useCallback((timeframe?: Timeframe) => {
    driverRef.current = null;
    setWindows(prev => timeframe ? prev.map(w => w?.timeframe === timeframe ? undefined : w) : []);
    setCursor(null);
    if (!timeframe) setActive(0);
  }, []);
  function toggle() {
    driverRef.current = null;
    setCursor(null);
    if (!linked) setWindows(axes.map(({ timeframe }) =>
      axes[active].timeframe === timeframe ? windows[active] : windows.find(w => w?.timeframe === timeframe)));
    setPreference({ user, linked: !linked });
    userLocalStorage.setItem(key, String(!linked));
  }
  function navigate(index: number, range: LogicalRange) {
    const { dates, timeframe, end } = axes[index];
    if (!dates?.length) return;
    // Match the dates reported to chat. Keep partial bars and whitespace
    // relative to their own edge, even when zoomed to less than one bar.
    const first = Math.max(0, Math.min((end ?? dates.length) - 1, Math.ceil(range.from)));
    const last = Math.max(first, Math.min((end ?? dates.length) - 1, Math.floor(range.to)));
    const next = {
      timeframe, first: dates[first], last: dates[last],
      leftOffset: range.from - first, rightOffset: range.to - last,
    };
    setActive(index);
    setWindows(prev => axes.map((axis, i) => (linked && axis.timeframe === timeframe) || index === i ? next : prev[i]));
  }
  const hover = useCallback((index: number, time: number | null) => {
    setCursor(prev => time == null ? (prev?.index === index ? null : prev)
      : prev?.index === index && prev.time === time ? prev : { index, time });
  }, []);
  return { linked, toggle, setActive, views, windows, active, cursor, hover, driverRef, navigate, reset };
}
