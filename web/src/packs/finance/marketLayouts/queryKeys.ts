import type { SeriesBasis } from '@/lib/bars/seriesBasis';

export const chartHistory = {
  all: ['finance', 'chartHistory'],
  selection: (user: string | null, key: string) => [...chartHistory.all, 'selection', user, key],
  layouts: (user: string | null) => [...chartHistory.all, 'layouts', user],
  revisions: (user: string | null, id?: string, revision?: number) =>
    [...chartHistory.all, 'revisions', user, id, revision],
  profileBars: (symbol: string, interval: string, from: string, to: string, chartTz?: string) =>
    [...chartHistory.all, 'profile', symbol, interval, from, to, chartTz],
  bars: (symbol: string, interval: string, days: number, chartTz?: string) =>
    [...chartHistory.all, 'bars', symbol, interval, days, chartTz],
  older: (symbols: string[], interval: string, before: number, bases: SeriesBasis[]) =>
    [...chartHistory.all, 'older', symbols, interval, before, bases],
};
