import type { SeriesBasis } from '@/lib/bars/seriesBasis';

export const chartHistory = {
  all: ['finance', 'chartHistory'],
  selection: (user: string | null, key: string) => [...chartHistory.all, 'selection', user, key],
  layouts: (user: string | null) => [...chartHistory.all, 'layouts', user],
  revisions: (user: string | null, id?: string, revision?: number) =>
    [...chartHistory.all, 'revisions', user, id, revision],
  profileBars: (symbol: string, interval: string, from: string, to: string) =>
    [...chartHistory.all, 'profile', symbol, interval, from, to],
  daily: (symbol: string, days: number) => [...chartHistory.all, '1day', symbol, days],
  older: (symbols: string[], before: number, bases: SeriesBasis[]) => [...chartHistory.all, 'older', symbols, before, bases],
};
