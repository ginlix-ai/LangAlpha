/**
 * useQuote / useQuotes — the unified frontend quote layer.
 *
 * Every symbol lives under a single React Query entry (['quote', SYMBOL]), so
 * overlapping watchlists / portfolios / charts share one cache entry and one
 * poll instead of each fetching its own overlapping batch. The queryFn delegates
 * to the coalescing batcher, which merges concurrent same-window requests into
 * one HTTP call and fans the result back out across the per-symbol keys.
 *
 * Missing rows (unknown/unresolvable symbols the backend drops) surface as
 * `quote === undefined`, not an error. A refresh that failed is an error, which
 * keeps the last row on screen and its `dataUpdatedAt` where it was.
 */
import { useCallback, useMemo } from 'react';
import { focusManager, queryOptions, useQueries, useQueryClient, type Query, type QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { useStableArray } from '@/hooks/useStableArray';
import { getQuoteBatcher, quoteKey, type QuoteRow } from './quoteBatcher';

export interface UseQuotesOptions {
  /** Route through the index snapshot endpoint (and strip a leading '^'). */
  isIndex?: boolean;
  /** Disable fetching entirely (e.g. no symbol selected yet). */
  enabled?: boolean;
  /** Freshness window. Defaults to the 30s cadence the widgets used. */
  staleTime?: number;
  /** Background poll cadence. Defaults to 60s; pass `false` to disable. */
  refetchInterval?: number | false;
  /**
   * Whether a streamed trade renders the reader. Off for a long list that
   * renders a few times a second for its trades already (`coalesce` in
   * useMarketDataWS): it reads the newest rows whenever it renders, and still
   * renders for an answered poll.
   */
  followTicks?: boolean;
}

export interface UseQuotesResult {
  /** Normalized-key → quote row (undefined when the symbol has no quote). */
  quotes: Record<string, QuoteRow | undefined>;
  /** Normalized-key → no answer yet (never fetched, or its first fetch in flight), as opposed to no quote to be had. */
  pending: Record<string, boolean>;
  isLoading: boolean;
  isFetching: boolean;
  refetch: () => void;
}

/** Whether two lists hold the very same items. */
const same = (a: readonly unknown[], b: readonly unknown[]) => a.length === b.length && a.every((x, i) => x === b[i]);

const DEFAULT_STALE_MS = 30_000;
const DEFAULT_REFETCH_MS = 60_000;
/** How soon to look again at a poll that is due but must wait: its read is out, or the tab is hidden. */
const HELD_POLL_MS = 1_000;

/** One quote row's query, shared by the hooks and by readers outside React that must hit the same entry. */
export function quoteQueryOptions(
  queryClient: QueryClient,
  key: string,
  { isIndex = false, staleTime = DEFAULT_STALE_MS }: { isIndex?: boolean; staleTime?: number } = {},
) {
  return queryOptions({
    queryKey: queryKeys.quote.detail(key),
    queryFn: () => getQuoteBatcher(queryClient).request(key, { isIndex }),
    staleTime,
  });
}

/**
 * How long until a quote's next poll, counted from its last read. A tick writes
 * to the row, which restarts React Query's timer, so a fixed interval would
 * never poll a symbol that trades every second.
 */
function untilPoll(query: Pick<Query, 'state'>, every: number, sinceAnswer: number): number {
  const left = every - sinceAnswer;
  if (left > 0) return left;
  // Zero would turn the poll off.
  return query.state.fetchStatus === 'idle' && focusManager.isFocused() ? 1 : HELD_POLL_MS;
}

/**
 * Subscribe to quotes for a set of symbols. Symbols are normalized + de-duped;
 * each distinct key becomes one shared React Query entry.
 */
export function useQuotes(symbols: string[], options: UseQuotesOptions = {}): UseQuotesResult {
  const {
    isIndex = false,
    enabled = true,
    staleTime = DEFAULT_STALE_MS,
    refetchInterval = DEFAULT_REFETCH_MS,
    followTicks = true,
  } = options;
  const queryClient = useQueryClient();

  // By content: a caller that builds its list as it renders still gets the same `quotes` back.
  const keys = useStableArray(useMemo(() => {
    const seen = new Set<string>();
    const out: string[] = [];
    for (const s of symbols || []) {
      const k = quoteKey(s, isIndex);
      if (k && !seen.has(k)) {
        seen.add(k);
        out.push(k);
      }
    }
    return out;
  }, [symbols, isIndex]), same);

  // No `combine`: React Query runs it, and compares its whole answer with the
  // last, for every row written, so a tick across a list of N costs N squared.
  // Gathered here instead, once a render, and kept while no row changed.
  const results = useQueries({
    queries: keys.map((key) => ({
      ...quoteQueryOptions(queryClient, key, { isIndex, staleTime }),
      enabled,
      refetchInterval: enabled && refetchInterval !== false
        ? (query: Pick<Query, 'state'>) => untilPoll(query, refetchInterval, getQuoteBatcher(queryClient).sinceAnswer(key, isIndex))
        : (false as const),
      refetchIntervalInBackground: false,
      // While a row holds a trade, only what a trade leaves as it was: a row no
      // socket prices can also be written by a poll under another spelling.
      ...(!followTicks && {
        notifyOnChangeProps: () => (queryClient.getQueryData<QuoteRow | null>(queryKeys.quote.detail(key))?.liveTrade
          ? ['status' as const, 'fetchStatus' as const] : 'all' as const),
      }),
    })),
  });
  const rows = useStableArray(results.map((r) => r.data), same);
  const pendings = useStableArray(results.map((r) => r.status === 'pending'), same);
  const quotes = useMemo(() => Object.fromEntries(keys.map((k, i) => [k, rows[i] ?? undefined])), [keys, rows]);
  const pending = useMemo(() => Object.fromEntries(keys.map((k, i) => [k, pendings[i]])), [keys, pendings]);
  const isLoading = results.some((r) => r.isLoading);
  const isFetching = results.some((r) => r.isFetching);

  const refetch = useCallback(() => {
    keys.forEach((key) => {
      void queryClient.refetchQueries({ queryKey: queryKeys.quote.detail(key) });
    });
  }, [keys, queryClient]);

  return { quotes, pending, isLoading, isFetching, refetch };
}

export interface UseQuoteOptions extends UseQuotesOptions {}

export interface UseQuoteResult {
  quote: QuoteRow | undefined;
  isLoading: boolean;
  isFetching: boolean;
  refetch: () => void;
}

/** Single-symbol convenience wrapper over useQuotes. */
export function useQuote(symbol: string | null | undefined, options: UseQuoteOptions = {}): UseQuoteResult {
  const enabled = (options.enabled ?? true) && !!symbol;
  const list = useMemo(() => (symbol ? [symbol] : []), [symbol]);
  const { quotes, isLoading, isFetching, refetch } = useQuotes(list, { ...options, enabled });
  const key = symbol ? quoteKey(symbol, options.isIndex) : '';
  return { quote: key ? quotes[key] : undefined, isLoading, isFetching, refetch };
}
