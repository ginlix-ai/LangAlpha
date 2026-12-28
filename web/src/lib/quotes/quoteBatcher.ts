/**
 * quoteBatcher — coalescing batcher for the unified per-symbol quote cache.
 *
 * Components request quotes per symbol (via the useQuote/useQuotes hooks, whose
 * queryFn delegates here). Requests that land within a short window (~50ms)
 * coalesce into ONE batch snapshot request — stocks and indexes batched
 * separately, since they hit different endpoints. The response fans out
 * per-symbol into the React Query cache under ['quote', SYMBOL] via
 * setQueryData, so every widget showing that symbol shares one cache entry
 * (kills Context bug #8: overlapping watchlists never sharing a quote).
 *
 * Key = uppercase requested spelling (indexes stripped of a leading '^').
 * This is interim until Phase 4 re-keys the cache on the canonical
 * instrument_key. A row may show a different spelling than the one asked for
 * (`600519.SS` asked, `600519.SH` shown); its `requested` list names the
 * asked spellings, so each lands under the key its consumer holds.
 *
 * In-flight dedup: a symbol already being fetched in the current window is not
 * re-requested — the pending promise is returned instead. Unknown/unresolvable
 * symbols (dropped from the batch response) resolve to `null`, so consumers
 * surface `quote === undefined` without crashing. A failed batch rejects, as
 * does one that leaves out a symbol already holding a row: React Query then
 * keeps that row and its `dataUpdatedAt`, so a refresh that did not happen
 * never passes for one that did.
 */
import type { QueryClient } from '@tanstack/react-query';
import { fetchSnapshotBatch } from './snapshotApi';
import { snapshotRowSpellings } from './quoteAdapters';
import { normalizeIndexKey } from '@/lib/marketUtils';
import { queryKeys } from '@/lib/queryKeys';
import { asQuoteTier } from '@/lib/freshness';
import type { SnapshotData } from '@/types/market';

/** The canonical quote row: the snapshot endpoints' wire row, with its tier
 *  narrowed once here so a reader never meets an undeclared tier string. */
export type QuoteRow = SnapshotData & {
  requestedAt?: number;
  snapshotPrice?: number | null;
  liveTrade?: { timestamp: number; receivedAt?: number; price: number; high?: number; low?: number };
};

/** Coalescing window. Kept short so the first paint isn't visibly delayed while
 *  still wide enough for co-mounted widgets to batch into one request. */
export const BATCH_WINDOW_MS = 50;

/** Cache-key spelling for a stock: trimmed + uppercased. */
export function stockKey(symbol: string): string {
  return String(symbol ?? '').trim().toUpperCase();
}

/** Cache-key spelling for an index: trimmed, leading '^' stripped, uppercased. */
export const indexKey = normalizeIndexKey;

/** Normalize a symbol to its ['quote', KEY] cache-key spelling. */
export function quoteKey(symbol: string, isIndex = false): string {
  return isIndex ? indexKey(symbol) : stockKey(symbol);
}

/** Prefixed, so a stock and an index sharing a spelling (a ticker equal to an index alias) never collide. */
const flightKeyOf = (key: string, isIndex: boolean): string => (isIndex ? 'i:' : 's:') + key;

/**
 * A snapshot answer laid under a streamed trade newer than it, which would
 * otherwise go back to an older price until the next one. The trade keeps what
 * a tick writes (`writeQuoteFromWs`); the snapshot brings the rest. One with
 * another previous close starts a session the trade's change was not measured
 * in, so it stands whole.
 */
function underNewerTrade(row: QuoteRow, held: QuoteRow | null | undefined): QuoteRow {
  // `as_of` may be a later bid or ask than the trade the price is from.
  const printed = row.last_trade_at ?? row.as_of;
  if (!held?.liveTrade || printed == null || held.liveTrade.timestamp <= printed) return row;
  if (row.previous_close !== held.previous_close) return row;
  return {
    ...row,
    price: held.price,
    change: held.change,
    change_percent: held.change_percent,
    last_minute_close: held.last_minute_close,
    liveTrade: held.liveTrade,
    // An extended-hours trade pinned the close, which this row's own price is.
    ...(row.regular_only === true && held.regular_close != null && { regular_close: row.regular_close ?? row.price }),
  };
}

interface Deferred {
  resolve: (row: QuoteRow | null) => void;
  reject: (err: unknown) => void;
}

/**
 * One batcher instance per QueryClient (see getQuoteBatcher). Bound to a client
 * so the fan-out writes into that client's cache — this also keeps tests fully
 * isolated, since each test spins up a fresh QueryClient.
 */
export class QuoteBatcher {
  private readonly queryClient: QueryClient;
  private pendingStocks = new Map<string, Deferred>();
  private pendingIndexes = new Map<string, Deferred>();
  private readonly inFlight = new Map<string, Promise<QuoteRow | null>>();
  /** When each flight key last had an answer from REST, a failed one included. */
  private readonly answeredAt = new Map<string, number>();
  private timer: ReturnType<typeof setTimeout> | null = null;

  constructor(queryClient: QueryClient) {
    this.queryClient = queryClient;
  }

  /** Request a single symbol's quote. Coalesces into the next batch flush. */
  request(symbol: string, opts: { isIndex?: boolean } = {}): Promise<QuoteRow | null> {
    const isIndex = !!opts.isIndex;
    const key = quoteKey(symbol, isIndex);
    const flightKey = flightKeyOf(key, isIndex);

    const existing = this.inFlight.get(flightKey);
    if (existing) return existing;

    const promise = new Promise<QuoteRow | null>((resolve, reject) => {
      const pool = isIndex ? this.pendingIndexes : this.pendingStocks;
      pool.set(key, { resolve, reject });
    });
    this.inFlight.set(flightKey, promise);
    this.schedule();
    return promise;
  }

  /** Time since REST last answered for a symbol, which a tick's write to its row leaves alone. */
  sinceAnswer(symbol: string, isIndex = false): number {
    const at = this.answeredAt.get(flightKeyOf(quoteKey(symbol, isIndex), isIndex));
    return at === undefined ? 0 : Date.now() - at;
  }

  private schedule(): void {
    if (this.timer != null) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.flush();
    }, BATCH_WINDOW_MS);
  }

  private async flush(): Promise<void> {
    const stocks = this.pendingStocks;
    const indexes = this.pendingIndexes;
    this.pendingStocks = new Map();
    this.pendingIndexes = new Map();
    await Promise.all([
      this.flushGroup(stocks, false),
      this.flushGroup(indexes, true),
    ]);
  }

  private async flushGroup(pool: Map<string, Deferred>, isIndex: boolean): Promise<void> {
    const keys = [...pool.keys()];
    if (keys.length === 0) return;

    const byKey = new Map<string, QuoteRow>();
    try {
      const requestedAt = Date.now();
      const resp = await fetchSnapshotBatch(isIndex ? 'indexes' : 'stocks', keys);
      const list = resp?.snapshots || resp?.results || resp?.data || [];
      if (Array.isArray(list)) {
        for (const wire of list) {
          if (wire && wire.symbol != null) {
            const row: QuoteRow = { ...wire, tier: asQuoteTier(wire.tier) };
            if (row.as_of) {
              row.snapshotPrice = row.price;
              const key = quoteKey(String(row.symbol), isIndex);
              const previous = this.queryClient.getQueryData<QuoteRow>(queryKeys.quote.detail(key));
              // Re-reading the same print does not make it newer than a corrected candle.
              row.requestedAt = previous?.as_of === row.as_of ? previous.requestedAt ?? requestedAt : requestedAt;
            }
            for (const spelling of snapshotRowSpellings(row)) {
              byKey.set(quoteKey(String(spelling), isIndex), row);
            }
          }
        }
      }
    } catch (err) {
      for (const [key, deferred] of pool) this.settle(key, isIndex, deferred, { error: err });
      return;
    }

    for (const [key, deferred] of pool) {
      const row = byKey.get(key);
      const held = this.queryClient.getQueryData<QuoteRow | null>(queryKeys.quote.detail(key));
      // A batch can leave out a symbol it answered last time. Blanking the
      // known price would empty a holding's row and take it out of its
      // portfolio's total; keeping it as if refreshed would hide its age.
      if (!row && held) {
        this.settle(key, isIndex, deferred, { error: new Error(`No quote for ${key} in this refresh`) });
        continue;
      }
      // Missing / unknown symbol → null (not undefined): React Query rejects an
      // `undefined` queryFn result, and the hooks map null → `quote: undefined`.
      const value: QuoteRow | null = row ? underNewerTrade(row, held) : null;
      this.queryClient.setQueryData(queryKeys.quote.detail(key), value);
      // A row shown under another spelling also seeds that key, so a page
      // adopting the shown spelling lands on a warm entry.
      const shown = value ? quoteKey(String(value.symbol), isIndex) : key;
      if (shown !== key && !pool.has(shown)) {
        // Before the row lands, which schedules its next poll.
        this.answeredAt.set(flightKeyOf(shown, isIndex), Date.now());
        this.queryClient.setQueryData<QuoteRow | null>(queryKeys.quote.detail(shown), (prev) => (row ? underNewerTrade(row, prev) : null));
      }
      this.settle(key, isIndex, deferred, { value });
    }
  }

  private settle(key: string, isIndex: boolean, deferred: Deferred, outcome: { value: QuoteRow | null } | { error: unknown }): void {
    const flightKey = flightKeyOf(key, isIndex);
    this.inFlight.delete(flightKey);
    this.answeredAt.set(flightKey, Date.now());
    if ('error' in outcome) deferred.reject(outcome.error);
    else deferred.resolve(outcome.value);
  }
}

const batchers = new WeakMap<QueryClient, QuoteBatcher>();

/** Get (or lazily create) the batcher bound to a QueryClient. */
export function getQuoteBatcher(queryClient: QueryClient): QuoteBatcher {
  let batcher = batchers.get(queryClient);
  if (!batcher) {
    batcher = new QuoteBatcher(queryClient);
    batchers.set(queryClient, batcher);
  }
  return batcher;
}
