/**
 * WS write-through into the unified quote cache.
 *
 * Real-time WS frames carry live price/change; push them into ['quote', SYMBOL]
 * so REST and WS agree and every quote consumer sees the live value. Only the
 * fields the WS frame actually carries are merged — name, previous_close, day
 * OHLC/volume and any other REST-authored fields are preserved.
 *
 * Guard: we only merge into an entry that already exists (prev !== undefined).
 * A WS frame must never *seed* a fresh entry, or it would create a partial,
 * `previous_close`-less row that reads as fresh and suppresses the initial REST
 * fetch. Symbols get their first quote from REST; WS only keeps it live.
 */
import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { stockKey, type QuoteRow } from './quoteBatcher';

/** The live fields a WS aggregate frame contributes. A null change (no
 *  previous close to measure it against) leaves the row's own pair alone. */
export interface WsQuoteFields {
  price: number;
  change: number | null;
  changePercent: number | null;
  /** The frame printed outside the regular session (overnight, pre-market or after-hours). */
  extended?: boolean;
  liveTrade?: QuoteRow['liveTrade'];
}

/**
 * The regular close of a row that quotes the regular session alone
 * (`regular_only`): its own `regular_close`, else its price, which such a row
 * prints at the close until an extended-hours tick replaces it.
 */
export function regularOnlyClose(row: QuoteRow | null | undefined): number | null {
  if (row?.regular_only !== true) return null;
  return row.regular_close ?? row.price ?? null;
}

/**
 * A `regular_only` row keeps its price as its regular close (`sessionSplit`
 * reads it so), so an extended tick that replaces the price pins the close
 * first. A regular-session tick is the session's price itself and drops the
 * pin, so the next close is pinned from the last regular print.
 */
function pinRegularClose(row: QuoteRow, extended: boolean): QuoteRow {
  if (row.regular_only !== true) return row;
  if (extended) return { ...row, regular_close: regularOnlyClose(row) };
  const { regular_close: _pinned, ...rest } = row;
  return rest;
}

/**
 * Merge live WS fields into an existing ['quote', SYMBOL] entry. No-op if no
 * entry exists yet. Exported (rather than inlined) so the merge is unit-tested
 * independently of the WS transport.
 */
export function writeQuoteFromWs(
  queryClient: QueryClient,
  symbol: string,
  fields: WsQuoteFields,
): void {
  const key = stockKey(symbol);
  if (!key) return;
  queryClient.setQueryData<QuoteRow | null>(queryKeys.quote.detail(key), (prev) => {
    // undefined = nobody watching; null = REST resolved "unknown symbol".
    // Neither may be seeded into a partial, previous_close-less row.
    // Undefined leaves the entry be. Handing `prev` back is a write to the cache,
    // which renders its readers and dates an old price as confirmed by a tick
    // older than it.
    if (prev == null) return undefined;
    if (fields.liveTrade && fields.liveTrade.timestamp < (prev.liveTrade?.timestamp ?? prev.as_of ?? 0)) return undefined;
    const base: QuoteRow = pinRegularClose(prev, fields.extended === true);
    return {
      ...base,
      symbol: base.symbol ?? key,
      price: fields.price,
      ...(fields.liveTrade && { liveTrade: fields.liveTrade }),
      // A frame is a minute aggregate: its close is the row's last minute close,
      // which an extended-hours row prints as its session price.
      last_minute_close: fields.price,
      ...(fields.change != null && fields.changePercent != null
        ? { change: fields.change, change_percent: fields.changePercent }
        : {}),
    };
  });
}
