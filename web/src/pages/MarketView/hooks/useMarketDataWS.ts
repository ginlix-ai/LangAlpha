/**
 * useMarketDataWS — WebSocket hook for real-time market data from the market data service
 * via the langalpha proxy endpoint.
 *
 * Returns:
 *   prices          Map<symbol, PriceUpdate>
 *   connectionStatus  'connecting' | 'connected' | 'disconnected' | 'reconnecting' | 'disabled'
 *   subscribe(symbols, options?)    subscribe to symbol aggregates
 *   unsubscribe(symbols, options?)  unsubscribe, with the options it subscribed with
 */
import { useState, useRef, useCallback, useEffect } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { getMarketDataWSUrl } from '../utils/api';
import { getAccessToken } from '@/lib/authToken';
import { regularOnlyClose, writeQuoteFromWs } from '@/lib/quotes';
import { stockKey, type QuoteRow } from '@/lib/quotes/quoteBatcher';
import { queryKeys } from '@/lib/queryKeys';
import { timezoneForSymbol, usClassShare } from '@/lib/bars/exchanges';
import { getExtendedHoursType, venueTradeDate } from '@/lib/bars/marketSession';
import { utcMsToChartSec } from '@/lib/utils';
// Reconnect parameters
const INITIAL_BACKOFF_MS = 1000;
const MAX_BACKOFF_MS = 30000;
const BACKOFF_MULTIPLIER = 2;
const STALE_TIMEOUT_MS = 45000; // close if no message in 45s
const HIDDEN_CLOSE_DELAY_MS = 60000; // close 60s after page hidden
// A print older than this is no longer live: the socket stays up on
// keepalives after the close, so its being connected says nothing about data.
const TICK_MAX_AGE_MS = 5 * 60000;
const TICK_SWEEP_MS = 30000;
// A list's prices are published together at most this often, and no sooner than
// it takes a burst of them to arrive: a feed sends each second's prints at once.
const LIST_PUBLISH_MS = 250;
const LIST_GATHER_MS = 50;

// The feed spells a US class share as Massive does (BRK.B) whichever spelling
// subscribed to it (BRK-B), so a print belongs to each subscribed spelling.
function subscribedSpellings(subscribed: Map<string, number>, symbol: string): string[] {
  const share = usClassShare(symbol);
  if (!share) return [symbol];
  const spellings = [share.join('.'), share.join('-')].filter((s) => subscribed.has(s));
  return spellings.length > 0 ? spellings : [symbol];
}

export interface BarData {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

export interface PriceUpdate {
  symbol: string;
  price: number;
  /** The day's regular-session open, high and low; null until a source states them. */
  open: number | null;
  high: number | null;
  low: number | null;
  close: number;
  volume: number;
  /** Against the previous close; null when the symbol's quote row states none. */
  change: number | null;
  changePercent: number | null;
  timestamp: number;
  receivedAt?: number;
  barData: BarData;
}

export type ConnectionStatus = 'connecting' | 'connected' | 'disconnected' | 'reconnecting' | 'disabled';
export type DataLevel = 'second' | 'minute' | null;

export interface SubscribeOptions {
  /**
   * For a list of many symbols: `prices` takes their prints together, a few
   * times a second. It renders every reader, the page around the list included,
   * so 200 symbols printing once a second would ask for 200 renders of all of
   * it. A symbol that anything else subscribes to, such as the one on the
   * chart, is still published as it prints. The quote cache has every print at
   * once: a list reads its rows with `followTicks` off (`useQuotes`).
   */
  coalesce?: boolean;
}

export interface UseMarketDataWSReturn {
  prices: Map<string, PriceUpdate>;
  connectionStatus: ConnectionStatus;
  dataLevel: DataLevel;
  langalphaDataEnabled: boolean;
  subscribe: (symbols: string[], options?: SubscribeOptions) => void;
  unsubscribe: (symbols: string[], options?: SubscribeOptions) => void;
}

/** One aggregate as the feed sent it, with the subscribed spellings it belongs to. */
interface Print {
  symbol: string;
  spellings: string[];
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  /** Where its bucket opens, and where it ends if the feed says. */
  timestamp: number;
  end?: number;
  receivedAt: number;
}

interface SessionData {
  date: string;
  open: number | null;
  high: number | null;
  low: number | null;
  volume: number;
}

export default function useMarketDataWS(): UseMarketDataWSReturn {
  const queryClient = useQueryClient();
  const [prices, setPrices] = useState<Map<string, PriceUpdate>>(() => new Map());
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const [dataLevel, setDataLevel] = useState<DataLevel>(null);
  const [langalphaDataEnabled, setLangalphaDataEnabled] = useState(true); // assume enabled until preflight says otherwise

  const wsRef = useRef<WebSocket | null>(null);
  const subscribedRef = useRef<Map<string, number>>(new Map()); // symbol → refCount
  const promptRef = useRef<Map<string, number>>(new Map()); // the same, less the subscriptions that coalesce
  const backoffRef = useRef(INITIAL_BACKOFF_MS);
  const reconnectTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const staleTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const hiddenTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const intentionalCloseRef = useRef(false);
  const disabledRef = useRef(false);
  const mountedRef = useRef(true);

  // Session OHLCV tracking per symbol (reset on new trading day)
  const sessionDataRef = useRef<Map<string, SessionData>>(new Map());
  // When each symbol's last print arrived, by this clock: the sweep below
  // ages prints out on it, so a skewed client clock cannot.
  const receivedAtRef = useRef<Map<string, number>>(new Map());

  // `prices` as of the last print, which a list's prints are ahead of the state by.
  const latestRef = useRef<Map<string, PriceUpdate>>(new Map());
  const publishTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const publishedAtRef = useRef(-Infinity);
  const publish = useCallback((): void => {
    if (publishTimerRef.current) clearTimeout(publishTimerRef.current);
    publishTimerRef.current = null;
    publishedAtRef.current = performance.now();
    setPrices(new Map(latestRef.current));
  }, []);

  const resetStaleTimer = useCallback((): void => {
    if (staleTimerRef.current) clearTimeout(staleTimerRef.current);
    staleTimerRef.current = setTimeout(() => {
      // No message received in STALE_TIMEOUT_MS — connection likely dead
      console.warn('[WS] stale timer fired — no message in', STALE_TIMEOUT_MS, 'ms');
      if (wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
        wsRef.current.close(4000, 'Stale connection');
      }
    }, STALE_TIMEOUT_MS);
  }, []);

  const takePrint = useCallback((print: Print): void => {
    const { symbol, spellings, open, high, low, close, volume, timestamp, receivedAt } = print;

    // Session OHLCV tracking
    // Timestamp is Unix ms from the market data service; convert to chart seconds in the
    // symbol's venue wall clock — MUST match how REST bars are encoded or the
    // chart's merge-by-time breaks. (WS feeds are US-only today, so this is
    // ET in practice.)
    const tsMs = typeof timestamp === 'number' ? timestamp : receivedAt;
    const venueTz = timezoneForSymbol(symbol);
    const barTime = utcMsToChartSec(tsMs, venueTz);
    // The day a print counts toward: a US listing's trade date, which opens
    // overnight at 21:00 the evening before, so the night's volume starts the
    // coming day and midnight does not split it.
    const dayOf = (ms: number) => venueTradeDate(ms, venueTz);
    const barDate = dayOf(tsMs);
    // The symbol's quote row (REST, kept live by the write-through below) holds
    // the day's figures the socket cannot: the previous close every change is
    // measured against, and the regular session's open, high and low before
    // the first tick. Only a row printed on the tick's venue day speaks for it.
    const rows = spellings
      .map((s) => queryClient.getQueryData<QuoteRow | null>(queryKeys.quote.detail(stockKey(s))))
      .filter((r): r is QuoteRow => r != null);
    // A row stamped before its trade date's regular open (its quotes keep
    // moving through the night) cannot carry that date's regular change: one
    // that does has not rolled, and its open, high, low and previous close are
    // the day's that just ended. It stays that day's row however late it is read.
    const tickSession = getExtendedHoursType(barTime);
    const unrolled = (r: QuoteRow) => {
      if (r.as_of == null || r.regular_trading_change == null) return false;
      const stamped = getExtendedHoursType(utcMsToChartSec(r.as_of, venueTz));
      return stamped === 'overnight' || stamped === 'pre';
    };
    const rowToday = rows.find((r) => r.as_of != null && dayOf(r.as_of) === barDate && !unrolled(r)) ?? null;
    const row = rowToday ?? rows[0];
    let session = sessionDataRef.current.get(symbol);
    if (session && session.date > barDate) return;
    if (!session || session.date !== barDate) {
      session = { date: barDate, open: null, high: null, low: null, volume: 0 };
      sessionDataRef.current.set(symbol, session);
    }
    // Folded in on every print, since the row may land after the first one;
    // its open is the official one, so it replaces a first print's. A zero is
    // a row with no figure yet, not a price.
    if (rowToday) {
      if (rowToday.open) session.open = rowToday.open;
      if (rowToday.high && (session.high == null || rowToday.high > session.high)) session.high = rowToday.high;
      if (rowToday.low && (session.low == null || rowToday.low < session.low)) session.low = rowToday.low;
    }
    // Overnight, pre- and after-hours prints move the price but not the day's range.
    const extended = tickSession != null;
    if (!extended) {
      session.open ??= open;
      if (session.high == null || high > session.high) session.high = high;
      if (session.low == null || low < session.low) session.low = low;
    }
    session.volume += volume || 0;

    // A row from an earlier day (a tab left hidden overnight does not poll)
    // closed that day at its regular close; a regular-only
    // row's is its price until an extended tick pins it (`regularOnlyClose`).
    // Truthiness (not != null): a 0 prevClose would divide to Infinity and
    // poison the shared quote cache via the write-through.
    const prevClose = rowToday ? rowToday.previous_close
      : row?.regular_close ?? (extended ? regularOnlyClose(row) : null);
    const change = prevClose ? close - prevClose : null;
    const changePercent = prevClose && change != null ? (change / prevClose) * 100 : null;

    // The open identifies a chart bucket. The close orders its price
    // against a poll within that bucket, including the last one before 16:00.
    const end = print.end;
    const tradeTime = end !== undefined && Number.isFinite(end) && end > tsMs ? end - 1 : tsMs;
    const priceUpdate: PriceUpdate = {
      symbol,
      price: close,
      open: session.open,
      high: session.high,
      low: session.low,
      close,
      volume: session.volume,
      change,
      changePercent,
      timestamp: tradeTime, receivedAt,
      barData: { time: barTime, open, high, low, close, volume },
    };

    spellings.forEach((s) => receivedAtRef.current.set(s, receivedAt));
    const latest = latestRef.current;
    for (const s of spellings) {
      const current = latest.get(s);
      // A late print can extend the day's range but cannot replace the latest trade.
      latest.set(s, current && current.timestamp > tradeTime
        ? { ...current, high: priceUpdate.high, low: priceUpdate.low, volume: priceUpdate.volume }
        : { ...priceUpdate, symbol: s });
    }

    // Write-through into the shared quote cache so REST and WS agree. Only the
    // live fields (price/change) are merged; name/previous_close/day-OHLC from
    // the REST snapshot are preserved, and an unwatched symbol is never seeded.
    spellings.forEach((s) => writeQuoteFromWs(queryClient, s, {
      price: close, change, changePercent, extended,
      // Only this frame's range has this receipt time. Session extrema can predate a daily correction.
      liveTrade: { timestamp: tradeTime, receivedAt, price: close, high, low },
    }));
  }, [queryClient]);

  const processMessage = useCallback((event: MessageEvent) => {
    resetStaleTimer();

    let msg;
    try {
      msg = JSON.parse(event.data);
    } catch {
      return; // keepalive or unparseable
    }

    // The market data service sends aggregate bars with shape:
    // { ev: "AM", sym: "AAPL", o, h, l, c, v, s, e, ... }
    // or wrapped: { type: "aggregate", symbol, data: { ... } }
    let symbol: string | undefined, open: number, high: number, low: number, close: number, volume: number, timestamp: number;

    if (msg.ev === 'AM' || msg.ev === 'A') {
      // Raw aggregate
      symbol = msg.sym;
      open = msg.o;
      high = msg.h;
      low = msg.l;
      close = msg.c;
      volume = msg.v;
      timestamp = msg.s || msg.e || Date.now();
    } else if (msg.type === 'aggregate' && msg.data) {
      symbol = msg.symbol || msg.data.sym || msg.data.symbol;
      const d = msg.data;
      open = d.open ?? d.o;
      high = d.high ?? d.h;
      low = d.low ?? d.l;
      close = d.close ?? d.c;
      volume = d.volume ?? d.v;
      timestamp = d.time ?? d.timestamp ?? d.s ?? d.e ?? Date.now();
    } else {
      // A status, a keepalive or another message with no price in it.
      return;
    }

    if (!symbol || close == null) {
      console.warn('[WS] aggregate missing symbol/close:', { symbol, close });
      return;
    }
    const spellings = subscribedSpellings(subscribedRef.current, symbol);
    const print: Print = {
      symbol, spellings, open: open!, high: high!, low: low!, close, volume: volume!,
      timestamp: timestamp!, end: msg.data?.e ?? msg.e, receivedAt: Date.now(),
    };
    takePrint(print);
    // A symbol no one subscribes to by now has no list to wait for.
    if (spellings.some((s) => promptRef.current.has(s)) || !subscribedRef.current.has(spellings[0])) publish();
    else publishTimerRef.current ??= setTimeout(publish, Math.max(LIST_GATHER_MS, publishedAtRef.current + LIST_PUBLISH_MS - performance.now()));
  }, [resetStaleTimer, takePrint, publish]);

  /**
   * Preflight check: hit the dedicated HTTP status endpoint to see if the
   * WS proxy feature is enabled on the server.  This avoids the noisy
   * browser console error from a failed WebSocket handshake when the
   * backend has the feature disabled.
   */
  const checkEndpointAvailable = useCallback(async (): Promise<boolean> => {
    try {
      const wsUrl = getMarketDataWSUrl('stock');
      // /ws/v1/market-data/aggregates/stock → /ws/v1/market-data/status
      const statusUrl = wsUrl.replace(/^ws/, 'http').replace(/\/aggregates\/.*$/, '/status');
      const res = await fetch(statusUrl, { method: 'GET', signal: AbortSignal.timeout(5000) });
      if (!res.ok) return false;
      const data = await res.json();
      return data.enabled !== false;
    } catch {
      // Network error / timeout = server down or unreachable
      return false;
    }
  }, []);

  const connect = useCallback(async (): Promise<void> => {
    if (disabledRef.current || !mountedRef.current) return;
    if (wsRef.current && wsRef.current.readyState <= WebSocket.OPEN) return;

    setConnectionStatus('connecting');
    intentionalCloseRef.current = false;

    // On first attempt, probe via HTTP to avoid noisy browser console errors
    if (backoffRef.current === INITIAL_BACKOFF_MS) {
      const available = await checkEndpointAvailable();
      console.info('[WS] preflight check:', available ? 'available' : 'NOT available');
      if (!mountedRef.current) return;
      if (!available) {
        disabledRef.current = true;
        setLangalphaDataEnabled(false);
        setConnectionStatus('disabled');
        return;
      }
    }

    // From the shared cache, so this inherits the pre-expiry margin it never had
    // on its own. Without it a tab resuming past expiry presented the same dead
    // token on every reconnect, for as long as the hook lived.
    const token = await getAccessToken();
    if (!mountedRef.current) return;
    const base = getMarketDataWSUrl('stock');
    const sep = base.includes('?') ? '&' : '?';
    const url = token ? `${base}${sep}token=${token}` : base;

    let ws;
    try {
      ws = new WebSocket(url);
    } catch {
      scheduleReconnect();
      return;
    }
    wsRef.current = ws;

    ws.onopen = () => {
      if (!mountedRef.current) { ws.close(); return; }
      console.info('[WS] connected to', url.replace(/token=[^&]+/, 'token=***'));
      setConnectionStatus('connected');
      // Derive data level from the WS URL interval param
      const wsInterval = new URL(base, location.origin).searchParams.get('interval') || 'second';
      setDataLevel(wsInterval === 'second' ? 'second' : 'minute');
      backoffRef.current = INITIAL_BACKOFF_MS;
      resetStaleTimer();

      // Re-subscribe any symbols that were subscribed before reconnect
      if (subscribedRef.current.size > 0) {
        const msg = JSON.stringify({
          action: 'subscribe',
          symbols: [...subscribedRef.current.keys()],
        });
        console.info('[WS] re-subscribing on open:', msg);
        ws.send(msg);
      } else {
        console.info('[WS] no symbols to re-subscribe on open');
      }
    };

    ws.onmessage = processMessage;

    ws.onclose = (event) => {
      console.info('[WS] closed: code=%d reason=%s', event.code, event.reason);
      if (staleTimerRef.current) clearTimeout(staleTimerRef.current);
      wsRef.current = null;
      // A tick from a closed socket is history: the next connection is live
      // only once it delivers one of its own.
      if (latestRef.current.size) {
        latestRef.current.clear();
        publish();
      }

      if (!mountedRef.current) return;

      // Already marked disabled (e.g. by onerror) — don't override
      if (disabledRef.current) {
        setConnectionStatus('disabled');
        return;
      }

      // Auth failure (1008) -- mark as disabled, don't reconnect.
      //
      // Unreachable against this backend, and left as it was rather than built
      // on: `authenticate_websocket` closes 1008 *before* `accept()`, which
      // uvicorn turns into an HTTP 403 rejection of the upgrade, and a rejected
      // handshake reaches the browser as 1006 with no code of its own. A
      // refused credential therefore lands on the ordinary reconnect path
      // below and backs off to 30s, which is also the only thing it can do:
      // the browser deliberately does not tell a page why a handshake failed,
      // so an auth failure here is indistinguishable from the server being
      // down. Recovery is the cached token above renewing itself.
      if (event.code === 1008) {
        disabledRef.current = true;
        setConnectionStatus('disabled');
        return;
      }

      if (intentionalCloseRef.current) {
        setConnectionStatus('disconnected');
        return;
      }

      setConnectionStatus('reconnecting');
      scheduleReconnect();
    };

    ws.onerror = () => {
      // onerror is always followed by onclose — onclose handles reconnect/disable
    };
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [processMessage, resetStaleTimer, publish, checkEndpointAvailable]);

  const scheduleReconnect = useCallback((): void => {
    if (disabledRef.current || !mountedRef.current) return;
    if (reconnectTimerRef.current) clearTimeout(reconnectTimerRef.current);
    const jitter = Math.random() * 500;
    const delay = Math.min(backoffRef.current + jitter, MAX_BACKOFF_MS);
    backoffRef.current = Math.min(backoffRef.current * BACKOFF_MULTIPLIER, MAX_BACKOFF_MS);
    reconnectTimerRef.current = setTimeout(() => {
      reconnectTimerRef.current = null;
      connect();
    }, delay);
  }, [connect]);

  const disconnect = useCallback((): void => {
    intentionalCloseRef.current = true;
    setDataLevel(null);
    if (reconnectTimerRef.current) {
      clearTimeout(reconnectTimerRef.current);
      reconnectTimerRef.current = null;
    }
    if (staleTimerRef.current) {
      clearTimeout(staleTimerRef.current);
      staleTimerRef.current = null;
    }
    if (wsRef.current) {
      wsRef.current.close(1000, 'Client disconnect');
      wsRef.current = null;
    }
  }, []);

  const subscribe = useCallback((symbols: string[], { coalesce = false }: SubscribeOptions = {}): void => {
    if (!Array.isArray(symbols) || symbols.length === 0) return;
    const upper = symbols.map((s) => s.toUpperCase());
    const newSymbols: string[] = [];
    upper.forEach((s) => {
      const prev = subscribedRef.current.get(s) || 0;
      subscribedRef.current.set(s, prev + 1);
      if (prev === 0) newSymbols.push(s);
      if (!coalesce) promptRef.current.set(s, (promptRef.current.get(s) || 0) + 1);
    });
    // A symbol just put on the chart starts from its latest print, not a list's wait.
    if (!coalesce && publishTimerRef.current) publish();

    if (newSymbols.length > 0 && wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
      const msg = JSON.stringify({ action: 'subscribe', symbols: newSymbols });
      console.info('[WS] subscribe sent:', msg);
      wsRef.current.send(msg);
    } else if (newSymbols.length > 0) {
      console.warn('[WS] subscribe deferred (ws not open), symbols:', newSymbols, 'readyState:', wsRef.current?.readyState);
    }
  }, [publish]);

  const unsubscribe = useCallback((symbols: string[], { coalesce = false }: SubscribeOptions = {}): void => {
    if (!Array.isArray(symbols) || symbols.length === 0) return;
    const upper = symbols.map((s) => s.toUpperCase());
    const removedSymbols: string[] = [];
    upper.forEach((s) => {
      const count = subscribedRef.current.get(s) || 0;
      if (count <= 1) {
        subscribedRef.current.delete(s);
        removedSymbols.push(s);
      } else {
        subscribedRef.current.set(s, count - 1);
      }
      if (coalesce) return;
      const prompt = promptRef.current.get(s) || 0;
      if (prompt <= 1) promptRef.current.delete(s);
      else promptRef.current.set(s, prompt - 1);
    });

    if (removedSymbols.length > 0 && wsRef.current && wsRef.current.readyState === WebSocket.OPEN) {
      wsRef.current.send(JSON.stringify({ action: 'unsubscribe', symbols: removedSymbols }));
    }
  }, []);

  // Auto-connect on mount
  useEffect(() => {
    mountedRef.current = true;
    connect();
    return () => {
      mountedRef.current = false;
      if (publishTimerRef.current) clearTimeout(publishTimerRef.current);
      disconnect();
    };
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Drop prints past TICK_MAX_AGE_MS, so a symbol that stopped trading (the
  // close, a halt, a thin name) falls back to its quote row instead of
  // reading Live with its last print.
  useEffect(() => {
    const sweep = setInterval(() => {
      const cutoff = Date.now() - TICK_MAX_AGE_MS;
      const old = [...latestRef.current.keys()].filter((sym) => (receivedAtRef.current.get(sym) ?? 0) < cutoff);
      old.forEach((sym) => latestRef.current.delete(sym));
      if (old.length) publish();
    }, TICK_SWEEP_MS);
    return () => clearInterval(sweep);
  }, [publish]);

  // Page visibility: close after 60s hidden, reconnect on visible
  useEffect(() => {
    const handleVisibility = (): void => {
      if (document.hidden) {
        hiddenTimerRef.current = setTimeout(() => {
          disconnect();
        }, HIDDEN_CLOSE_DELAY_MS);
      } else {
        if (hiddenTimerRef.current) {
          clearTimeout(hiddenTimerRef.current);
          hiddenTimerRef.current = null;
        }
        // Reconnect if not connected and not disabled
        if (!disabledRef.current && (!wsRef.current || wsRef.current.readyState > WebSocket.OPEN)) {
          backoffRef.current = INITIAL_BACKOFF_MS * 2;  // skip preflight on visibility reconnect
          connect();
        }
      }
    };

    document.addEventListener('visibilitychange', handleVisibility);
    return () => {
      document.removeEventListener('visibilitychange', handleVisibility);
      if (hiddenTimerRef.current) clearTimeout(hiddenTimerRef.current);
    };
  }, [connect, disconnect]);

  return { prices, connectionStatus, dataLevel, langalphaDataEnabled, subscribe, unsubscribe };
}
