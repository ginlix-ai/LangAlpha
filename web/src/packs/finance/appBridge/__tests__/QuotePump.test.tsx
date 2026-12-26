import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import i18n from '@/i18n';
import { queryKeys } from '@/lib/queryKeys';
import { writeQuoteFromWs } from '@/lib/quotes';
import type { SnapshotData } from '@/types/market';

const locale = vi.hoisted(() => ({ current: 'en-US' }));
const feed = vi.hoisted(() => ({ read: vi.fn() }));

vi.mock('@/hooks/useLocale', () => ({ useLocale: () => locale.current }));
vi.mock('@/lib/quotes/snapshotApi', () => ({ fetchSnapshotBatch: (_kind: string, symbols: string[]) => feed.read(symbols) }));
vi.mock('@/pages/MarketView/hooks/useMarketDataWS', () => ({
  default: () => ({ subscribe: vi.fn(), unsubscribe: vi.fn() }),
}));

import { QuotePump } from '../QuotePump';
import { readQuotes, type QuoteArgs } from '../methods';
import type { Quote } from '../protocol';

const CLOSED = Date.parse('2026-06-05T20:00:00Z');
const PRICES: Record<string, number> = { AAPL: 200, TSLA: 410 };

/** The same row on every read: a closed market's, which never prints again. */
const rowOf = (symbol: string): SnapshotData => ({
  symbol, price: PRICES[symbol], as_of: CLOSED, tier: 'realtime', freshness: { label: 'live', measured: true, closed: false },
}) as SnapshotData;
const answer = (symbols: string[]) => Promise.resolve({ snapshots: symbols.map(rowOf) });

let queryClient: QueryClient;
let onEvent: ReturnType<typeof vi.fn<(id: string, data: unknown) => void>>;

function mount(keys: string[]) {
  const subs = new Map<string, QuoteArgs>([['s1', { keys, isIndex: false }]]);
  const ui = () => (
    <QueryClientProvider client={queryClient}><QuotePump subs={subs} onEvent={onEvent} /></QueryClientProvider>
  );
  const view = render(ui());
  return () => view.rerender(ui());
}

const minutes = (n: number) => act(() => vi.advanceTimersByTimeAsync(n * 60_000));
/** What the page was sent since the last look, as `symbol price state`, `!` marking a stale one. */
const sent = () => onEvent.mock.calls.splice(0).map(([, data]) => {
  const q = data as Quote;
  return `${q.symbol} ${q.price} ${q.freshness?.state}${q.staleSince ? '!' : ''}`;
});

beforeEach(() => {
  locale.current = 'en-US';
  vi.useFakeTimers({ now: CLOSED + 3_600_000 });
  queryClient = new QueryClient({ defaultOptions: { queries: { retry: 1 } } });
  onEvent = vi.fn();
  feed.read.mockReset().mockImplementation(answer);
});
afterEach(async () => {
  vi.useRealTimers();
  await i18n.changeLanguage('en-US');
});

describe('QuotePump', () => {
  it('sends each row again in the new language, since a closed market may not tick', async () => {
    const rerender = mount(['AAPL']);
    await minutes(0.1);
    rerender();
    const label = () => (onEvent.mock.calls.at(-1)![1] as Quote).freshness?.label;
    const english = label();
    expect(sent()).toHaveLength(1);

    locale.current = 'zh-CN';
    await i18n.changeLanguage('zh-CN');
    rerender();
    expect(label()).not.toBe(english);
    expect(sent()).toHaveLength(1);
  });

  it('marks a price once two refreshes were missed, and clears it as they land again', async () => {
    mount(['AAPL']);
    await minutes(0.1);
    expect(sent()).toEqual(['AAPL 200 live']);
    const confirmed = queryClient.getQueryState(queryKeys.quote.detail('AAPL'))!.dataUpdatedAt;

    feed.read.mockRejectedValue(new Error('503'));
    await minutes(1.9);
    expect(sent()).toEqual([]);
    await minutes(1);
    expect((onEvent.mock.calls[0][1] as Quote).staleSince).toBe(new Date(confirmed).toISOString());
    expect(sent()).toEqual(['AAPL 200 stale!']);
    // Said once, not taken back by each retry.
    await minutes(5);
    expect(sent()).toEqual([]);

    // The same row, as after the close: only its being read again is new.
    feed.read.mockImplementation(answer);
    await minutes(1.5);
    expect(sent()).toEqual(['AAPL 200 live']);
  });

  it('says nothing over one missed refresh', async () => {
    mount(['AAPL']);
    await minutes(0.1);
    feed.read.mockRejectedValueOnce(new Error('503')).mockRejectedValueOnce(new Error('503'));
    await minutes(6);
    expect(feed.read.mock.calls.length).toBeGreaterThan(5);
    expect(sent()).toEqual(['AAPL 200 live']);
  });

  it('says nothing about a quiet market, whose rows never change', async () => {
    mount(['AAPL']);
    await minutes(30);
    expect(sent()).toEqual(['AAPL 200 live']);
  });

  it('marks only the symbol that stopped, whether a poll left it out or the socket kept the other going', async () => {
    mount(['AAPL', 'TSLA']);
    await minutes(0.1);
    sent();
    feed.read.mockImplementation((symbols) => answer(symbols.filter((s: string) => s !== 'TSLA')));
    await minutes(4);
    expect(sent()).toEqual(['TSLA 410 stale!']);

    feed.read.mockRejectedValue(new Error('503'));
    for (let i = 0; i < 8; i++) {
      writeQuoteFromWs(queryClient, 'AAPL', { price: 201 + i, change: null, changePercent: null });
      await minutes(0.5);
    }
    expect(sent()).toEqual(Array.from({ length: 8 }, (_, i) => `AAPL ${201 + i} live`));
  });

  it('clears a mark only the first answer made, once the same row is read again', async () => {
    const reads = () => readQuotes({ symbols: ['AAPL'] }, queryClient);
    const cached = reads();
    await minutes(0.1);
    await cached;
    await minutes(3);

    feed.read.mockRejectedValue(new Error('503'));
    mount(['AAPL']);
    const first = reads();
    await minutes(0.05);
    expect(await first).toMatchObject([{ freshness: { state: 'stale' } }]);
    expect(sent()).toEqual(['AAPL 200 live']);
    feed.read.mockImplementation(answer);
    await act(async () => { void queryClient.refetchQueries({ queryKey: queryKeys.quote.detail('AAPL') }); });
    await minutes(1);
    expect(sent()).toEqual(['AAPL 200 live']);
  });

  it('keeps a warning over a tick older than the price, and while a later read is in flight', async () => {
    mount(['AAPL']);
    await minutes(0.1);
    feed.read.mockRejectedValue(new Error('503'));
    await minutes(4);
    expect(sent().at(-1)).toBe('AAPL 200 stale!');
    writeQuoteFromWs(queryClient, 'AAPL', {
      price: 190, change: null, changePercent: null, liveTrade: { timestamp: CLOSED - 60_000, price: 190 },
    });
    feed.read.mockReturnValue(new Promise(() => {}));
    await minutes(3);
    expect(sent()).toEqual([]);
  });

  it('keeps a warning through the page being hidden, and a language switch there', async () => {
    const rerender = mount(['AAPL']);
    await minutes(0.1);
    feed.read.mockRejectedValue(new Error('503'));
    await minutes(4);
    sent();
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    try {
      await minutes(5);
      expect(sent()).toEqual([]);
      locale.current = 'zh-CN';
      rerender();
      expect(sent()).toEqual(['AAPL 200 stale!']);
    } finally {
      hidden.mockRestore();
    }
  });

  it('gives the read made on return its time, though one failed before the page was hidden', async () => {
    mount(['AAPL']);
    await minutes(0.1);
    sent();
    feed.read.mockRejectedValue(new Error('503'));
    await minutes(1.3);
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
    try {
      await minutes(10);
      let fail: (e: Error) => void = () => {};
      feed.read.mockReturnValue(new Promise((_, reject) => { fail = reject; }));
      hidden.mockReturnValue(false);
      visibility.mockReturnValue('visible');
      await act(async () => { document.dispatchEvent(new Event('visibilitychange', { bubbles: true })); });
      await minutes(0.5);
      expect(sent()).toEqual([]);
      feed.read.mockRejectedValue(new Error('503'));
      fail(new Error('503'));
      await minutes(0.5);
      expect(sent()).toEqual(['AAPL 200 stale!']);
    } finally {
      hidden.mockRestore();
      visibility.mockRestore();
    }
  });

  it('marks nothing while the page is hidden, where polls pause', async () => {
    mount(['AAPL']);
    await minutes(0.1);
    sent();
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden');
    try {
      await minutes(20);
      expect(sent()).toEqual([]);
      hidden.mockReturnValue(false);
      visibility.mockReturnValue('visible');
      await act(async () => { document.dispatchEvent(new Event('visibilitychange', { bubbles: true })); });
      await minutes(1);
      // Read again after that long, it goes once more, unmarked.
      expect(sent()).toEqual(['AAPL 200 live']);
    } finally {
      hidden.mockRestore();
      visibility.mockRestore();
    }
  });
});
