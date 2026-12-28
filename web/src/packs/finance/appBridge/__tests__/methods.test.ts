import { QueryClient } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import i18n from '@/i18n';
import { methodEntry } from '@/lib/appBridge/methods';
import { writeQuoteFromWs } from '@/lib/quotes';
import { readQuotes, toQuote } from '../methods';

const fetchTodayInsights = vi.fn();
const fetchEarningsCalendar = vi.fn();
const getCompanyProfiles = vi.fn();
const getNews = vi.fn();
const fetchSnapshotBatch = vi.fn();

vi.mock('@/lib/quotes/snapshotApi', () => ({ fetchSnapshotBatch: (...args: unknown[]) => fetchSnapshotBatch(...args) }));
vi.mock('@/pages/Dashboard/utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/Dashboard/utils/api')>()),
  fetchTodayInsights: (language: string) => fetchTodayInsights(language),
  fetchEarningsCalendar: (args: unknown) => fetchEarningsCalendar(args),
  getCompanyProfiles: (symbols: string[]) => getCompanyProfiles(symbols),
  getNews: (args: unknown) => getNews(args),
}));

function run(name: string, params: Record<string, unknown> = {}) {
  const entry = methodEntry(name);
  if (entry?.kind !== 'read') throw new Error(`${name} is not a read`);
  return entry.run(params, new QueryClient());
}

afterEach(() => { vi.useRealTimers(); });

describe('methodEntry', () => {
  it('names only the registry\'s own methods', () => {
    expect(methodEntry('news.list')).toMatchObject({ scope: 'news', kind: 'read' });
    expect(methodEntry('quotes.stream')).toMatchObject({ scope: 'quotes', kind: 'stream' });
    expect(methodEntry('toString')).toBeNull();
    expect(methodEntry('constructor')).toBeNull();
    expect(methodEntry('__proto__')).toBeNull();
  });
});

describe('reads that fail', () => {
  it('reject rather than answer an empty brief', async () => {
    fetchTodayInsights.mockRejectedValue(new Error('down'));
    await expect(run('brief.today')).rejects.toThrow('down');
  });
});

describe('toQuote', () => {
  it('prices a quote before the open at the latest minute, which its change is measured to', () => {
    const early = { symbol: 'NVDA', price: null, last_minute_close: 180.7, change: 2.03, change_percent: 1.136, previous_close: 178.67 };
    expect(toQuote('NVDA', early)).toMatchObject({ price: 180.7, change: 2.03, changePercent: 1.136, previousClose: 178.67 });
    expect(toQuote('NVDA', { ...early, price: 179 })).toMatchObject({ price: 179 });
  });
});

describe('quotes.get', () => {
  it('answers a refresh that failed with the last row, marked once it is overdue', async () => {
    vi.useFakeTimers();
    const queryClient = new QueryClient();
    const read = async () => {
      const rows = readQuotes({ symbols: ['AAPL'] }, queryClient);
      await vi.advanceTimersByTimeAsync(100);
      return rows;
    };
    const confirmed = new Date(Date.now() + 50).toISOString();
    fetchSnapshotBatch.mockResolvedValueOnce({ snapshots: [{ symbol: 'AAPL', price: 200, tier: 'realtime' }] });
    expect(await read()).toMatchObject([{ price: 200, staleSince: null, freshness: { state: 'live' } }]);

    fetchSnapshotBatch.mockRejectedValue(new Error('503'));
    await vi.advanceTimersByTimeAsync(60_000);
    expect(await read()).toMatchObject([{ price: 200, staleSince: null, freshness: { state: 'live' } }]);
    await vi.advanceTimersByTimeAsync(120_000);
    expect(await read()).toMatchObject([{ price: 200, staleSince: confirmed, freshness: { state: 'stale', tone: 'warning' } }]);
  });

  it('answers with each row as it stands once the slowest read is in, not as its own read left it', async () => {
    vi.useFakeTimers();
    const queryClient = new QueryClient();
    let slow: (v: unknown) => void = () => {};
    fetchSnapshotBatch.mockReset();
    fetchSnapshotBatch.mockResolvedValueOnce({ snapshots: [{ symbol: 'AAPL', price: 200 }] });
    void readQuotes({ symbols: ['AAPL'] }, queryClient);
    await vi.advanceTimersByTimeAsync(100);
    fetchSnapshotBatch.mockReturnValueOnce(new Promise((resolve) => { slow = resolve; }));
    const both = readQuotes({ symbols: ['AAPL', 'TSLA'] }, queryClient);
    await vi.advanceTimersByTimeAsync(100);
    writeQuoteFromWs(queryClient, 'AAPL', { price: 201, change: null, changePercent: null });
    slow({ snapshots: [{ symbol: 'TSLA', price: 410 }] });
    await expect(both).resolves.toMatchObject([{ symbol: 'AAPL', price: 201 }, { symbol: 'TSLA', price: 410 }]);
  });
});

describe('brief.today', () => {
  it('leaves out the personalized brief, which is written from the holdings', async () => {
    fetchTodayInsights.mockResolvedValue([
      { market_insight_id: 'a', type: 'pre_market', headline: 'Futures flat', summary: null, completed_at: null },
      { market_insight_id: 'b', type: 'personalized', headline: 'Your NVDA position', summary: null, completed_at: null },
    ]);
    await expect(run('brief.today')).resolves.toEqual([
      { id: 'a', title: 'Futures flat', summary: null, createdAt: null },
    ]);
  });

  it('reads the briefs again in a new language', async () => {
    const queryClient = new QueryClient();
    const entry = methodEntry('brief.today');
    if (entry?.kind !== 'read') throw new Error('brief.today is not a read');
    fetchTodayInsights.mockReset();
    fetchTodayInsights.mockResolvedValue([]);

    const shown = i18n.language;
    try {
      await entry.run({}, queryClient);
      i18n.language = 'zh-CN';
      await entry.run({}, queryClient);
    } finally {
      i18n.language = shown;
    }
    expect(fetchTodayInsights.mock.calls).toEqual([['en-US'], ['zh-CN']]);
  });
});

describe('news.list', () => {
  it('reads the feed again in a new language, which picks the feed', async () => {
    const queryClient = new QueryClient();
    const entry = methodEntry('news.list');
    if (entry?.kind !== 'read') throw new Error('news.list is not a read');
    getNews.mockReset();
    getNews.mockResolvedValue({ results: [], count: 0, next_cursor: null });
    const was = i18n.language;
    try {
      await entry.run({}, queryClient);
      await entry.run({}, queryClient);
      expect(getNews).toHaveBeenCalledTimes(1);
      i18n.language = was === 'zh-CN' ? 'en-US' : 'zh-CN';
      await entry.run({}, queryClient);
      expect(getNews).toHaveBeenCalledTimes(2);
    } finally {
      i18n.language = was;
    }
  });
});

describe('profiles.get', () => {
  const nvda = { symbol: 'NVDA', name: 'NVIDIA', sector: 'Technology' };
  const profiles = (queryClient: QueryClient) => {
    const entry = methodEntry('profiles.get');
    if (entry?.kind !== 'read') throw new Error('profiles.get is not a read');
    return entry.run({ symbols: ['NVDA', 'AMD'] }, queryClient);
  };

  it('asks again after an answer a symbol failed in, and keeps a whole one', async () => {
    const queryClient = new QueryClient();
    getCompanyProfiles.mockReset();
    getCompanyProfiles.mockResolvedValueOnce({ results: { NVDA: nvda }, errors: { AMD: 'vendor timeout' } });
    await expect(profiles(queryClient)).resolves.toEqual([nvda]);
    // The vendor answers again: the failed symbol is not remembered as having no profile.
    const amd = { symbol: 'AMD', name: 'AMD', sector: 'Technology' };
    getCompanyProfiles.mockResolvedValue({ results: { NVDA: nvda, AMD: amd }, errors: {} });
    await expect(profiles(queryClient)).resolves.toEqual([nvda, amd]);
    await profiles(queryClient);
    expect(getCompanyProfiles).toHaveBeenCalledTimes(2);
  });
});

describe('earnings.calendar', () => {
  it('takes its default window from the user\'s own day, not UTC\'s', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    // Late evening of the 3rd somewhere west of UTC is already the 4th in UTC.
    const local = new Date(2026, 5, 3, 23, 30);
    vi.setSystemTime(local);
    fetchEarningsCalendar.mockResolvedValue({ data: [], count: 0 });
    await run('earnings.calendar');
    expect(fetchEarningsCalendar).toHaveBeenCalledWith({ from: '2026-06-03', to: '2026-06-10' });
  });
});
