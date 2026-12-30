import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ChartBar, StockDataResult } from '@/lib/bars';

const { fetchStockData } = vi.hoisted(() => ({ fetchStockData: vi.fn() }));
vi.mock('@/lib/bars', async (importOriginal) => ({ ...(await importOriginal<object>()), fetchStockData }));

import { MA_CONFIGS } from '@/pages/MarketView/utils/chartConstants';
import { REPLAY_LOOKBACK_BARS } from '../replayModel';
import { chunkWindows, fetchReplayTape, lookbackDays, ReplayTapeError, tradesWeekdaysOnly } from '../replayTape';

const days = (w: { from: string; to: string }) =>
  (Date.parse(`${w.to}T00:00:00Z`) - Date.parse(`${w.from}T00:00:00Z`)) / 86_400_000 + 1;

function expectTiled(windows: { from: string; to: string }[], from: string, to: string) {
  expect(windows[0].from).toBe(from);
  expect(windows.at(-1)!.to).toBe(to);
  for (let i = 1; i < windows.length; i++) {
    const gap = (Date.parse(`${windows[i].from}T00:00:00Z`) - Date.parse(`${windows[i - 1].to}T00:00:00Z`)) / 86_400_000;
    expect(gap).toBe(1);
  }
}

describe('replay tape windows', () => {
  it('reads two decades of daily bars a decade at a time, so a capped answer keeps the lookback', () => {
    const windows = chunkWindows('2004-07-01', '2024-12-31', '1day', true);
    expect(windows.length).toBe(3);
    expect(Math.max(...windows.map(days))).toBeLessThanOrEqual(3650);
    expectTiled(windows, '2004-07-01', '2024-12-31');
  });

  it('reads minute bars two days at a time with no gaps', () => {
    const windows = chunkWindows('2026-08-03', '2026-08-12', '1min', true);
    expect(windows.map(days)).toEqual([2, 2, 2, 2, 2]);
    expectTiled(windows, '2026-08-03', '2026-08-12');
  });

  it('skips a window that holds only a weekend for a symbol that trades weekdays only', () => {
    // Thursday 2024-11-21: Thu-Fri, Sat-Sun (skipped), Mon-Tue.
    expect(chunkWindows('2024-11-21', '2024-11-26', '1min', true)).toEqual([
      { from: '2024-11-21', to: '2024-11-22' },
      { from: '2024-11-25', to: '2024-11-26' },
    ]);
    // A window with a weekday in it is kept.
    expect(chunkWindows('2024-11-22', '2024-11-23', '1min', true)).toEqual([{ from: '2024-11-22', to: '2024-11-23' }]);
  });

  it('asks for the weekend of a symbol that may trade on one', () => {
    expect(chunkWindows('2024-11-21', '2024-11-26', '1min', false)).toEqual([
      { from: '2024-11-21', to: '2024-11-22' },
      { from: '2024-11-23', to: '2024-11-24' },
      { from: '2024-11-25', to: '2024-11-26' },
    ]);
  });

  it('knows a venue listing, a caret index and a US listing trade weekdays only, and nothing else', () => {
    for (const symbol of ['AAPL', 'BRK-B', '600519.SH', '0700.HK', '^GSPC', '^HSI', 'ABC.U', 'ABC.WS', 'ABC.WS.A', 'BAC.PRL', 'BRK.PR.A']) expect(tradesWeekdaysOnly(symbol), symbol).toBe(true);
    for (const symbol of ['BTCUSD', 'BTC-USD', 'X:BTCUSD', 'ETHUSDT', 'EURUSD', 'EURUSD=X', 'ES=F', '2222.SR']) expect(tradesWeekdaysOnly(symbol), symbol).toBe(false);
  });

  it('reads an interval it has no size for in one window', () => {
    expect(chunkWindows('2000-01-01', '2024-12-31', '1week', true)).toEqual([{ from: '2000-01-01', to: '2024-12-31' }]);
  });

  it('reaches back far enough for every moving average the chart offers to be there on the first bar', () => {
    expect(REPLAY_LOOKBACK_BARS).toBeGreaterThanOrEqual(Math.max(...MA_CONFIGS.map(({ period }) => period)));
    // About 250 sessions a year.
    expect(lookbackDays('1day') * (250 / 365)).toBeGreaterThanOrEqual(REPLAY_LOOKBACK_BARS);
    expect(lookbackDays('1min')).toBeGreaterThanOrEqual(1);
  });
});

/** One daily bar per date in a window, on the chart's clock. */
function answer(from: string, to: string, meta: StockDataResult['meta'] = undefined): StockDataResult {
  const data: ChartBar[] = [];
  for (let t = Date.parse(`${from}T00:00:00Z`); t <= Date.parse(`${to}T00:00:00Z`); t += 86_400_000) {
    data.push({ time: t / 1000, open: 1, high: 1, low: 1, close: 1, volume: 1 });
  }
  return { data, meta };
}
const meta = (over: Partial<NonNullable<StockDataResult['meta']>>) => ({ watermark: null, complete: true, marketPhase: null, ...over });

// Daily bars for 2004-2024: three windows of a decade.
const ASK = { symbol: 'AAPL', interval: '1day', start: Date.UTC(2005, 0, 3) / 1000, end: Date.UTC(2024, 11, 31) / 1000 };

describe('reading the tape', () => {
  beforeEach(() => {
    fetchStockData.mockReset();
  });

  it('asks a failed window once more and keeps the tape when it answers', async () => {
    let failed = false;
    fetchStockData.mockImplementation(async (_s: string, _i: string, from: string, to: string) => {
      if (!failed && from.startsWith('2014')) {
        failed = true;
        return { data: [], error: 'Gateway timeout' };
      }
      return answer(from, to);
    });
    const { bars } = await fetchReplayTape(ASK);
    expect(fetchStockData).toHaveBeenCalledTimes(4);
    expect(bars.at(-1)!.time).toBe(ASK.end);
  });

  it('fails the tape, naming the window, when a window fails twice', async () => {
    fetchStockData.mockImplementation(async (_s: string, _i: string, from: string, to: string) =>
      from.startsWith('2014') ? { data: [], error: 'Gateway timeout' } : answer(from, to));
    const error: unknown = await fetchReplayTape(ASK).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(ReplayTapeError);
    expect(error).toMatchObject({ problem: 'failed', window: { from: expect.stringMatching(/^2014/) } });
    expect((error as Error).message).toMatch(/AAPL 1day bars from 2014-.* failed to load: Gateway timeout/);
  });

  it('fails the tape on a window the provider cut short', async () => {
    fetchStockData.mockImplementation(async (_s: string, _i: string, from: string, to: string) =>
      answer(from, to, meta({ truncated: from.startsWith('2004') })));
    await expect(fetchReplayTape(ASK)).rejects.toMatchObject({ problem: 'truncated' });
    expect(fetchStockData.mock.calls.filter(([, , from]) => String(from).startsWith('2004'))).toHaveLength(1);
  });

  it('fails the tape on windows on different price adjustments, or on another than the chart\'s', async () => {
    fetchStockData.mockImplementation(async (_s: string, _i: string, from: string, to: string) =>
      answer(from, to, meta({ priceTreatment: from.startsWith('2024') ? 'raw' : 'split_adjusted' })));
    await expect(fetchReplayTape(ASK)).rejects.toMatchObject({ problem: 'basis' });
    fetchStockData.mockImplementation(async (_s: string, _i: string, from: string, to: string) =>
      answer(from, to, meta({ priceTreatment: 'split_adjusted' })));
    await expect(fetchReplayTape({ ...ASK, priceTreatment: 'split_adjusted' })).resolves.toMatchObject({ priceTreatment: 'split_adjusted' });
    await expect(fetchReplayTape({ ...ASK, priceTreatment: 'raw' })).rejects.toMatchObject({ problem: 'basis' });
  });

  it('takes a window that does not say its adjustment as agreeing', async () => {
    fetchStockData.mockImplementation(async (_s: string, _i: string, from: string, to: string) =>
      answer(from, to, from.startsWith('2024') ? undefined : meta({ priceTreatment: 'split_adjusted' })));
    await expect(fetchReplayTape(ASK)).resolves.toMatchObject({ priceTreatment: 'split_adjusted' });
  });

  it('fails the tape when no window held a bar', async () => {
    fetchStockData.mockResolvedValue({ data: [] });
    await expect(fetchReplayTape(ASK)).rejects.toMatchObject({ problem: 'empty' });
  });

  it('rejects as aborted, not failed, once its signal aborts', async () => {
    const abort = new AbortController();
    fetchStockData.mockImplementation(async () => {
      abort.abort();
      return { data: [], error: 'Request cancelled' };
    });
    await expect(fetchReplayTape({ ...ASK, signal: abort.signal })).rejects.toMatchObject({ name: 'AbortError' });
    expect(fetchStockData).toHaveBeenCalledTimes(1);
  });
});
