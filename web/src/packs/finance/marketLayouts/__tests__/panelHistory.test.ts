import { expect, it } from 'vitest';
import { calendarSelection, panelHistory, selectedPeriod } from '../panelHistory';

const daily = (closes: number[]) => closes.map((close, i) => ({
  time: Date.UTC(2026, 0, i + 1) / 1000, open: close, high: close, low: close, close, volume: 100,
}));

it('uses the same peak, new low and first recovery for the row, markers, replay and chat', () => {
  const bars = daily([100, 90, 86, 82, 91, 100, 70]);
  const request = { panel: 'drawdowns' as const, from: bars[0].time, to: bars[2].time };
  const history = (n: number) => panelHistory(['drawdowns'], bars.slice(0, n), bars.slice(0, n), 'AAPL', '1day', 15);
  const open = history(4)!;
  expect(open.rows.drawdowns).toMatchObject([{ start: 0, trough: 3, end: 3, recovered: false }]);
  const live = selectedPeriod(request, open)!;
  expect(live).toMatchObject({ start: 0, end: 3 });
  expect(live.selection).toEqual({ ...request, to: bars[3].time });
  expect(live.focus.trough).toBe(bars[3].time);
  expect(live.context).toMatchObject({ to: '2026-01-04', depthPct: expect.closeTo(-18), declineSessions: 3, recoverySessions: null });
  const recovered = selectedPeriod(live.selection, history(7))!;
  expect(recovered.selection).toEqual({ ...request, to: bars[5].time });
  expect(recovered.context).toMatchObject({ close: 100, trough: '2026-01-04', recoverySessions: 2, returnPct: 0 });
  expect(selectedPeriod(request, history(7))).toEqual(recovered);
  expect(selectedPeriod(request, history(1))).toBeUndefined();
});

it('ranks backfilled declines without shifting the neighboring big-moves panel', () => {
  const full = daily([200, 50, 200, 250, 225, 250]);
  const recent = full.slice(3);
  const history = panelHistory(['drawdowns', 'big-moves'], recent, full, 'AAPL', '1day', 15)!;
  expect(history.rows.drawdowns).toMatchObject([{ start: 0, trough: 1, end: 2, value: -75 }, { start: 3 }]);
  const replay = selectedPeriod({ panel: 'drawdowns', from: full[0].time, to: full[2].time }, history)!;
  expect(replay.bars).toBe(full);
  expect(replay.context).toMatchObject({ from: '2026-01-01', trough: '2026-01-02', to: '2026-01-03', depthPct: -75 });
  const move = selectedPeriod({ panel: 'big-moves', from: recent[1].time, to: recent[1].time }, history)!;
  expect(move.bars).toBe(recent);
  expect(move.start).toBe(1);
  expect(move.context).toMatchObject({ from: '2026-01-05', returnPct: expect.closeTo(-10) });
});

it('can replay a recovery after deeper drawdowns push it out of the five visible rows', () => {
  const bars = daily([100, 99, 100, 80, 100, 70, 100, 60, 100, 50, 100, 40]);
  const events = panelHistory(['drawdowns'], bars, bars, 'SPY', '1day', 15)!;
  expect(events.rows.drawdowns).toHaveLength(5);
  const request = { panel: 'drawdowns' as const, from: bars[0].time, to: bars[2].time };
  expect(selectedPeriod(request, events)?.context).toMatchObject({ depthPct: expect.closeTo(-1), recoverySessions: 1 });
});

it('advances a selected month with new sessions until the next month starts', () => {
  const bars = [29, 32, 35, 60].map(day => ({ time: Date.UTC(2026, 0, day) / 1000 }));
  const selected = { panel: 'monthly-returns', from: bars[1].time, to: bars[1].time } as const;
  expect(calendarSelection(selected, bars)).toEqual({ ...selected, to: bars[2].time });
  expect(calendarSelection(selected, bars.slice(1))).toBeNull();
});

it('replays a UTC month at its original chart coordinates across a daylight saving change', () => {
  const bars = [0, 1, 31, 32].map(d => {
    const tradeDay = Date.UTC(2026, 2, d) / 1000;
    return { tradeDay, time: tradeDay - (d < 8 ? 5 : 4) * 3600 };
  });
  const selection = { panel: 'monthly-returns', from: bars[1].time, to: bars[1].time } as const;
  const full = { ...selection, to: bars[2].time };
  expect(calendarSelection(selection, bars)).toEqual(full);
  const revised = [bars[0], bars[2], bars[3]];
  expect(calendarSelection(full, revised)).toEqual({ ...full, from: bars[2].time });
  expect(calendarSelection(selection, revised)).toBeNull();
});

it('reconstructs the comparison around its match date while preserving older endpoint-only views', () => {
  const bars = Array.from({ length: 100 }, (_, time) => ({ time }));
  const selected = { panel: 'similar-periods', from: 19, to: 50 } as const;
  const match = { time: 40, length: 20 };
  expect(calendarSelection({ ...selected, match }, bars)).toEqual({ ...selected, match, from: 20 });
  expect(calendarSelection(selected, bars)).toBeNull(); // Invalid 21-session lookback.
  const legacy = { ...selected, from: 20 };
  expect(calendarSelection(legacy, bars)).toEqual({ ...legacy, match });
  expect(calendarSelection(legacy, bars.slice(0, 71))).toBeNull(); // Outcome overlaps the latest 20.
  expect(calendarSelection(legacy, bars.slice(0, 72))?.match).toEqual(match);
});

it('rebuilds a compression around its release when older bars extend the squeeze', () => {
  const full = daily([...Array(60).fill(100), 150]).map(b => ({ ...b, high: b.close + 1, low: b.close - 1 }));
  const bars = full.slice(20);
  const history = (source: typeof bars) => panelHistory(['squeezes'], bars, source, 'AAPL', '1day', 15);
  const request = { panel: 'squeezes' as const, from: bars[19].time, to: bars[40].time };
  expect(selectedPeriod(request, history(bars))?.start).toBe(19);
  const range = { ...request, from: bars[0].time };
  expect(selectedPeriod(request, history(full))).toMatchObject({
    start: 0, end: 40, selection: range, focus: range,
    context: { from: '2026-01-21', to: '2026-03-02', returnPct: 50 },
  });
});
