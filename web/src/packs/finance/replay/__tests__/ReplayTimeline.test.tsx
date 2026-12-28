import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import type { TimelineMarks } from '../replayModel';
import { ReplayTimeline } from '../ReplayTimeline';
import { STRIP_PAD } from '../timelinePaint';

const COLORS = { track: 'gap', playhead: 'head', up: 'buy', down: 'sell', drawdown: 'dd', band: 'paper', bandMuted: 'backtest' };
const W = 300 + 2 * STRIP_PAD;

/** What was drawn: the points of each path filled, and each rectangle, with the color and strength at the time. */
let shapes: { style: string; xs: number[]; ys?: number[] }[] = [];
let rects: { style: string; alpha: number; x: number; w: number }[] = [];

beforeEach(() => {
  shapes = [];
  rects = [];
  let xs: number[] = [];
  let ys: number[] = [];
  const own: Record<string, unknown> = {
    globalAlpha: 1, fillStyle: '',
    beginPath: () => { xs = []; ys = []; }, moveTo: (x: number, y: number) => { xs.push(x); ys.push(y); }, lineTo: (x: number, y: number) => { xs.push(x); ys.push(y); }, arcTo: (x: number) => xs.push(x),
    fill: () => shapes.push({ style: own.fillStyle as string, xs, ys }),
    fillRect: (x: number, _y: number, w: number) => rects.push({ style: own.fillStyle as string, alpha: own.globalAlpha as number, x, w }),
  };
  const ctx = new Proxy(own, { get: (o, k) => (k in o ? o[k as string] : () => {}) });
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(ctx as never);
  vi.spyOn(HTMLCanvasElement.prototype, 'clientWidth', 'get').mockReturnValue(W);
  vi.spyOn(HTMLCanvasElement.prototype, 'clientHeight', 'get').mockReturnValue(34);
});
afterEach(() => vi.restoreAllMocks());

const none = { fillBar: new Int32Array(0), fillSide: new Int8Array(0), fillMine: new Uint8Array(0) };
/** A backtest on bars 0 to 50, none to 60, a paper account to 100, each down on every bar. */
const TWO: TimelineMarks = {
  ...none,
  ddBar: Int32Array.from({ length: 92 }, (_, r) => (r <= 50 ? r : r + 9)), dd: new Float64Array(92).fill(-0.1),
  ddStretch: Int32Array.from({ length: 92 }, (_, r) => (r <= 50 ? 0 : 1)),
  bands: [{ lo: 0, hi: 50, label: 'Backtest', muted: true }, { lo: 60, hi: 100, label: 'Paper', muted: false }],
};
const draw = (marks: TimelineMarks | null, idx = 0, onSeek = (_bar: number) => {}) => render(
  <ReplayTimeline lo={0} hi={100} idx={idx} marks={marks} colors={COLORS} onSeek={onSeek} label="Replay position" valueText="" />,
);
const ends = (style: string) => shapes.filter((s) => s.style === style).map((s) => [Math.min(...s.xs), Math.max(...s.xs)]);

it('draws each account and its drawdown on its own stretch, and only a line between them', () => {
  draw(TWO);
  const [backtest] = ends('backtest');
  const [paper] = ends('paper');
  expect(backtest).toEqual([STRIP_PAD, STRIP_PAD + 150]);
  expect(paper).toEqual([STRIP_PAD + 180, W - STRIP_PAD]);
  expect(ends('dd')).toEqual([backtest, paper]);
  const line = rects.find((r) => r.style === 'gap')!;
  expect(line.x).toBeGreaterThan(backtest[1]);
  expect(line.x + line.w).toBeLessThan(paper[0]);
});

it('draws no account\'s drawdown on the next, even from a row that shows on its first bar', () => {
  // The backtest's last row is of a weekend, so it shows on paper's first bar; paper itself is never down.
  draw({
    ...none, ddBar: Int32Array.from([0, 60, 70, 100]), dd: Float64Array.from([-0.1, -0.2, 0, 0]), ddStretch: Int32Array.from([0, 0, 1, 1]),
    bands: [{ lo: 0, hi: 59, label: 'Backtest', muted: true }, { lo: 60, hi: 100, label: 'Paper', muted: false }],
  });
  const paper = shapes.filter((s) => s.style === 'dd')[1];
  expect(paper.ys!.every((y) => y === paper.ys![0])).toBe(true);
});

it('carries the last drawdown known to the end of its account', () => {
  draw({ ...TWO, ddBar: Int32Array.from([0, 20, 60, 100]), dd: Float64Array.from([0, -0.2, 0, 0]), ddStretch: Int32Array.from([0, 0, 1, 1]) });
  const [backtest] = shapes.filter((s) => s.style === 'dd');
  const deepest = Math.max(...backtest.ys!);
  expect(Math.max(...backtest.xs.filter((_, i) => backtest.ys![i] === deepest))).toBe(ends('backtest')[0][1]);
});

it('repaints on a resize after the feed gains stretches', () => {
  const watched = new Set<Element>();
  vi.stubGlobal('ResizeObserver', class { observe(el: Element) { watched.add(el); } disconnect() { watched.clear(); } unobserve() {} });
  const strip = (marks: TimelineMarks | null) => <ReplayTimeline lo={0} hi={100} idx={0} marks={marks} colors={COLORS} onSeek={() => {}} label="Replay position" valueText="" />;
  const { rerender } = render(strip(null));
  rerender(strip(TWO));
  expect(watched.has(screen.getByRole('slider'))).toBe(true);
  vi.unstubAllGlobals();
});

it('gives each label room up to the next, so long ones never lie over each other', () => {
  const three = [[0, 40], [50, 80], [90, 100]].map(([lo, hi], k) => ({ lo, hi, label: `A long name of account number ${k}`, muted: false }));
  draw({ ...none, ddBar: new Int32Array(0), dd: new Float64Array(0), ddStretch: new Int32Array(0), bands: three });
  const share = (v: string) => parseFloat(v.replace('calc(', '')) / 100;
  const spans = screen.getAllByRole('button').map((b) => {
    const room = share(b.style.maxWidth);
    return b.style.right ? [1 - share(b.style.right) - room, 1 - share(b.style.right)] : [share(b.style.left), share(b.style.left) + room];
  });
  expect(spans).toHaveLength(3);
  for (let k = 0; k < 3; k++) {
    expect(spans[k][1] - spans[k][0]).toBeGreaterThan(0.1);
    if (k) expect(spans[k][0]).toBeGreaterThanOrEqual(spans[k - 1][1] - 1e-9);
  }
});

it('shows the playhead whole at either end', () => {
  const { unmount } = draw(TWO, 0);
  unmount();
  draw(TWO, 100);
  for (const [from, to] of ends('head')) {
    expect(from).toBeGreaterThanOrEqual(0);
    expect(to).toBeLessThanOrEqual(W);
  }
  expect(ends('head')).toHaveLength(2);
});

it('keeps the marks of a busy account apart, the chart symbol\'s over the others', () => {
  const n = 1000;
  const fillBar = Int32Array.from({ length: n }, (_, k) => Math.floor((k * 101) / n));
  draw({ ...TWO, fillBar, fillSide: new Int8Array(n).fill(1), fillMine: Uint8Array.from(fillBar, (b) => (b < 50 ? 1 : 0)) });
  const buys = rects.filter((r) => r.style === 'buy').sort((a, b) => a.x - b.x);
  for (let k = 1; k < buys.length; k++) expect(buys[k].x).toBeGreaterThanOrEqual(buys[k - 1].x + buys[k - 1].w + 1);
  expect(buys[0].alpha).toBe(1);
  expect(buys[buys.length - 1].alpha).toBeLessThan(0.5);
});

it('goes to the bar under the pointer, the first and last at the strip\'s own ends', () => {
  vi.useFakeTimers({ toFake: ['requestAnimationFrame', 'cancelAnimationFrame'] });
  const onSeek = vi.fn();
  draw(null, 0, onSeek);
  const strip = screen.getByRole('slider');
  vi.spyOn(strip, 'getBoundingClientRect').mockReturnValue({ left: 0, width: W } as DOMRect);
  strip.setPointerCapture = () => {};
  for (const x of [0, STRIP_PAD + 150, W]) {
    fireEvent.pointerDown(strip, { clientX: x });
    act(() => { vi.advanceTimersByTime(20); });
  }
  expect(onSeek.mock.calls).toEqual([[0], [50], [100]]);
  vi.useRealTimers();
});
