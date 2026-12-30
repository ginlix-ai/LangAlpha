import React from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import type { IChartApi } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import type { ReplayFeed } from '../replayFeed';
import { ReplaySession, type ReplayHost } from '../ReplaySession';
import { ReplayTransport } from '../ReplayTransport';
import { ReplayReadout } from '../ReplayReadout';

const DAY = 86400;
const D0 = Date.UTC(2023, 0, 2) / 1000;
const bars = (count: number): ChartBar[] => Array.from({ length: count }, (_, i) => {
  const close = 100 + i;
  return { time: D0 + i * DAY, open: close, high: close + 1, low: close - 1, close, volume: 1000 };
});
const BARS = bars(200);
/** Long enough to hold the lookback before `FEED`. */
const FEED_BARS = bars(250);
const at = (bar: number) => D0 + bar * DAY + 21 * 3600;
const COLORS = { track: '#111', playhead: '#fff', up: '#0f0', down: '#f00', drawdown: '#f00', band: '#00f', bandMuted: '#888' };

function hostSpy() {
  return {
    draw: vi.fn<ReplayHost['draw']>(),
    step: vi.fn<ReplayHost['step']>(),
    sync: vi.fn<ReplayHost['sync']>(),
    restore: vi.fn<ReplayHost['restore']>(),
  };
}

function setup(live = BARS) {
  const host = hostSpy();
  const session = new ReplaySession({ chart: { current: null }, series: { current: null }, liveTape: { current: live } });
  session.connect(host);
  session.setContext({ symbol: 'AAPL', interval: '1day' });
  session.liveLoaded(undefined);
  return { host, session };
}

const FEED: ReplayFeed = {
  title: 'Run #12 · SMA 10/30',
  interval: '1day',
  currency: 'USD',
  start: at(210),
  end: at(240),
  symbols: ['AAPL', 'MSFT'],
  fills: { time: [at(215), at(225)], symbol: [0, 0], qty: [10, -10] },
  ledger: { time: [at(210), at(220), at(230)], equity: [10000, 10050, 10100], cash: [10000, 7350, 10100] },
  holdings: { AAPL: { qty: [0, 10, 0], avgCost: [null, 265, null] } },
  notes: ['One row every ten bars'],
};

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
});
afterEach(() => vi.useRealTimers());

describe('plain bar replay', () => {
  it('starts 60% into the bars, cut there, and steps forward by appending', () => {
    const { host, session } = setup();
    act(() => session.startPlain());
    const start = Math.round(199 * 0.6);
    expect(session.getState()).toMatchObject({ active: true, mode: 'plain', idx: start, lo: 0, hi: 199 });
    expect(host.draw).toHaveBeenLastCalledWith(BARS.slice(0, start + 1), undefined);
    // The header's quote is the bar at the playhead, against the one before it.
    expect(session.getState().quote).toMatchObject({ bar: BARS[start], prevClose: BARS[start - 1].close, high52: null });

    render(<ReplayTransport session={session} colors={COLORS} />);
    fireEvent.click(screen.getByRole('button', { name: /Forward one bar/ }));
    expect(host.step).toHaveBeenLastCalledWith(BARS, start + 1, false);
    expect(host.sync).toHaveBeenLastCalledWith(BARS.slice(0, start + 2));

    // Back a bar redraws rather than appends.
    host.draw.mockClear();
    fireEvent.click(screen.getByRole('button', { name: /Back one bar/ }));
    expect(host.draw).toHaveBeenCalledWith(BARS.slice(0, start + 1), undefined);
  });

  it('places the playhead among the bars on screen, not in the margin past the last one', () => {
    const host = hostSpy();
    let view = { from: 150, to: 260 };
    const scale = {
      options: () => ({ shiftVisibleRangeOnNewBar: true }),
      applyOptions: vi.fn(),
      getVisibleLogicalRange: () => view,
      setVisibleLogicalRange: (range: typeof view) => { view = range; },
    };
    const chart = { timeScale: () => scale, panes: () => [] } as unknown as IChartApi;
    const session = new ReplaySession({ chart: { current: chart }, series: { current: null }, liveTape: { current: BARS } });
    session.connect(host);
    session.setContext({ symbol: 'AAPL', interval: '1day' });
    act(() => session.startPlain());
    // Bars 150 to 199 are on screen; 60% of the way through them.
    expect(session.getState().idx).toBe(Math.round(150 + 49 * 0.6));
  });

  it('draws the bars past the playhead greyed when the future is shown', () => {
    const { host, session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    fireEvent.click(screen.getByRole('button', { name: 'Show future' }));
    const idx = session.getState().idx;
    expect(host.draw).toHaveBeenLastCalledWith(BARS.slice(0, idx + 1), BARS.slice(idx + 1));
    // A step forward then replaces the greyed bar in place.
    fireEvent.click(screen.getByRole('button', { name: /Forward one bar/ }));
    expect(host.step).toHaveBeenLastCalledWith(BARS, idx + 1, true);
  });

  it('plays on the clock at the chosen speed and stops at the last bar', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    fireEvent.change(screen.getByRole('combobox', { name: 'Playback speed' }), { target: { value: '32' } });
    const from = session.getState().idx;
    fireEvent.click(screen.getByRole('button', { name: /Play/ }));
    expect(screen.getByRole('button', { name: /Pause/ })).toBeTruthy();
    // 32x is 80 bars a second.
    act(() => { vi.advanceTimersByTime(500); });
    expect(session.getState().idx - from).toBeGreaterThanOrEqual(35);
    act(() => { vi.advanceTimersByTime(5000); });
    expect(session.getState()).toMatchObject({ idx: 199, playing: false });
  });

  it('answers Space, the arrows and the brackets, but not while typing', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<><input aria-label="note" /><ReplayTransport session={session} colors={COLORS} /></>);
    const idx = session.getState().idx;

    fireEvent.keyDown(document.body, { key: 'ArrowRight' });
    expect(session.getState().idx).toBe(idx + 1);
    fireEvent.keyDown(document.body, { key: 'ArrowLeft' });
    fireEvent.keyDown(document.body, { key: 'ArrowLeft' });
    expect(session.getState().idx).toBe(idx - 1);

    fireEvent.keyDown(document.body, { key: ' ', code: 'Space' });
    expect(session.getState().playing).toBe(true);
    fireEvent.keyDown(document.body, { key: ' ', code: 'Space' });
    expect(session.getState().playing).toBe(false);

    const field = screen.getByRole('textbox', { name: 'note' });
    fireEvent.keyDown(field, { key: 'ArrowRight' });
    fireEvent.keyDown(field, { key: ' ', code: 'Space' });
    expect(session.getState()).toMatchObject({ idx: idx - 1, playing: false });

    // With a modifier the keys belong to the browser.
    fireEvent.keyDown(document.body, { key: 'ArrowRight', metaKey: true });
    expect(session.getState().idx).toBe(idx - 1);
  });

  it('answers only on its chart among a page\'s own content, and leaves the rest of the page its keys', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<><p>Notes</p><div className="market-chart-container" data-testid="chart" tabIndex={-1}><ReplayTransport session={session} colors={COLORS} embedded /></div><a href="#notes">Read on</a></>);
    // A plain replay goes back to the live chart from there too.
    expect(screen.getByRole('button', { name: /Exit/ })).toBeTruthy();
    const idx = session.getState().idx;
    // Space scrolls the page.
    expect(fireEvent.keyDown(document.body, { key: ' ', code: 'Space' })).toBe(true);
    fireEvent.keyDown(document.body, { key: 'ArrowRight' });
    expect(session.getState()).toMatchObject({ idx, playing: false });
    const chart = screen.getByTestId('chart');
    chart.focus();
    fireEvent.keyDown(chart, { key: 'ArrowRight' });
    expect(session.getState().idx).toBe(idx + 1);
    expect(fireEvent.keyDown(chart, { key: ' ', code: 'Space' })).toBe(false);
    expect(session.getState().playing).toBe(true);
    // The focus says where the reader is, wherever the pointer lies.
    vi.spyOn(chart, 'matches').mockReturnValue(true);
    const link = screen.getByRole('link');
    link.focus();
    expect(fireEvent.keyDown(link, { key: 'ArrowRight' })).toBe(true);
    link.blur();
    expect(fireEvent.keyDown(document.body, { key: 'ArrowRight' })).toBe(false);
  });

  it('leaves the keys to a dialog open over it, but not to the sheet it is in', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<><div role="dialog" aria-label="over" />
      <div role="dialog" aria-label="sheet"><ReplayTransport session={session} colors={COLORS} /></div></>);
    const idx = session.getState().idx;

    const over = screen.getByRole('dialog', { name: 'over' });
    fireEvent.keyDown(over, { key: 'ArrowRight' });
    fireEvent.keyDown(over, { key: ' ', code: 'Space' });
    expect(session.getState()).toMatchObject({ idx, playing: false });

    fireEvent.keyDown(screen.getByRole('dialog', { name: 'sheet' }), { key: 'ArrowRight' });
    expect(session.getState().idx).toBe(idx + 1);
  });

  it('leaves [ and ] alone, with no trades to jump between', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    const idx = session.getState().idx;
    for (const key of ['[', ']']) {
      const event = new KeyboardEvent('keydown', { key, bubbles: true, cancelable: true });
      document.body.dispatchEvent(event);
      expect(event.defaultPrevented, key).toBe(false);
    }
    expect(session.getState().idx).toBe(idx);
  });

  it('leaves Space and the arrows to a focused control, but not on the timeline', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    const idx = session.getState().idx;

    // Space on a focused Exit presses Exit, and nothing else.
    const exit = screen.getByRole('button', { name: /Exit/ });
    fireEvent.keyDown(exit, { key: ' ', code: 'Space' });
    expect(session.getState()).toMatchObject({ active: true, playing: false });
    // Its release is the browser's: nothing holds it back.
    expect(fireEvent.keyUp(exit, { key: ' ', code: 'Space' })).toBe(true);

    // Space on a focused toggle presses it, and does not play.
    const future = screen.getByRole('button', { name: 'Show future' });
    fireEvent.keyDown(future, { key: ' ', code: 'Space' });
    expect(session.getState().playing).toBe(false);
    fireEvent.keyDown(future, { key: 'ArrowRight' });
    expect(session.getState().idx).toBe(idx);

    // The timeline's arrows are the replay's; Home and End go to either end.
    const timeline = screen.getByRole('slider', { name: 'Replay position' });
    fireEvent.keyDown(timeline, { key: 'ArrowRight' });
    expect(session.getState().idx).toBe(idx + 1);
    fireEvent.keyDown(timeline, { key: 'Home' });
    act(() => { vi.advanceTimersByTime(20); });
    expect(session.getState().idx).toBe(0);
    fireEvent.keyDown(timeline, { key: 'End' });
    act(() => { vi.advanceTimersByTime(20); });
    expect(session.getState().idx).toBe(199);
  });

  it('plays on Space after a click on one of its buttons, which the keyboard\'s own press keeps', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    const step = screen.getByRole('button', { name: 'Forward one bar (→)' });
    step.focus();
    fireEvent.click(step, { detail: 0 });
    expect(step).toHaveFocus();
    fireEvent.click(step, { detail: 1 });
    expect(step).not.toHaveFocus();
    fireEvent.keyDown(document.activeElement!, { key: ' ', code: 'Space' });
    expect(session.getState().playing).toBe(true);
  });

  it('keeps the focus of a speed picked from the keyboard, and lets go of one picked with a pointer', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    const speed = screen.getByRole('combobox', { name: 'Playback speed' });
    speed.focus();
    fireEvent.pointerDown(speed);
    fireEvent.change(speed, { target: { value: '8' } });
    expect(speed).not.toHaveFocus();
    speed.focus();
    fireEvent.keyDown(speed, { key: 'ArrowRight' });
    fireEvent.change(speed, { target: { value: '16' } });
    expect(session.getState().speed).toBe(16);
    expect(speed).toHaveFocus();
  });

  it('stacks the date, the timeline and the play controls on a narrow chart, the switches keeping their names', () => {
    const { session } = setup();
    act(() => session.startPlain());
    const { rerender } = render(<ReplayTransport session={session} colors={COLORS} narrow />);
    const order = () => [...screen.getByRole('toolbar').children].map((el) => el.className);
    expect(order()).toEqual(['replay-right', 'replay-timeline', 'replay-controls']);
    expect(screen.queryByText('Follow')).toBeNull();
    const follow = screen.getByRole('button', { name: 'Follow' });
    // Widening moves the rows, and the focus stays where it was.
    follow.focus();
    rerender(<ReplayTransport session={session} colors={COLORS} />);
    expect(order()).toEqual(['replay-controls', 'replay-timeline', 'replay-right']);
    expect(screen.getByText('Follow')).toBe(follow);
  });

  it('toggles once for a held Space', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    fireEvent.keyDown(document.body, { key: ' ', code: 'Space' });
    fireEvent.keyDown(document.body, { key: ' ', code: 'Space', repeat: true });
    fireEvent.keyDown(document.body, { key: ' ', code: 'Space', repeat: true });
    expect(session.getState().playing).toBe(true);
  });

  it('offers no future toggle where the chart draws no candles', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} futureToggle={false} />);
    expect(screen.queryByRole('button', { name: 'Show future' })).toBeNull();
  });

  it('turns Follow off when the reader takes the camera, and back on from its button', () => {
    const { session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    const follow = screen.getByRole('button', { name: /Follow/ });
    expect(follow.getAttribute('aria-pressed')).toBe('true');
    act(() => session.noteManualCamera());
    expect(follow.getAttribute('aria-pressed')).toBe('false');
    fireEvent.click(follow);
    expect(follow.getAttribute('aria-pressed')).toBe('true');
  });

  it('gives the live chart back, at the view it left, on Exit', () => {
    const { host, session } = setup();
    act(() => session.startPlain());
    render(<ReplayTransport session={session} colors={COLORS} />);
    fireEvent.click(screen.getByRole('button', { name: /Exit/ }));
    expect(session.getState().active).toBe(false);
    expect(host.restore).toHaveBeenCalledTimes(1);
  });
});

describe('feed replay', () => {
  function feedSetup() {
    const { host, session } = setup(FEED_BARS);
    const onExit = vi.fn(() => session.setRequest(null));
    const onSymbol = vi.fn();
    act(() => session.setRequest({ account: 'run-12', feed: FEED, status: 'ready', onExit, onSymbol }));
    return { host, session, onExit, onSymbol };
  }

  it('starts at the feed\'s first bar on the chart\'s own bars when they reach back far enough', () => {
    const { host, session } = feedSetup();
    expect(session.getState()).toMatchObject({ active: true, mode: 'feed', status: 'ready', idx: 210, lo: 210, hi: 240 });
    expect(host.draw).toHaveBeenLastCalledWith(FEED_BARS.slice(0, 211), undefined);
    expect(session.ownsTape).toBe(true);
  });

  it('jumps between the chart symbol\'s trades with [ and ]', () => {
    const { session } = feedSetup();
    render(<ReplayTransport session={session} colors={COLORS} symbols={FEED.symbols} onSymbol={() => {}} />);
    fireEvent.keyDown(document.body, { key: ']' });
    expect(session.getState().idx).toBe(215);
    fireEvent.keyDown(document.body, { key: ']' });
    expect(session.getState().idx).toBe(225);
    fireEvent.keyDown(document.body, { key: '[' });
    expect(session.getState().idx).toBe(215);
    expect(screen.getByRole('button', { name: /Previous trade/ }).hasAttribute('disabled')).toBe(true);
  });

  it('marks the fills that are in and reads the account at the playhead', () => {
    const { session } = feedSetup();
    render(<ReplayReadout session={session} />);
    expect(screen.getByText('Run #12 · SMA 10/30')).toBeTruthy();
    expect(screen.getByText('One row every ten bars')).toBeTruthy();
    act(() => session.seek(220));
    expect(session.getMarkers()).toHaveLength(1);
    expect(session.getMarkers()[0]).toMatchObject({ position: 'belowBar', shape: 'arrowUp', text: expect.stringContaining('10') });
    expect(screen.getByText('$10,050')).toBeTruthy();
    expect(screen.getByText('10 @ $265.00')).toBeTruthy();
    act(() => session.seek(230));
    expect(session.getMarkers()).toHaveLength(2);
    expect(screen.getByText('Flat')).toBeTruthy();
  });

  it('lists the feed\'s symbols as the chart spells them, the chart\'s own picked', () => {
    const { session, onSymbol } = feedSetup();
    act(() => session.setContext({ symbol: '0700.HK', interval: '1day' }));
    render(<ReplayTransport session={session} colors={COLORS} symbols={['700.HK', 'brk.b']} onSymbol={onSymbol} />);
    const picker = screen.getByRole<HTMLSelectElement>('combobox', { name: 'Symbol' });
    expect([...picker.options].map((o) => o.value)).toEqual(['0700.HK', 'BRK-B']);
    expect(picker.value).toBe('0700.HK');
    fireEvent.change(picker, { target: { value: 'BRK-B' } });
    expect(onSymbol).toHaveBeenCalledWith('BRK-B');
  });

  it('offers the feed\'s one symbol from a chart on another, and no picker on that symbol\'s own', () => {
    const { session, onSymbol } = feedSetup();
    const transport = <ReplayTransport session={session} colors={COLORS} symbols={['MSFT']} onSymbol={onSymbol} />;
    render(transport);
    fireEvent.change(screen.getByRole('combobox', { name: 'Symbol' }), { target: { value: 'MSFT' } });
    expect(onSymbol).toHaveBeenCalledWith('MSFT');
    act(() => session.setContext({ symbol: 'MSFT', interval: '1day' }));
    expect(screen.queryByRole('combobox', { name: 'Symbol' })).toBeNull();
  });

  it('keeps the focus of a symbol picked from the keyboard, and lets go of one picked with a pointer', () => {
    const { session, onSymbol } = feedSetup();
    render(<ReplayTransport session={session} colors={COLORS} symbols={FEED.symbols} onSymbol={onSymbol} />);
    const picker = screen.getByRole('combobox', { name: 'Symbol' });
    picker.focus();
    fireEvent.keyDown(picker, { key: 'ArrowDown' });
    fireEvent.change(picker, { target: { value: 'MSFT' } });
    expect(onSymbol).toHaveBeenCalledTimes(1);
    expect(picker).toHaveFocus();
    fireEvent.pointerDown(picker);
    fireEvent.change(picker, { target: { value: 'MSFT' } });
    expect(picker).not.toHaveFocus();
  });

  it('switches symbols through its host and leaves through it', () => {
    const { host, session, onExit, onSymbol } = feedSetup();
    render(<ReplayTransport session={session} colors={COLORS} symbols={FEED.symbols} onSymbol={onSymbol} />);
    fireEvent.change(screen.getByRole('combobox', { name: 'Symbol' }), { target: { value: 'MSFT' } });
    expect(onSymbol).toHaveBeenCalledWith('MSFT');
    fireEvent.click(screen.getByRole('button', { name: /Exit/ }));
    expect(onExit).toHaveBeenCalled();
    expect(session.getState().active).toBe(false);
    expect(host.restore).toHaveBeenCalledWith(null, []);
  });

  it('waits on a feed still loading and says when it failed', () => {
    const { session } = setup();
    act(() => session.setRequest({ account: 'run-12', feed: null, status: 'loading', onExit: () => {} }));
    render(<ReplayTransport session={session} colors={COLORS} />);
    expect(screen.getByText('Loading the replay…')).toBeTruthy();
    act(() => session.setRequest({ account: 'run-12', feed: null, status: 'error', onExit: () => {} }));
    expect(screen.getByText('This replay could not be loaded.')).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull();
  });

  it('offers to read a failed feed again where that could help', () => {
    const { session } = setup();
    act(() => session.setRequest({ account: 'run-12', feed: null, status: 'error', onExit: null }));
    const onRetry = vi.fn();
    render(<ReplayTransport session={session} colors={COLORS} onRetry={onRetry} />);
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(onRetry).toHaveBeenCalledOnce();
  });
});
