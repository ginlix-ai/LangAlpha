import React from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import type { IChartApi } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { ReplaySession, type ReplayHost } from '../ReplaySession';
import { ReplayTransport } from '../ReplayTransport';

const DAY = 86400;
const D0 = Date.UTC(2023, 0, 2) / 1000;
const BARS: ChartBar[] = Array.from({ length: 200 }, (_, i) => {
  const close = 100 + i;
  return { time: D0 + i * DAY, open: close, high: close + 1, low: close - 1, close, volume: 1000 };
});
const COLORS = { track: '#111', played: '#222', playhead: '#fff' };

function hostSpy() {
  return {
    draw: vi.fn<ReplayHost['draw']>(),
    step: vi.fn<ReplayHost['step']>(),
    sync: vi.fn<ReplayHost['sync']>(),
    restore: vi.fn<ReplayHost['restore']>(),
  };
}

function setup() {
  const host = hostSpy();
  const session = new ReplaySession({ chart: { current: null }, liveTape: { current: BARS } });
  session.connect(host);
  session.setContext({ symbol: 'AAPL', interval: '1day' });
  return { host, session };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
});
afterEach(() => vi.useRealTimers());

describe('plain bar replay', () => {
  it('starts 60% into the bars, cut there, and steps forward by appending', () => {
    const { host, session } = setup();
    act(() => session.startPlain());
    const start = Math.round(199 * 0.6);
    expect(session.getState()).toMatchObject({ active: true, idx: start, lo: 0, hi: 199 });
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
    const session = new ReplaySession({ chart: { current: chart }, liveTape: { current: BARS } });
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
    fireEvent.click(screen.getByRole('checkbox', { name: 'Show future' }));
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

  it('answers Space and the arrows, but not while typing', () => {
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

    // Space on the focused checkbox ticks it, and does not play.
    const future = screen.getByRole('checkbox', { name: 'Show future' });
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
    expect(screen.queryByRole('checkbox', { name: 'Show future' })).toBeNull();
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
