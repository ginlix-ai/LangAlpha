import React from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import type { ChartBar } from '@/lib/bars';
import type { ReplayFeed } from '../replayFeed';
import { ReplaySession, type ReplayHost } from '../ReplaySession';
import { ReplayTransport } from '../ReplayTransport';
import { ReplayReadout } from '../ReplayReadout';

/**
 * A feed of two accounts as a reader meets it: a backtest, no account for a
 * few bars, then a paper account still going on, on the real session,
 * transport and readout.
 */

const DAY = 86400;
const D0 = Date.UTC(2023, 0, 2) / 1000;
const BARS: ChartBar[] = Array.from({ length: 250 }, (_, i) => ({ time: D0 + i * DAY, open: 100, high: 101, low: 99, close: 100, volume: 1 }));
const at = (bar: number) => D0 + bar * DAY + 21 * 3600;
const COLORS = { track: '#111', playhead: '#fff', up: '#0f0', down: '#f00', drawdown: '#f00', band: '#00f', bandMuted: '#888' };
const rows = [205, 210, 215, 220, 226, 230, 235, 240];

const FEED: ReplayFeed = {
  title: 'Momentum', interval: '1day', currency: 'USD', start: at(205), end: at(240), symbols: ['AAPL'],
  stretches: [{ label: 'Backtest', start: at(205), end: at(220), muted: true }, { label: 'Paper', start: at(226), end: at(240) }],
  fills: { time: [at(210), at(230)], symbol: [0, 0], qty: [10, 5] },
  ledger: { time: rows.map(at), equity: [10000, 10100, 10200, 10300, 1000, 1010, 1020, 1030] },
  holdings: { AAPL: { qty: [0, 10, 10, 10, 0, 5, 5, 5] } },
  open: { since: at(240), asOf: at(240), refresh: 60 },
};

/** A session on `feed`, its bars in: an account still going on reads its own. */
async function setup(feed = FEED) {
  const host: ReplayHost = { draw: vi.fn(), step: vi.fn(), sync: vi.fn(), restore: vi.fn() };
  const loadTape = () => Promise.resolve({ bars: BARS });
  const session = new ReplaySession({ chart: { current: null }, series: { current: null }, liveTape: { current: BARS }, loadTape });
  session.connect(host);
  session.setContext({ symbol: 'AAPL', interval: '1day' });
  session.liveLoaded(undefined);
  await act(async () => session.setRequest({ account: 'run-12', feed, status: 'ready', onExit: () => {} }));
  render(<><ReplayTransport session={session} colors={COLORS} /><ReplayReadout session={session} /></>);
  return session;
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
});
afterEach(() => vi.useRealTimers());

describe('a replay of accounts one after another', () => {
  it('labels each stretch over the timeline, a press going to its start', async () => {
    const session = await setup();
    act(() => session.play());
    fireEvent.click(screen.getByRole('button', { name: 'Go to the start of Paper' }));
    expect(session.getState()).toMatchObject({ idx: 226, playing: false });
    fireEvent.click(screen.getByRole('button', { name: 'Go to the start of Backtest' }));
    expect(session.getState().idx).toBe(205);
  });

  it('names the account at the playhead, and says there is none between two', async () => {
    const session = await setup();
    act(() => session.seek(212));
    expect(screen.getByText('Account')).toBeTruthy();
    expect(screen.getByText('Backtest', { selector: 'dd' })).toBeTruthy();
    expect(screen.getByRole('slider').getAttribute('aria-valuetext')).toMatch(/, Backtest$/);

    act(() => session.seek(223));
    expect(screen.getByText('No account between Backtest and Paper')).toBeTruthy();
    expect(screen.queryByText('Equity')).toBeNull();
    expect(screen.getByRole('slider').getAttribute('aria-valuetext')).toMatch(/, no account$/);

    act(() => session.seek(232));
    expect(screen.getByText('Paper', { selector: 'dd' })).toBeTruthy();
  });

  it('goes to the moving end with Live, pressed while it is there', async () => {
    const session = await setup();
    act(() => session.seek(220));
    const live = screen.getByRole('button', { name: 'Live' });
    expect(live.getAttribute('aria-pressed')).toBe('false');
    expect(live.getAttribute('title')).toBe('Go to the latest records');
    fireEvent.click(live);
    expect(session.getState().idx).toBe(240);
    expect(live.getAttribute('aria-pressed')).toBe('true');
    expect(live.getAttribute('title')).toBe('Showing the latest records');
  });

  it('says figures that are not settled are so, as of when they were priced', async () => {
    const session = await setup();
    act(() => session.seek(240));
    expect(screen.getByText(/^As of .*17:00, not settled$/)).toBeTruthy();
    act(() => session.seek(236));
    expect(screen.queryByText(/not settled/)).toBeNull();
  });

  it('says the newest records could not be read, and shows them as the latest no more, until they are', async () => {
    const session = await setup();
    const request = { account: 'run-12', feed: FEED, status: 'ready', onExit: () => {} } as const;
    act(() => session.seek(240));
    const live = screen.getByRole('button', { name: 'Live' });
    act(() => session.setRequest({ ...request, stale: true }));
    expect(screen.getByText(/^The newest records could not be read, so this stops at .*17:00\.$/)).toBeTruthy();
    expect(live.getAttribute('aria-pressed')).toBe('false');
    expect(live.getAttribute('title')).toMatch(/could not be read/);
    expect(session.getState().idx).toBe(240);
    act(() => session.setRequest(request));
    expect(screen.queryByText(/could not be read/)).toBeNull();
    expect(live.getAttribute('aria-pressed')).toBe('true');
  });

  it('offers no Live for an account that has stopped', async () => {
    await setup({ ...FEED, open: undefined });
    expect(screen.queryByRole('button', { name: 'Live' })).toBeNull();
  });
});
