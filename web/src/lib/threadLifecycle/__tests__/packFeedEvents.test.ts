/**
 * A pack's own events on the user feed: the feed's default branch hands one a
 * pack declares to its handler, ignores one no pack declares, and reads on
 * past a handler that throws or rejects, reporting it once per type.
 */
import { QueryClient } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ShellPart } from '@/packs/slots/shell';

const transport = vi.hoisted(() => ({
  getAuthHeaders: vi.fn(),
  streamFetch: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api/transport', () => transport);

const handlers = vi.hoisted(() => ({
  changed: vi.fn(),
  broken: vi.fn(() => {
    throw new Error('handler failed');
  }),
  rejects: vi.fn(async () => {
    throw new Error('async handler failed');
  }),
}));
const sentry = vi.hoisted(() => ({ reportCaughtError: vi.fn() }));
vi.mock('@/lib/sentry', () => sentry);
vi.mock('virtual:packs/shell', () => {
  const part: ShellPart = {
    feedEvents: { 'p.changed': handlers.changed, 'p.broken': handlers.broken, 'p.rejects': handlers.rejects },
  };
  return { default: [{ pack: 'p', part }], usePackGates: () => ({}) };
});

import { startThreadLifecycleFeed, stopThreadLifecycleFeed } from '../feedClient';

let emit: (event: Record<string, unknown>) => void = () => {};
let queryClient: QueryClient;

beforeEach(async () => {
  vi.useFakeTimers();
  queryClient = new QueryClient();
  handlers.changed.mockClear();
  handlers.broken.mockClear();
  handlers.rejects.mockClear();
  sentry.reportCaughtError.mockClear();
  transport.getAuthHeaders.mockResolvedValue({});
  transport.streamFetch.mockImplementation(
    (_url: string, opts: RequestInit, onEvent: (event: Record<string, unknown>) => void) =>
      new Promise((resolve) => {
        emit = onEvent;
        (opts.signal as AbortSignal).addEventListener('abort', () => resolve({ disconnected: false, aborted: true }));
      }),
  );
  startThreadLifecycleFeed(queryClient);
  await vi.advanceTimersByTimeAsync(0);
});

afterEach(async () => {
  stopThreadLifecycleFeed();
  await vi.advanceTimersByTimeAsync(0);
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('a pack event on the user feed', () => {
  it("reaches the pack's handler with the whole frame and the query client", () => {
    const frame = { event: 'thread_lifecycle', v: 1, type: 'p.changed', list_id: 'l1' };
    emit(frame);
    expect(handlers.changed).toHaveBeenCalledTimes(1);
    expect(handlers.changed).toHaveBeenCalledWith(frame, { queryClient });
  });

  it('is ignored when no pack declares its type', () => {
    emit({ event: 'thread_lifecycle', v: 1, type: 'p.unknown' });
    emit({ event: 'thread_lifecycle', v: 1, type: 'q.changed' });
    emit({ event: 'thread_lifecycle', v: 1, type: 'toString' });
    expect(handlers.changed).not.toHaveBeenCalled();
    expect(handlers.broken).not.toHaveBeenCalled();
  });

  it('reads on past a handler that throws, which is reported once, to the console and to error reporting', () => {
    const report = vi.spyOn(console, 'error').mockImplementation(() => {});
    emit({ event: 'thread_lifecycle', v: 1, type: 'p.broken' });
    emit({ event: 'thread_lifecycle', v: 1, type: 'p.broken' });
    emit({ event: 'thread_lifecycle', v: 1, type: 'p.changed' });
    expect(handlers.broken).toHaveBeenCalledTimes(2);
    expect(handlers.changed).toHaveBeenCalledTimes(1);
    expect(report).toHaveBeenCalledTimes(1);
    expect(String(report.mock.calls[0][0])).toContain('"p.broken"');
    expect(sentry.reportCaughtError).toHaveBeenCalledTimes(1);
    expect(sentry.reportCaughtError).toHaveBeenCalledWith(new Error('handler failed'), { pack: 'p', pack_feed_event: 'p.broken' });
  });

  // A rejection that escaped would also fail the run as an unhandled one.
  it('catches an async handler that rejects, reported once like a throw', async () => {
    const report = vi.spyOn(console, 'error').mockImplementation(() => {});
    emit({ event: 'thread_lifecycle', v: 1, type: 'p.rejects' });
    emit({ event: 'thread_lifecycle', v: 1, type: 'p.rejects' });
    emit({ event: 'thread_lifecycle', v: 1, type: 'p.changed' });
    await vi.advanceTimersByTimeAsync(0);
    expect(handlers.rejects).toHaveBeenCalledTimes(2);
    expect(handlers.changed).toHaveBeenCalledTimes(1);
    expect(report).toHaveBeenCalledTimes(1);
    expect(String(report.mock.calls[0][0])).toContain('"p.rejects"');
    expect(sentry.reportCaughtError).toHaveBeenCalledTimes(1);
    expect(sentry.reportCaughtError).toHaveBeenCalledWith(new Error('async handler failed'), { pack: 'p', pack_feed_event: 'p.rejects' });
  });
});
