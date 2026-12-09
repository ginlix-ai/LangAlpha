/**
 * Getting diagnostics waits for the report carrying its own ask's id, newer
 * than the one already shown, and gives up after its deadline.
 */
import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from 'vitest';

import type { HelperDiagnostics } from '@/types/api';

import { collectDiagnostics, DiagnosticsTimeout, isAnswer } from '../helperDiagnostics';

function refused(status: number) {
  return Object.assign(new Error(`Request failed with status code ${status}`), { response: { status, data: { detail: 'x' } } });
}

function report(id: string, collected_at = '2026-12-08T14:00:10Z'): HelperDiagnostics {
  return { id, collected_at, checks: [{ name: 'clock', ok: true, failure: null }], log_tail: null };
}

/** A call that never answers. */
function hang(..._args: unknown[]): Promise<never> {
  return new Promise<never>(() => {});
}

/** The signal a mocked call was handed, last of its arguments. */
function signalOf(call: Mock): AbortSignal | undefined {
  return (call.mock.calls[0]?.at(-1) as { signal?: AbortSignal } | undefined)?.signal;
}

describe('collectDiagnostics', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('polls past no report and an older one until its own lands', async () => {
    const request = vi.fn().mockResolvedValue({ id: 'new' });
    const read = vi.fn()
      .mockRejectedValueOnce(refused(404))
      .mockResolvedValueOnce(report('old'))
      .mockResolvedValueOnce(report('new'));
    const done = collectDiagnostics('c1', { logs: true, request, read, interval: 1000 });
    await vi.advanceTimersByTimeAsync(3000);
    await expect(done).resolves.toEqual(report('new'));
    expect(request).toHaveBeenCalledWith('c1', true, { signal: expect.any(AbortSignal) });
    expect(read).toHaveBeenCalledTimes(3);
  });

  it('gives up past its deadline', async () => {
    const request = vi.fn().mockResolvedValue({ id: 'new' });
    const read = vi.fn().mockResolvedValue(report('old'));
    const done = collectDiagnostics('c1', { logs: false, request, read, interval: 1000, timeout: 5000 });
    const outcome = expect(done).rejects.toBeInstanceOf(DiagnosticsTimeout);
    await vi.advanceTimersByTimeAsync(6000);
    await outcome;
    expect(read.mock.calls.length).toBeGreaterThanOrEqual(4);
  });

  // A call that never answers used to hold the deadline off for good.
  it('gives up on its deadline while the ask or a read never answers', async () => {
    const asked = collectDiagnostics('c1', { logs: false, request: vi.fn(hang), read: vi.fn(), timeout: 5000 });
    const askOutcome = expect(asked).rejects.toBeInstanceOf(DiagnosticsTimeout);
    const request = vi.fn().mockResolvedValue({ id: 'new' });
    const read = vi.fn(hang);
    const reading = collectDiagnostics('c1', { logs: false, request, read, interval: 1000, timeout: 5000 });
    const readOutcome = expect(reading).rejects.toBeInstanceOf(DiagnosticsTimeout);
    await vi.advanceTimersByTimeAsync(5000);
    await askOutcome;
    await readOutcome;
    expect(read).toHaveBeenCalledTimes(1);
    expect(signalOf(read)?.aborted).toBe(true);
  });

  it('cancels a read in flight when the details close', async () => {
    const request = vi.fn().mockResolvedValue({ id: 'new' });
    const read = vi.fn(hang);
    const controller = new AbortController();
    const done = collectDiagnostics('c1', { logs: false, request, read, interval: 1000, signal: controller.signal });
    const outcome = expect(done).rejects.not.toBeInstanceOf(DiagnosticsTimeout);
    await vi.advanceTimersByTimeAsync(1500);
    controller.abort();
    await outcome;
    expect(signalOf(read)?.aborted).toBe(true);
  });

  it('passes on the ask refused, as a 409 when the machine is not connected', async () => {
    const request = vi.fn().mockRejectedValue(refused(409));
    const read = vi.fn();
    await expect(collectDiagnostics('c1', { logs: false, request, read })).rejects.toMatchObject({ response: { status: 409 } });
    expect(read).not.toHaveBeenCalled();
  });

  it('stops on a read refused for anything but no report yet', async () => {
    const request = vi.fn().mockResolvedValue({ id: 'new' });
    const read = vi.fn().mockRejectedValue(refused(403));
    const done = collectDiagnostics('c1', { logs: false, request, read, interval: 1000 });
    const outcome = expect(done).rejects.toMatchObject({ response: { status: 403 } });
    await vi.advanceTimersByTimeAsync(1000);
    await outcome;
    expect(read).toHaveBeenCalledTimes(1);
  });

  it('stops when the details close', async () => {
    const request = vi.fn().mockResolvedValue({ id: 'new' });
    const read = vi.fn().mockRejectedValue(refused(404));
    const controller = new AbortController();
    const done = collectDiagnostics('c1', { logs: false, request, read, interval: 1000, signal: controller.signal });
    const outcome = expect(done).rejects.toBeDefined();
    await vi.advanceTimersByTimeAsync(1500);
    controller.abort();
    await outcome;
    await vi.advanceTimersByTimeAsync(5000);
    expect(read).toHaveBeenCalledTimes(1);
  });
});

describe('isAnswer', () => {
  it('takes its own id, newer than the report already shown', () => {
    expect(isAnswer(report('a'), 'a', null)).toBe(true);
    expect(isAnswer(report('b'), 'a', null)).toBe(false);
    expect(isAnswer(report('a', '2026-12-08T14:00:10Z'), 'a', '2026-12-08T14:00:00Z')).toBe(true);
    expect(isAnswer(report('a', '2026-12-08T14:00:00Z'), 'a', '2026-12-08T14:00:00Z')).toBe(false);
  });

  it('never takes a report without an id for its answer', () => {
    expect(isAnswer({ ...report('a'), id: null }, 'a', null)).toBe(false);
  });
});
