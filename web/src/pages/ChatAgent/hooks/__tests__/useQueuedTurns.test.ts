/**
 * The queue against reads of the server's that cross what was done here: only
 * the api module (the transport) is mocked.
 */
import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from 'vitest';

vi.mock('../../utils/api', () => ({ getWorkflowStatus: vi.fn(), sendSteerNow: vi.fn(), takeBackSteer: vi.fn() }));

import { getWorkflowStatus, takeBackSteer } from '../../utils/api';
import { useQueuedTurns } from '../useQueuedTurns';

const held = { content: 'then GOOG', request_key: 'k', next_turn: true };

const mount = (props: { idle?: boolean; onMissed?: () => void; onEdit?: () => void; onCancel?: () => void } = {}) => renderHook(() =>
  useQueuedTurns({ threadId: 't', idle: false, onMissed: vi.fn(), onSteered: vi.fn(), onEdit: vi.fn(), onCancel: vi.fn(), ...props }));

describe('useQueuedTurns', () => {
  beforeEach(() => { vi.clearAllMocks(); vi.useFakeTimers({ now: 1_000 }); });
  afterEach(() => { vi.useRealTimers(); });

  it('keeps out one taken back while a read that still lists it was on its way', async () => {
    const onCancel = vi.fn();
    const { result } = mount({ onCancel });
    act(() => result.current.sync([held], 1_000));
    const readAt = 1_100;
    vi.setSystemTime(1_200);
    (takeBackSteer as Mock).mockResolvedValueOnce(held);
    await act(() => result.current.cancelQueued('k'));
    expect(onCancel).toHaveBeenCalledWith('k', held);

    act(() => result.current.sync([held], readAt));
    expect(result.current.queuedTurns).toEqual([]);

    // A read asked for since is the server's word again.
    act(() => result.current.sync([held], 1_300));
    expect(result.current.queuedTurns).toHaveLength(1);
  });

  it('learns that one was refused its turn once nothing runs, with one read', async () => {
    (getWorkflowStatus as Mock).mockResolvedValue({ pending_steers: [{ ...held, refused: true }] });
    const { result } = mount({ idle: true });
    act(() => result.current.sync([held], 1_000));
    expect(result.current.queuedTurns[0].refused).toBe(false);

    await act(() => vi.advanceTimersByTimeAsync(60_000));
    expect(result.current.queuedTurns[0].refused).toBe(true);
    expect(getWorkflowStatus).toHaveBeenCalledTimes(1);
  });

  it('asks again, a few times, when that read gets no answer', async () => {
    (getWorkflowStatus as Mock).mockRejectedValue(new Error('offline'));
    const { result } = mount({ idle: true });
    act(() => result.current.sync([held], 1_000));
    await act(() => vi.advanceTimersByTimeAsync(5_000));
    (getWorkflowStatus as Mock).mockResolvedValueOnce({ pending_steers: [{ ...held, refused: true }] });
    await act(() => vi.advanceTimersByTimeAsync(5_000));
    expect(result.current.queuedTurns[0].refused).toBe(true);

    (getWorkflowStatus as Mock).mockClear();
    mount({ idle: true }).result.current.sync([held], 1_000);
    await act(() => vi.advanceTimersByTimeAsync(300_000));
    expect((getWorkflowStatus as Mock).mock.calls.length).toBeLessThan(10);
  });

  it('knows a send again by all it says, a chart view included', () => {
    const { result } = mount();
    const send = (range: string) => ({
      message: 'why?', additionalContext: null, attachmentMeta: null,
      modelOptions: { packContext: { chart_views: [{ from: range }] } as never },
    });
    result.current.unanswered('first', send('2026-08-01'));
    expect(result.current.keyFor(send('2026-09-01'))).not.toBe('first');
    expect(result.current.keyFor(send('2026-08-01'))).toBe('first');
  });

  it.each(['the answer first', 'a read of the queue first'])('gives Edit the files it was sent with: %s', async (order) => {
    const draft = { files: [new File(['x'], 'q3.csv')] } as never;
    let sent: unknown;
    const { result: edit } = mount({ onEdit: () => { sent = edit.current.dequeue('k')?.sent?.modelOptions.draft; } });
    act(() => { edit.current.enqueue('k', { message: 'with a file', additionalContext: null, attachmentMeta: null, modelOptions: { draft } }); });
    act(() => edit.current.held('k'));
    let answer: (h: typeof held) => void = () => {};
    (takeBackSteer as Mock).mockReturnValueOnce(new Promise((r) => { answer = r; }));
    let done: Promise<void> = Promise.resolve();
    act(() => { done = edit.current.editQueued('k'); });
    const read = () => act(() => edit.current.sync([], 2_000));
    if (order === 'a read of the queue first') read();
    await act(async () => { answer(held); await done; });
    read();
    expect(sent).toBe(draft);
    expect(edit.current.queuedTurns).toEqual([]);
  });

  it('leaves one whose turn started unseen to the load that draws it', async () => {
    (getWorkflowStatus as Mock).mockResolvedValue({ pending_steers: [] });
    const onMissed = vi.fn();
    const { result } = mount({ idle: true, onMissed });
    act(() => result.current.sync([held], 1_000));
    await act(() => vi.advanceTimersByTimeAsync(10_000));
    expect(onMissed).toHaveBeenCalledTimes(1);
    expect(result.current.queuedTurns).toHaveLength(1);
  });
});
