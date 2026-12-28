// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { AssistantMessage, ChatMessage, UserMessage } from '@/types/chat';
import { projectTurns, turnTimes } from '../../../components/messageList/turnProjection';
import { finalizeAssistantMessage } from '../finalizeMessage';
import { readRunTimes, replayedRunTimes, stampRunTimes } from '../runTimes';

const getRunTimes = vi.hoisted(() => vi.fn());
vi.mock('../../../utils/api', () => ({ getRunTimes }));

const { fetchRunTimes } = await import('../fetchRunTimes');

const TIMES = { sent: 999_600, started: 1_000_000, finished: 1_068_000 };
/** This browser's clock is five minutes behind the server's. */
const LOCAL_SENT = TIMES.started - 300_000;

const user = (over: Partial<UserMessage> = {}) => ({
  id: 'u1', role: 'user', content: 'hi', timestamp: new Date(LOCAL_SENT), turnIndex: 1, replayRunId: 'run-1', sentHere: true, ...over,
}) as UserMessage;
const reply = (over: Partial<AssistantMessage> = {}) => ({
  id: 'a1', role: 'assistant', content: 'x', timestamp: new Date(LOCAL_SENT), turnIndex: 1, replayRunId: 'run-1', isStreaming: true, ...over,
}) as AssistantMessage;

const ends = (messages: ChatMessage[]) => messages.map((m) => (m as AssistantMessage).completedAt);
const timesOf = (messages: ChatMessage[], running: number[] = []) => turnTimes(projectTurns(messages), new Set(running)).get(1);
const startOf = (messages: ChatMessage[], running: number[] = []) => timesOf(messages, running)?.startedAt;

describe('stampRunTimes', () => {
  it('times the turn by the server at both ends, whenever the end was heard', () => {
    const stamped = stampRunTimes([user(), reply()], { runId: 'run-1', bubbleId: 'a1' }, TIMES);
    const settled = stamped.map((m) => (m.role === 'assistant' ? finalizeAssistantMessage(m, 'completed', LOCAL_SENT + 98_000) : m));
    expect(startOf(settled)).toBe(TIMES.started);
    expect(ends(settled)[1]).toBe(TIMES.finished);
    expect(settled[0].timestamp).toEqual(new Date(TIMES.sent));
  });

  it('leaves the running count on this browser\'s clock', () => {
    const stamped = stampRunTimes([user(), reply()], { runId: 'run-1', bubbleId: 'a1' }, TIMES);
    expect(startOf(stamped, [1])).toBe(LOCAL_SENT);
    // Told twice (a frame, then a read), it still holds the browser's time.
    expect(startOf(stampRunTimes(stamped, { runId: 'run-1' }, TIMES), [1])).toBe(LOCAL_SENT);
  });

  it('ends every reply a steer split the turn into, and no steer starts it', () => {
    const steer = user({ id: 'u2', steeringDelivered: true, timestamp: new Date(LOCAL_SENT + 20_000) });
    const stamped = stampRunTimes(
      [user(), reply({ isStreaming: false }), steer, reply({ id: 'a2' })],
      { runId: 'run-1', bubbleId: 'a2' }, TIMES,
    );
    expect(ends(stamped)).toEqual([undefined, TIMES.finished, undefined, TIMES.finished]);
    expect(startOf(stamped)).toBe(TIMES.started);
    expect(stamped[2]).toBe(steer);
  });

  it('starts a turn no message opened at its first reply', () => {
    const before = [user({ id: 'u0', turnIndex: 0, replayRunId: 'run-0' }), reply({ id: 'a0', turnIndex: 0, replayRunId: 'run-0', isStreaming: false })];
    const stamped = stampRunTimes([...before, reply()], { runId: 'run-1' }, TIMES);
    expect(startOf(stamped)).toBe(TIMES.started);
    expect(stamped.slice(0, 2)).toEqual(before);
  });

  it('touches nothing once another run took the turn', () => {
    const messages = [user({ replayRunId: 'run-2' }), reply({ replayRunId: 'run-2' })];
    expect(stampRunTimes(messages, { runId: 'run-1', bubbleId: 'a1' }, TIMES)).toBe(messages);
  });

  it('leaves the reply of a send refused ahead of it, under the same count', () => {
    const refused = [
      user({ id: 'u0', replayRunId: undefined, unadmitted: true, timestamp: new Date(LOCAL_SENT - 60_000) }),
      reply({ id: 'a0', replayRunId: undefined, unadmitted: true, isStreaming: false, completionObservedAt: LOCAL_SENT - 59_000 }),
    ];
    const stamped = stampRunTimes([...refused, user(), reply()], { runId: 'run-1', bubbleId: 'a1' }, TIMES);
    expect(stamped.slice(0, 2)).toEqual(refused);
    expect(stamped[2].timestamp).toEqual(new Date(TIMES.sent));
    expect((stamped[3] as AssistantMessage).clockFrom).toBe(LOCAL_SENT);
  });

  it('times a turn retried past a steer by the retry alone', () => {
    const HOUR = 3_600_000;
    const failed = reply({ isStreaming: false, clockFrom: LOCAL_SENT, startedAt: TIMES.started, completedAt: TIMES.finished });
    const steer = user({ id: 'u2', steeringDelivered: true });
    const retry = reply({ id: 'a2', replayRunId: 'run-2', clockFrom: LOCAL_SENT + HOUR });
    expect(startOf([user(), failed, steer, retry], [1])).toBe(LOCAL_SENT + HOUR);
    const again = { started: TIMES.started + HOUR, finished: TIMES.started + HOUR + 15_000 };
    const stamped = stampRunTimes([user(), failed, steer, retry], { runId: 'run-2', bubbleId: 'a2' }, again);
    expect(timesOf(stamped)).toEqual({ startedAt: again.started, endedAt: again.finished });
    // Paused with no closing frame, it has no end, and not the failed run's.
    expect(timesOf([user(), failed, steer, { ...retry, isStreaming: false }])?.endedAt).toBeUndefined();
  });

  it('takes a pair of times or none', () => {
    expect(readRunTimes({ started: 1 })).toBeNull();
    expect(readRunTimes({ finished: 2 })).toBeNull();
    expect(readRunTimes({})).toBeNull();
  });
});

describe('a turn whose run is not the one its message opened', () => {
  const HOUR = 3_600_000;
  const history = user({ isHistory: true, timestamp: new Date(TIMES.sent - HOUR) });

  it('times a regenerated reply by its own run, and its message by when it was sent', () => {
    const again = reply({ replayRunId: 'run-2', clockFrom: LOCAL_SENT });
    expect(startOf([history, again], [1])).toBe(LOCAL_SENT);
    const stamped = stampRunTimes([history, again], { runId: 'run-2' }, { ...TIMES, sent: TIMES.sent - HOUR });
    expect(startOf(stamped)).toBe(TIMES.started);
    expect(startOf(stamped, [1])).toBe(LOCAL_SENT);
    expect(stamped[0]).toEqual(history);
  });

  it('replays as it was told live', () => {
    const times = replayedRunTimes({
      run_started_at: new Date(TIMES.started).toISOString(), run_completed_at: new Date(TIMES.finished).toISOString(),
    });
    expect(startOf([history, reply({ isStreaming: false, ...times })])).toBe(TIMES.started);
    expect(times?.completedAt).toBe(TIMES.finished);
  });

  it('counts from the message where an older server names no start', () => {
    const times = replayedRunTimes({ run_completed_at: new Date(TIMES.finished).toISOString() });
    expect(startOf([user(), reply({ isStreaming: false, ...times })])).toBe(LOCAL_SENT);
    expect(replayedRunTimes({ run_started_at: new Date(TIMES.started).toISOString() })).toBeNull();
  });
});

describe('fetchRunTimes', () => {
  let messages: ChatMessage[];
  const rt = { setMessages: (next: unknown) => { messages = (next as (prev: ChatMessage[]) => ChatMessage[])(messages); } };

  beforeEach(() => {
    getRunTimes.mockReset();
    messages = [user(), reply({ isStreaming: false, stopped: true, completionObservedAt: LOCAL_SENT + 70_000 })];
  });

  it('asks again while the stopped run is still ending', async () => {
    getRunTimes.mockResolvedValueOnce({ run_id: 'run-1' }).mockResolvedValueOnce({ run_id: 'run-1', ...TIMES });
    await fetchRunTimes(rt, 'th', { runId: 'run-1', bubbleId: 'a1' });
    expect(getRunTimes).toHaveBeenCalledTimes(2);
    expect(ends(messages)[1]).toBe(TIMES.finished);
  });

  it('gives up on a run that never settles', async () => {
    getRunTimes.mockResolvedValue({ run_id: 'run-1' });
    await fetchRunTimes(rt, 'th', { runId: 'run-1' });
    expect(getRunTimes).toHaveBeenCalledTimes(3);
  });

  it('finds the reply of a run that failed before it was named there', async () => {
    messages = [user({ replayRunId: undefined }), reply({ replayRunId: undefined, isStreaming: false, completionObservedAt: LOCAL_SENT + 5_000 })];
    getRunTimes.mockResolvedValue({ run_id: 'run-1', ...TIMES });
    await fetchRunTimes(rt, 'th', { runId: 'run-1', bubbleId: 'a1' });
    expect(timesOf(messages)).toEqual({ startedAt: TIMES.started, endedAt: TIMES.finished });
  });

  it('asks nothing of a run it only lost the stream of', async () => {
    messages = [user(), reply({ isStreaming: false })];
    await fetchRunTimes(rt, 'th', { runId: 'run-1' });
    expect(getRunTimes).not.toHaveBeenCalled();
  });

  it('asks nothing for a run whose closing frame told', async () => {
    messages = stampRunTimes(messages, { runId: 'run-1' }, TIMES);
    await fetchRunTimes(rt, 'th', { runId: 'run-1' });
    expect(getRunTimes).not.toHaveBeenCalled();
  });

  it('keeps the end this view saw where the server has no such route', async () => {
    getRunTimes.mockRejectedValue(new Error('404'));
    await fetchRunTimes(rt, 'th', { runId: 'run-1' });
    expect(timesOf(messages)).toEqual({ startedAt: LOCAL_SENT, endedAt: LOCAL_SENT + 70_000 });
  });
});
