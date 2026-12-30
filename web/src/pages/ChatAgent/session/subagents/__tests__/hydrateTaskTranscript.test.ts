import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';

vi.mock('../../../utils/api', () => ({
  getSubagentTaskHistory: vi.fn(),
  getSubagentTaskStatus: vi.fn(),
  getSubagentTaskFrames: vi.fn(),
}));

import { getSubagentTaskFrames, getSubagentTaskHistory } from '../../../utils/api';
import { hydrateTaskTranscript } from '../hydrateTaskTranscript';
import { createSubagentHistoryStore, type SubagentHistorySnapshot } from '../historyStore';
import { ZERO_USAGE } from '../../../utils/tokenUsage';

import { projectSubagentHistory } from '../projectHistory';
import { resolveSubagentTelemetry } from '../resolveSubagentTelemetry';
import type { SSEEvent } from '../../types';

const mockTaskFrames = getSubagentTaskFrames as Mock;
const mockTaskHistory = getSubagentTaskHistory as Mock;

describe('hydrateTaskTranscript', () => {
  beforeEach(() => vi.clearAllMocks());

  it('lands the transcript with its owner in one snapshot, leaving the ghost as it was', async () => {
    mockTaskHistory.mockResolvedValue({
      items: [
        { event: 'message_chunk', data: { agent: 'task:ch1', role: 'assistant', content_type: 'text', content: 'AAPL brief' } },
      ],
    });
    const published: SubagentHistorySnapshot[] = [];
    const subagentHistory = createSubagentHistoryStore((s) => published.push(s));
    // A ghost lane: the owner is known from the workflow run, the transcript is not.
    subagentHistory.putEntries({
      'task:ch1': {
        taskId: 'task:ch1', description: 'AAPL', prompt: '', type: 'research', messages: [],
        status: 'completed', ownerTaskId: 'task:wf1', toolCalls: 0, tokenUsage: ZERO_USAGE, currentTool: '',
      },
    });
    const ghost = subagentHistory.get();
    const ghostEntry = ghost.entries['task:ch1'];
    const rt = {
      t: (k: string) => k, subagentHistory, subagentStateRefsRef: { current: {} },
      subagentTokenUsageRef: { current: {} }, updateSubagentCard: null, isStreamed: () => false,
    };

    const view = await hydrateTaskTranscript(rt, 'thread-1', 'task:ch1');

    const landed = subagentHistory.get().entries['task:ch1'];
    expect(view).toEqual({ ...landed, agentId: 'task:ch1' });
    expect(landed.messages.length).toBeGreaterThan(0);
    expect(landed.ownerTaskId).toBe('task:wf1');
    // The ghost snapshot and the hydrated one; neither was edited after it went out.
    expect(published).toHaveLength(2);
    expect(ghost.entries['task:ch1']).toBe(ghostEntry);
    expect(ghostEntry.messages).toHaveLength(0);
    expect(published[1].entries['task:ch1']).toBe(landed);
  });
});

describe('hydrateTaskTranscript on runs replay left out', () => {
  beforeEach(() => vi.clearAllMocks());

  const AGENT = 'task:t';
  const omitted = (turn: number, calls: number, closing: string) => ({
    event: 'task_frames_omitted', agent: AGENT, turn_index: turn, response_id: `r${turn}`,
    tool_call_count: calls, closing_text: closing, frame_count: 2,
  }) as unknown as SSEEvent;
  const tokens = (input: number) => ({
    event: 'context_window', action: 'token_usage', agent: AGENT, input_tokens: input, output_tokens: 1,
  }) as unknown as SSEEvent;
  const items = (turn: number, instruction: string, says: string) => [
    { event: 'user_message', data: { response_id: `r${turn}`, role: 'user', content: instruction } },
    { event: 'message_chunk', data: { response_id: `r${turn}`, role: 'assistant', content_type: 'text', content: says } },
  ];
  const read = (...turns: Array<[number, ReturnType<typeof items>]>) =>
    ({ task_id: 't', turns: turns.map(([turn_index, held]) => ({ turn_index, items: held })) });
  const runtime = () => ({
    t: (k: string) => k,
    subagentHistory: createSubagentHistoryStore(),
    subagentStateRefsRef: { current: {} },
    subagentTokenUsageRef: { current: {} },
    updateSubagentCard: null,
    isStreamed: () => false,
  });
  type Rt = ReturnType<typeof runtime>;
  const lane = [omitted(1, 2, 'First.'), tokens(10), omitted(3, 4, 'Second.'), tokens(20)];
  const load = (rt: Rt, events = lane) =>
    projectSubagentHistory(rt, new Map([[AGENT, { messages: [], events, status: 'completed' }]]));
  const entry = (rt: Rt) => rt.subagentHistory.get().entries[AGENT];
  const said = (rt: Rt) => entry(rt).messages.map((m) => m.content);

  it('draws the row from the stand-ins, then the runs in order with the tokens counted once', async () => {
    const rt = runtime();
    load(rt);
    expect(entry(rt).messages).toHaveLength(0);
    const row = resolveSubagentTelemetry(undefined, entry(rt));
    expect(row).toMatchObject({ toolCalls: 6, lastText: 'Second.' });
    expect(entry(rt).tokenUsage.input).toBe(30);

    mockTaskFrames.mockResolvedValue(read([1, items(1, 'one', 'A')], [3, items(3, 'two', 'B')]));
    // A click and the view it opens ask together.
    await Promise.all([hydrateTaskTranscript(rt, 'thread-1', AGENT), hydrateTaskTranscript(rt, 'thread-1', AGENT)]);

    expect(mockTaskFrames).toHaveBeenCalledOnce();
    expect(mockTaskFrames).toHaveBeenCalledWith('thread-1', 't', [1, 3]);
    expect(said(rt)).toEqual(['one', 'A', 'two', 'B']);
    expect(entry(rt).deferred).toBeUndefined();
    expect(entry(rt).tokenUsage.input).toBe(30);
    expect(mockTaskHistory).not.toHaveBeenCalled();
  });

  it('keeps what was read through a reload', async () => {
    const rt = runtime();
    load(rt);
    mockTaskFrames.mockResolvedValue(read([1, items(1, 'one', 'A')], [3, items(3, 'two', 'B')]));
    await hydrateTaskTranscript(rt, 'thread-1', AGENT);
    rt.subagentStateRefsRef.current = {};
    load(rt);
    expect(said(rt)).toEqual(['one', 'A', 'two', 'B']);
    expect(entry(rt).deferred).toBeUndefined();
    expect(mockTaskFrames).toHaveBeenCalledOnce();
  });

  it('reads a task of many turns in requests the server takes', async () => {
    const rt = runtime();
    load(rt, Array.from({ length: 45 }, (_, i) => omitted(i, 1, '')));
    mockTaskFrames.mockImplementation(async (_thread: string, _task: string, turns: number[]) => ({
      task_id: 't', turns: turns.map((turn) => ({ turn_index: turn, items: items(turn, `q${turn}`, `a${turn}`) })),
    }));
    await hydrateTaskTranscript(rt, 'thread-1', AGENT);
    expect(mockTaskFrames.mock.calls.map((call) => call[2].length)).toEqual([20, 20, 5]);
    expect(said(rt)).toEqual(Array.from({ length: 45 }, (_, i) => [`q${i}`, `a${i}`]).flat());
  });

  it('leaves the runs to be read when the read fails', async () => {
    const rt = runtime();
    load(rt);
    mockTaskFrames.mockRejectedValueOnce(new Error('offline'));
    expect(await hydrateTaskTranscript(rt, 'thread-1', AGENT)).toBeNull();
    expect(entry(rt).deferred).toHaveLength(2);
    mockTaskFrames.mockResolvedValue(read([1, items(1, 'one', 'A')], [3, items(3, 'two', 'B')]));
    await hydrateTaskTranscript(rt, 'thread-1', AGENT);
    expect(said(rt)).toEqual(['one', 'A', 'two', 'B']);
  });

  it.each([
    ['empty', []],
    ['short', items(3, 'two', 'B').slice(0, 1)],
    ["another response's", items(9, 'new', 'N')],
  ])('takes an answer that is %s for a failed read, and asks again only for that turn', async (_name, wrong) => {
    const rt = runtime();
    load(rt);
    mockTaskFrames.mockResolvedValueOnce(read([1, items(1, 'one', 'A')], [3, wrong]));
    expect(await hydrateTaskTranscript(rt, 'thread-1', AGENT)).toBeNull();
    expect(entry(rt).deferred).toHaveLength(2);

    mockTaskFrames.mockResolvedValueOnce(read([3, items(3, 'two', 'B')]));
    await hydrateTaskTranscript(rt, 'thread-1', AGENT);
    expect(mockTaskFrames).toHaveBeenLastCalledWith('thread-1', 't', [3]);
    expect(said(rt)).toEqual(['one', 'A', 'two', 'B']);
  });

  it('leaves out frames of a run that came after the ones left out', async () => {
    const rt = runtime();
    load(rt, [omitted(1, 0, 'A')]);
    mockTaskFrames.mockResolvedValue(read([1, [...items(1, 'one', 'A'), ...items(1, 'again', 'C')]]));
    await hydrateTaskTranscript(rt, 'thread-1', AGENT);
    expect(said(rt)).toEqual(['one', 'A']);
  });

  it('lands on the entry when a reload dropped the lane during the read and then failed', async () => {
    const rt = runtime();
    load(rt, [omitted(1, 0, 'A'), ...items(2, 'two', 'B').map(({ event, data }) => ({ ...data, event, agent: AGENT }) as unknown as SSEEvent)]);
    mockTaskFrames.mockImplementation(async () => {
      rt.subagentStateRefsRef.current = {};
      return read([1, items(1, 'one', 'A')]);
    });
    expect(await hydrateTaskTranscript(rt, 'thread-1', AGENT)).not.toBeNull();
    expect(said(rt)).toEqual(['one', 'A', 'two', 'B']);
    expect(entry(rt).deferred).toBeUndefined();
  });

  it('draws the row from what was read once it outgrows the settled card opened before it', async () => {
    const rt = runtime();
    load(rt);
    // The click opened the card on what replay sent: tokens and no messages.
    const card = { status: 'completed', isActive: false, messages: [], tokenUsage: { ...ZERO_USAGE, total: 11 } };
    mockTaskFrames.mockResolvedValue(read([1, items(1, 'one', 'A')], [3, items(3, 'two', 'B')]));
    await hydrateTaskTranscript(rt, 'thread-1', AGENT);
    expect(resolveSubagentTelemetry(card, entry(rt))).toMatchObject({ lastText: 'B', tokenUsage: entry(rt).tokenUsage });
  });
});
