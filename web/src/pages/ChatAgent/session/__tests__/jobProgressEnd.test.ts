/**
 * The stream hands every call's result to the job progress store, with the
 * call's thread and lane, which ends the call's job unless the call handed
 * it off or set it aside, should the feed's end of it go unheard.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { SSEEvent } from '@/pages/ChatAgent/session/types';
import { createStreamEventProcessor } from '@/pages/ChatAgent/session/stream/processStreamEvent';
import { applyLiveProgress, getToolCallProgress, resetJobProgress } from '@/lib/jobProgress/store';

type Processor = Parameters<typeof createStreamEventProcessor>;
type Msg = { id: string; role: string; toolCallProcesses?: Record<string, Record<string, unknown>> };

function setup(messages: Msg[]) {
  let state = messages;
  const rt = {
    setMessages: vi.fn((update: (prev: Msg[]) => Msg[]) => { state = update(state); }),
    queueMessages: vi.fn(),
    flushMessages: vi.fn(),
    updateSubagentCard: vi.fn(),
    lastEventIdRef: { current: null },
    currentRunIdRef: { current: null },
    latestRunIdRef: { current: null },
    latestRunEpochRef: { current: 0 },
    currentMessageRef: { current: 'a1' },
    threadIdRef: { current: 'thread-1' },
    threadId: 'thread-1',
    setThreadId: vi.fn(),
    pendingAnalystBackfillRef: { current: new Map() },
    subagentHistory: { toolCalls: new Map() },
  };
  const refs = {
    contentOrderCounterRef: { current: 0 },
    currentReasoningIdRef: { current: null },
    currentToolCallIdRef: { current: null },
    subagentStateRefs: {},
    steeringAtOrderRef: { current: null },
    isReconnect: false,
  };
  const deps = { clearModelStatus: () => {}, refreshCommands: vi.fn(), armReportBack: vi.fn(), refreshWorkspaces: vi.fn() };
  const process = createStreamEventProcessor(
    rt as unknown as Processor[0],
    deps as unknown as Processor[1],
    'a1',
    refs as unknown as Processor[3],
    (event) => (typeof event.agent === 'string' && event.agent.startsWith('task:') ? event.agent : null),
  );
  return { process: (e: object) => process(e as unknown as SSEEvent), state: () => state, deps };
}

const JOB = { commandId: 'bg-111111111111', toolCallId: 'call_1', threadId: 'thread-1', agent: 'main' };
const call = (toolCallId: string, agent = 'main') => ({ threadId: 'thread-1', agent, toolCallId });
const RECORD = { kind: 'progress', id: '', done: 1 };
const AT = 1_900_000_000;

afterEach(() => resetJobProgress());

describe("a call's result", () => {
  it('ends its job, unless it handed the job off', () => {
    const { process } = setup([{ id: 'a1', role: 'assistant', toolCallProcesses: {} }]);
    applyLiveProgress(JOB, [RECORD], AT);
    applyLiveProgress({ ...JOB, commandId: 'bg-222222222222', toolCallId: 'call_2' }, [RECORD], AT);
    process({ event: 'tool_call_result', agent: 'main', tool_call_id: 'call_1', content: 'ok' });
    process({ event: 'tool_call_result', agent: 'main', tool_call_id: 'call_2', content: 'moved', artifact: { command_id: 'bg-222222222222' } });
    expect(getToolCallProgress(call('call_1'))?.ended).toBe(true);
    expect(getToolCallProgress(call('call_2'))?.ended).toBe(false);
  });

  it("ends a subagent's job, unless the subagent set it aside to read a message", () => {
    const { process } = setup([{ id: 'a1', role: 'assistant', toolCallProcesses: {} }]);
    applyLiveProgress({ ...JOB, commandId: 'bg-333333333333', toolCallId: 'sub_call', agent: 'task:abc' }, [RECORD], AT);
    applyLiveProgress({ ...JOB, commandId: 'bg-444444444444', toolCallId: 'sub_aside', agent: 'task:abc' }, [RECORD], AT);
    process({ event: 'tool_call_result', agent: 'task:abc', tool_call_id: 'sub_call', content: 'done' });
    process({
      event: 'tool_call_result', agent: 'task:abc', tool_call_id: 'sub_aside', content: 'Set aside',
      artifact: { command_id: 'bg-444444444444', set_aside: true },
    });
    expect(getToolCallProgress(call('sub_call', 'task:abc'))?.ended).toBe(true);
    expect(getToolCallProgress(call('sub_aside', 'task:abc'))).toMatchObject({ commandId: 'bg-444444444444', ended: false });
  });

  it("ends only its own lane's job when a subagent's call id repeats the main agent's", () => {
    const { process } = setup([{ id: 'a1', role: 'assistant', toolCallProcesses: {} }]);
    applyLiveProgress({ ...JOB, toolCallId: 'functions.Bash:0' }, [RECORD], AT);
    applyLiveProgress({ ...JOB, commandId: 'bg-555555555555', toolCallId: 'functions.Bash:0', agent: 'task:abc' }, [RECORD], AT);
    process({ event: 'tool_call_result', agent: 'task:abc', tool_call_id: 'functions.Bash:0', content: 'done' });
    expect(getToolCallProgress(call('functions.Bash:0'))?.ended).toBe(false);
    expect(getToolCallProgress(call('functions.Bash:0', 'task:abc'))?.ended).toBe(true);
  });
});
