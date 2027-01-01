/**
 * One live stream over a local transcript, for the processStreamEvent suites:
 * setMessages and the error banner are real reducers, so a test reads what the
 * frames drew. Everything else the processor is handed is a stub, which a
 * suite replaces by name through `rt`, `deps` and `refs`.
 */
import { vi } from 'vitest';
import type { ChatMessage } from '@/types/chat';

import { createStreamEventProcessor } from '../processStreamEvent';
import { getTaskIdFromEvent } from '../../subagents/muxSink';

type Processor = Parameters<typeof createStreamEventProcessor>;
type Row = Record<string, unknown>;

/** An assistant bubble a stream is writing into. */
export const liveBubble = (id = 'a1', extra: Row = {}): Row => ({
  id, role: 'assistant', content: '', isStreaming: true, contentSegments: [],
  reasoningProcesses: {}, toolCallProcesses: {}, ...extra,
});

const freshRefs = (isReconnect: boolean) => ({
  contentOrderCounterRef: { current: 0 },
  currentReasoningIdRef: { current: null as string | null },
  currentToolCallIdRef: { current: null as string | null },
  subagentStateRefs: {},
  steeringAtOrderRef: { current: null as number | null },
  isReconnect,
});

interface StreamSetup<Rt, Deps> {
  messages?: Row[];
  /** The bubble the stream starts writing to. */
  live?: string;
  banner?: unknown;
  rt?: Rt;
  deps?: Deps;
  refs?: Partial<ReturnType<typeof freshRefs>> & Row;
}

export function buildStream<Rt extends object = object, Deps extends object = object>({
  messages: initial = [liveBubble()], live = 'a1', banner: initialBanner = null, rt: rtExtra, deps: depsExtra, refs: refsExtra,
}: StreamSetup<Rt, Deps> = {}) {
  let messages = initial as unknown as ChatMessage[];
  const setMessages = (updater: (prev: ChatMessage[]) => ChatMessage[]) => {
    messages = updater(messages);
  };
  let banner = initialBanner;
  const rt = {
    setMessages,
    queueMessages: setMessages,
    flushMessages: vi.fn(),
    updateSubagentCard: vi.fn(),
    setMessageError: vi.fn((next: unknown) => {
      banner = typeof next === 'function' ? (next as (prev: unknown) => unknown)(banner) : next;
    }),
    setFallbackSuggestion: vi.fn(),
    setThreadId: vi.fn(),
    setTokenUsage: vi.fn(),
    setNextSummary: vi.fn(),
    setComputerWait: vi.fn(),
    threadId: 'thread-1',
    threadIdRef: { current: 'thread-1' },
    lastEventIdRef: { current: null },
    currentMessageRef: { current: live },
    currentRunIdRef: { current: null },
    latestRunIdRef: { current: null },
    latestRunEpochRef: { current: 0 },
    nextSummaryOwedRef: { current: false },
    pendingAnalystBackfillRef: { current: new Map<string, string>() },
    subagentHistory: { toolCalls: new Map() },
    t: (key: string) => key,
    ...rtExtra as Rt,
  };
  const deps = {
    clearModelStatus: vi.fn(),
    armReportBack: vi.fn(),
    refreshWorkspaces: vi.fn(),
    refreshWorkspaceFolder: null,
    refreshMarketWatch: vi.fn(),
    refreshWakeups: vi.fn(),
    refreshCommands: vi.fn(),
    refreshClaudeCode: vi.fn(),
    refreshClaudeCodePlan: vi.fn(),
    ...depsExtra as Deps,
  };
  const refs = { ...freshRefs(false), ...refsExtra };
  const processor = (bag: object) => createStreamEventProcessor(
    rt as unknown as Processor[0],
    deps as unknown as Processor[1],
    live,
    bag as Processor[3],
    getTaskIdFromEvent,
  );
  return {
    process: processor(refs),
    /** What reconnectToStream does after a drop: the run continues on the
     *  bubble, from its backlog, in a processor of the reconnect's own. */
    reconnect: () => processor(freshRefs(true)),
    rt,
    deps,
    refs,
    read: () => messages as unknown as Row[],
    bubble: (id = live) => messages.find((m) => m.id === id) as unknown as Row,
    banner: () => banner,
  };
}
