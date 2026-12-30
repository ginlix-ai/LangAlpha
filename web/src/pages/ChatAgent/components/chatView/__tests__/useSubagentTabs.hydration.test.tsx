import { describe, it, expect, vi, beforeEach } from 'vitest';
import React from 'react';
import { renderHook, act, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { useCardState } from '../../../hooks/useCardState';
import { findWorkflowChildOwner } from '../../../session/subagents/workflowRunState';
import { putTaskRun, runsOfTask, type TaskRun, type TaskRunIndex } from '../../../session/subagents/taskRuns';
import { getSubagentTaskStatus } from '../../../utils/api';
import type { SubagentHistoryEntry } from '../../../session/types';
import { ZERO_USAGE } from '../../../utils/tokenUsage';
import { createTranscriptStore } from '../../filePanel/transcriptStore';
import { useTaskTranscripts } from '../toolCallLookup';
import { useSubagentTabs } from '../useSubagentTabs';

// A known terminal task can start reading its transcript before the ledger responds.
vi.mock('../../../utils/api', () => ({
  getSubagentTaskStatus: vi.fn(async () => {
    await new Promise((r) => setTimeout(r, 50));
    return { status: 'completed', error: null };
  }),
}));

const CHILD = 'task:o5WVKA';

/** Transcript the lazy hydration endpoint materializes for a workflow child. */
const HYDRATED_MESSAGES = [
  { role: 'user', content: 'Research AAPL' },
  { role: 'assistant', content: 'AAPL brief', isStreaming: false, toolCallProcesses: { search: { toolName: 'search' } } },
];

function harness(openChat?: (chat: { chatId: string; title: string }) => void) {
  const gate: { open?: (success: boolean) => void } = {};

  const wrapper = ({ children }: { children: React.ReactNode }) => (
    <MemoryRouter>{children}</MemoryRouter>
  );

  const rendered = renderHook(
    ({ initialTaskId }: { initialTaskId?: string }) => {
      const cardState = useCardState();
      const [activeAgentId, setActiveAgentId] = React.useState('main');
      const activeAgentIdRef = React.useRef('main');
      activeAgentIdRef.current = activeAgentId;
      // The history the way useChatMessages publishes it: a snapshot the
      // getter closes over, so a getter captured before the fetch cannot see
      // the entry the fetch landed.
      const [history, setHistory] = React.useState<Record<string, SubagentHistoryEntry>>({});
      const getSubagentHistory = React.useCallback(
        (id: string) => (history[id] ? { ...history[id], agentId: id } : null),
        [history],
      );
      const [runs, setRuns] = React.useState<TaskRunIndex>(new Map());
      const getTaskRuns = React.useCallback((id: string) => runsOfTask(runs, id), [runs]);
      const putRun = React.useCallback(
        (runId: string, patch: TaskRun) => setRuns((prev) => putTaskRun(prev, runId, patch)),
        [],
      );
      const hydrateTaskTranscript = React.useCallback(
        async (agentId: string, meta?: { description?: string; type?: string; status?: string }) => {
          const success = await new Promise<boolean>((r) => { gate.open = r; });
          if (!success) return null;
          const entry: SubagentHistoryEntry = {
            prompt: '', currentTool: '', tokenUsage: ZERO_USAGE, toolCalls: 0,
            taskId: agentId,
            description: meta?.description || '',
            type: meta?.type || 'general-purpose',
            status: meta?.status || 'completed',
            messages: HYDRATED_MESSAGES,
          };
          setHistory((prev) => ({ ...prev, [agentId]: entry }));
          return { ...entry, agentId };
        },
        [],
      );
      const tabs = useSubagentTabs({
        openChat,
        threadId: 'thread-1',
        workspaceId: 'ws-1',
        initialTaskId,
        isLoadingHistory: false,
        activeAgentId,
        setActiveAgentId,
        cards: cardState.cards,
        historyEntries: history,
        updateSubagentCard: cardState.updateSubagentCard,
        sendSubagentInstruction: async () => {},
        getSubagentHistory,
        getTaskRuns,
        putTaskRun: putRun,
        resolveSubagentIdToAgentId: (id) => id,
        hydrateTaskTranscript,
        saveScrollPosition: () => {},
        activeAgentIdRef,
        resolvedThreadIdRef: { current: 'thread-1' },
      });
      const subagentTranscripts = useTaskTranscripts(cardState.cards, history);
      return { ...tabs, ...cardState, runs, subagentTranscripts, setHistory };
    },
    { wrapper, initialProps: {} as { initialTaskId?: string } },
  );

  return {
    rendered,
    waitingForTranscript: () => !!gate.open,
    flushHydrate: (success = true) => {
      const finish = gate.open;
      gate.open = undefined;
      finish?.(success);
    },
  };
}

describe('useSubagentTabs — workflow-child transcript hydration', () => {
  beforeEach(() => vi.clearAllMocks());

  it('keeps main active as the panel task loads its transcript', async () => {
    const openChat = vi.fn();
    const { rendered, flushHydrate } = harness(openChat);
    act(() => rendered.result.current.handleOpenSubagentTask({
      subagentId: CHILD, description: 'Research AAPL', status: 'completed',
    }));
    expect(openChat).toHaveBeenCalledWith({ chatId: CHILD, title: 'Research AAPL' });
    await act(async () => flushHydrate());
    expect(rendered.result.current.activeAgent).toBeNull();
    expect(rendered.result.current.getAgent(CHILD)?.messages).toEqual(HYDRATED_MESSAGES);
  });

  it('retries a transcript after the first fetch left an empty terminal card', async () => {
    const { rendered, flushHydrate } = harness(vi.fn());
    const open = () => rendered.result.current.handleOpenSubagentTask({
      subagentId: CHILD, description: 'Research AAPL', status: 'completed',
    });
    act(open);
    await act(async () => flushHydrate(false));
    expect(rendered.result.current.getAgent(CHILD)?.messages).toEqual([]);
    act(open);
    await act(async () => flushHydrate());
    expect(rendered.result.current.getAgent(CHILD)?.messages).toEqual(HYDRATED_MESSAGES);
  });

  it('keeps a sibling stream out of a chat subscription and reads replay after a card reset', async () => {
    const { rendered, flushHydrate } = harness(vi.fn());
    act(() => rendered.result.current.handleOpenSubagentTask({ subagentId: CHILD, status: 'completed' }));
    await act(async () => flushHydrate());
    const chatActions = { threadId: 'thread-1', navigation: {}, sendInstruction: vi.fn(), readRuns: vi.fn() };
    const source = () => {
      const { getAgent, subagentTranscripts } = rendered.result.current;
      return { messages: [], getAgent, subagentTranscripts, chatActions };
    };
    const { reader, publish } = createTranscriptStore(source());
    const first = reader.conversation(CHILD);
    expect(first?.agent.messages).toEqual(HYDRATED_MESSAGES);
    act(() => rendered.result.current.updateSubagentCard('task:other', { status: 'active' }));
    publish(source());
    expect(reader.conversation(CHILD)).toBe(first);
    act(() => rendered.result.current.clearSubagentCards());
    publish(source());
    expect(reader.conversation(CHILD)?.agent.messages).toEqual(HYDRATED_MESSAGES);
    expect(reader.toolCall('search', CHILD)).toMatchObject({ _agent: CHILD, toolName: 'search' });
  });

  it('scopes repeated provider call ids to the replayed task that opened the tool', () => {
    const { rendered } = harness(vi.fn());
    const entry = (taskId: string): SubagentHistoryEntry => ({
      taskId, description: '', type: 'research', status: 'completed', prompt: '',
      currentTool: '', tokenUsage: ZERO_USAGE, toolCalls: 1, messages: HYDRATED_MESSAGES,
    });
    act(() => rendered.result.current.setHistory({ 'task:first': entry('task:first'), [CHILD]: entry(CHILD) }));
    const { reader } = createTranscriptStore({
      messages: HYDRATED_MESSAGES, subagentTranscripts: rendered.result.current.subagentTranscripts,
    });
    expect(reader.toolCall('search', CHILD)?._agent).toBe(CHILD);
    expect(reader.toolCall('search', 'task:missing')).toBeUndefined();
  });

  it.each(['before', 'after'])('keeps replay when a status-only close arrives %s history', (order) => {
    const { rendered } = harness(vi.fn());
    const current = () => rendered.result.current;
    const replay = () => act(() => current().setHistory({
      [CHILD]: {
        taskId: CHILD, description: 'Research AAPL', type: 'research', status: 'completed',
        prompt: '', currentTool: '', tokenUsage: ZERO_USAGE, toolCalls: 1, messages: HYDRATED_MESSAGES,
      },
    }));
    if (order === 'after') replay();
    act(() => current().updateSubagentCard(CHILD, { status: 'cancelled', isActive: false, ownerTaskId: 'task:wf1' }));
    if (order === 'before') {
      expect(current().getAgent(CHILD)?.messages).toEqual([]);
      replay();
    }
    const source = () => ({
      messages: [], getAgent: current().getAgent, subagentTranscripts: current().subagentTranscripts,
      chatActions: { threadId: 'thread-1', navigation: {}, sendInstruction: vi.fn(), readRuns: vi.fn() },
    });
    const { reader, publish } = createTranscriptStore(source());
    expect(reader.conversation(CHILD)?.agent).toMatchObject({
      status: 'cancelled', isActive: false, ownerTaskId: 'task:wf1', description: 'Research AAPL', type: 'research',
      messages: HYDRATED_MESSAGES,
    });
    expect(reader.toolCall('search', CHILD)).toMatchObject({ _agent: CHILD, toolName: 'search' });
    act(() => current().updateSubagentCard(CHILD, { status: 'active', isActive: true, messages: [] }));
    publish(source());
    expect(reader.conversation(CHILD)?.agent.messages).toEqual([]);
    expect(reader.toolCall('search', CHILD)).toBeUndefined();
  });

  it('lands the lazily hydrated transcript on a deep-linked child card', async () => {
    const openChat = vi.fn();
    const { rendered, flushHydrate, waitingForTranscript } = harness(openChat);

    // Deep link / reload straight onto a workflow child: replay projected no
    // lane for it, so the card is created empty and the transcript hydrates.
    rendered.rerender({ initialTaskId: 'o5WVKA' });
    expect(openChat).not.toHaveBeenCalled();
    expect(rendered.result.current.activeAgent?.id).toBe(CHILD);

    await waitFor(() => expect(waitingForTranscript()).toBe(true));
    expect(getSubagentTaskStatus).toHaveBeenCalledTimes(1);

    await act(async () => {
      flushHydrate();
      await Promise.resolve();
    });

    await waitFor(() => {
      const sd = rendered.result.current.cards[`subagent-${CHILD}`]?.subagentData;
      expect(sd?.messages).toHaveLength(HYDRATED_MESSAGES.length);
    });
  });

  it('lands the transcript when the child is opened from the workflow drill-in', async () => {
    const { rendered, flushHydrate } = harness();

    act(() => {
      rendered.result.current.handleOpenSubagentTask({
        subagentId: CHILD,
        description: 'AAPL',
        type: 'research',
        status: 'completed',
        ownerTaskId: 'task:8A1Yqw',
      } as never);
    });

    await act(async () => {
      flushHydrate();
      await Promise.resolve();
    });

    await waitFor(() => {
      const sd = rendered.result.current.cards[`subagent-${CHILD}`]?.subagentData;
      expect(sd?.messages).toHaveLength(HYDRATED_MESSAGES.length);
    });
  });

  it('names a task opened from history by its id, which only the live stream stamps', async () => {
    const { rendered } = harness();

    act(() => {
      rendered.result.current.handleOpenSubagentTask({
        subagentId: 'task:k7Xm2p',
        description: 'Pull AMD calls',
        type: 'general-purpose',
        status: 'completed',
      } as never);
    });

    await waitFor(() => {
      const row = rendered.result.current.getAgent('task:k7Xm2p');
      expect(row?.name).toBe('Task-k7Xm2p');
    });
  });

  it('files the ledger\'s run from the status read on a task that settled unseen', async () => {
    vi.mocked(getSubagentTaskStatus).mockResolvedValueOnce({
      task_id: 'q2Wn8r',
      status: 'completed',
      error: null,
      run_id: 'run-9',
      started_ms: 1_000,
      finished_ms: 4_000,
      model: { id: 'glm-5.3-cn', provider: 'z-ai-cn' },
    });
    const { rendered } = harness();

    act(() => {
      rendered.result.current.handleOpenSubagentTask({
        subagentId: 'task:q2Wn8r',
        description: 'Pull AMD calls',
        type: 'research',
        status: 'running',
      } as never);
    });

    await waitFor(() => expect(rendered.result.current.runs.get('run-9')).toEqual({
      taskId: 'task:q2Wn8r',
      startedAtMs: 1_000,
      finishedAtMs: 4_000,
      model: { id: 'glm-5.3-cn', provider: 'z-ai-cn' },
    }));
    expect(rendered.result.current.subagentTelemetry.resolve('task:q2Wn8r')).toMatchObject({
      startedAtMs: 1_000,
      finishedAtMs: 4_000,
    });
  });

  it('keeps a live streaming card active across a refresh', async () => {
    const { rendered } = harness();

    // Seed a card the way a live subagent stream does: active, non-terminal.
    act(() => {
      rendered.result.current.handleOpenSubagentTask({
        subagentId: 'task:live1',
        description: 'live child',
        type: 'research',
        status: 'running',
      } as never);
    });

    await waitFor(() =>
      expect(
        rendered.result.current.cards['subagent-task:live1']?.subagentData?.isActive,
      ).toBe(true),
    );

    // A second open must not settle a card that is still streaming.
    act(() => {
      rendered.result.current.handleOpenSubagentTask({ subagentId: 'task:live1' });
    });

    expect(
      rendered.result.current.cards['subagent-task:live1']?.subagentData?.isActive,
    ).toBe(true);
  });
});

describe('findWorkflowChildOwner', () => {
  it('resolves a child to its dispatching run', () => {
    const entries = {
      'task:8A1Yqw': {
        workflowRun: {
          children: [
            { childTaskId: 'erHb5Q', label: 'MSFT', subagentType: 'research' },
            { childTaskId: 'o5WVKA', label: 'AAPL', subagentType: 'research' },
          ],
        },
      },
      'task:plain': {},
    } as never;

    expect(findWorkflowChildOwner(entries, 'o5WVKA')).toMatchObject({
      ownerTaskId: 'task:8A1Yqw',
      child: { label: 'AAPL', subagentType: 'research' },
    });
    expect(findWorkflowChildOwner(entries, 'nope')).toBeNull();
    expect(findWorkflowChildOwner(null, 'o5WVKA')).toBeNull();
  });
});
