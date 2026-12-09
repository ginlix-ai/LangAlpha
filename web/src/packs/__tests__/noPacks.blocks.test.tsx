import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, cleanup, render, renderHook } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createElement } from 'react';
import i18n from '@/i18n';

/**
 * A build that carries no pack: a call that published chart layers draws the
 * row the same call with none draws, the stream and a replay take a layer's
 * artifact and a command's report as they take an unknown artifact and a
 * report with nothing for a pack, and a comment kept on a chart is named and
 * placed as an anchor no viewer knows, opening nothing.
 */

vi.mock('virtual:packs/chat', () => ({ default: [] }));
vi.mock('virtual:packs/chatPanels', () => ({ default: [] }));
vi.mock('virtual:packs/chatTools', () => ({ default: [] }));
vi.mock('virtual:packs/chatStream', () => ({ default: [] }));
vi.mock('virtual:packs/commentAnchors', () => ({ default: [] }));
vi.mock('virtual:packs/commandReports', () => ({ default: [] }));
vi.mock('virtual:packs/filePanel', () => ({ default: [] }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));

const api = vi.hoisted(() => ({ replayThreadHistory: vi.fn() }));
const { navigate } = vi.hoisted(() => ({ navigate: vi.fn() }));
vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  replayThreadHistory: api.replayThreadHistory,
  getPreviewUrl: vi.fn(),
}));
vi.mock('react-router', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useNavigate: () => navigate,
}));

import { MessageContentSegments } from '@/pages/ChatAgent/components/messageList/MessageContentSegments';
import { projectMessageContent } from '@/pages/ChatAgent/components/messageList/contentProjection';
import { planReportBlocks, packBlockKind } from '@/pages/ChatAgent/components/messageList/blockKinds';
import { projectTurns } from '@/pages/ChatAgent/components/messageList/turnProjection';
import type { ContentSegmentRecord, MessageRecord, ToolCallProcessRecord } from '@/pages/ChatAgent/components/messageList/types';
import { createStreamEventProcessor } from '@/pages/ChatAgent/session/stream/processStreamEvent';
import { loadConversationHistory } from '@/pages/ChatAgent/session/history/replayHistory';
import { buildRuntime, makeDeps, replayOf } from '@/pages/ChatAgent/session/history/__tests__/replayHarness';
import { reportRowProvenance } from '@/pages/ChatAgent/session/provenance';
import {
  anchorLabel, draftHeading, outlineOf, partEntries, partLabels, spotPhrase,
} from '@/pages/ChatAgent/components/artifactComments/anchorKinds';
import { commentFileTitle } from '@/pages/ChatAgent/components/artifactComments/artifactCommentSend';
import { PACK_COMMENT_TARGETS, commentTargetKind } from '@/pages/ChatAgent/components/artifactComments/commentTargets';
import { useOtherTimeframeRecords } from '@/pages/ChatAgent/components/artifactComments/useOtherTimeframes';
import { useRightPanel } from '@/pages/ChatAgent/components/chatView/useRightPanel';
import type { ArtifactCommentAnchor, ReportSource } from '@/types/api';
import type { UserMessage } from '@/types/chat';

const t = i18n.t.bind(i18n) as unknown as Parameters<typeof spotPhrase>[0];

const layer = (layer_id: string, title: string) => ({
  workspace_id: 'ws-1', chart_id: 'ACME:1day', symbol: 'ACME', timeframe: '1day', layer_id, title, summary: 'why', as_of: '2030-01-01',
});
const LAYERS = [layer('channel', 'Rising channel'), layer('levels', 'Support levels')];
const REPORT = {
  kind: 'command_report', command_id: 'bg-1', tool: 'Bash', description: 'Backtest', status: 'completed', tool_call_id: 'c1',
} as const;

function settled(artifact: Record<string, unknown>): ToolCallProcessRecord {
  return {
    toolName: 'ExecuteCode',
    toolCall: { id: 't1', name: 'ExecuteCode', args: {} },
    toolCallResult: { content: 'SUCCESS', artifact },
    isInProgress: false,
    isComplete: true,
    order: 0,
  } as unknown as ToolCallProcessRecord;
}

const segments = [
  { type: 'tool_call', toolCallId: 't1', order: 0 },
  { type: 'text', content: 'Done.', order: 1 },
] as ContentSegmentRecord[];

/** The message as the transcript draws it, React's generated ids numbered by first use. */
function drawn(proc: ToolCallProcessRecord): string {
  const { container } = render(
    createElement(
      QueryClientProvider,
      { client: new QueryClient() },
      createElement(
        MemoryRouter,
        null,
        createElement(MessageContentSegments, {
          segments, reasoningProcesses: {}, toolCallProcesses: { t1: proc }, subagentTasks: {}, isStreaming: false,
        }),
      ),
    ),
  );
  const seen = new Map<string, string>();
  const html = container.innerHTML.replace(/_r_[0-9a-z]+_/g, (id) => {
    if (!seen.has(id)) seen.set(id, `<id${seen.size}>`);
    return seen.get(id)!;
  });
  cleanup();
  return html;
}

type Processor = Parameters<typeof createStreamEventProcessor>;

/** A turn streamed by this build's processor, and what it left in the query cache. */
async function streamed(events: Record<string, unknown>[]) {
  const queryClient = new QueryClient();
  let messages = [
    { id: 'u0', role: 'user', content: 'chart it', turnIndex: 0 },
    { id: 'a1', role: 'assistant', content: '', isStreaming: true, turnIndex: 0, contentSegments: [], reasoningProcesses: {}, toolCallProcesses: {} },
  ] as unknown as MessageRecord[];
  const setMessages = (updater: (prev: MessageRecord[]) => MessageRecord[]) => {
    messages = updater(messages);
  };
  const rt = {
    queryClient, setMessages, queueMessages: setMessages, flushMessages: () => {}, updateSubagentCard: () => {},
    currentMessageRef: { current: 'a1' }, lastEventIdRef: { current: null }, currentRunIdRef: { current: null },
    latestRunIdRef: { current: null }, latestRunEpochRef: { current: 0 }, threadIdRef: { current: 'thread-1' },
    pendingAnalystBackfillRef: { current: new Map() },
  };
  const deps = {
    clearModelStatus: () => {}, refreshMarketWatch: () => {}, refreshWakeups: () => {}, refreshCommands: () => {},
    armReportBack: () => {}, refreshWorkspaces: () => {}, refreshWorkspaceFolder: null,
  };
  const refs = {
    contentOrderCounterRef: { current: 0 }, currentReasoningIdRef: { current: null }, currentToolCallIdRef: { current: null },
    subagentStateRefs: {}, steeringAtOrderRef: { current: null }, isReconnect: false,
  };
  const process = createStreamEventProcessor(
    rt as unknown as Processor[0], deps as unknown as Processor[1], 'a1', refs as unknown as Processor[3], () => null,
  );
  for (const event of events) process(event as never);
  await new Promise((resolve) => setTimeout(resolve, 0));
  const cache = queryClient.getQueryCache().getAll().map((q) => ({ key: q.queryKey, invalidated: q.state.isInvalidated }));
  return { messages: JSON.parse(JSON.stringify(messages)) as MessageRecord[], cache };
}

const turn = (artifactType: string, layers: unknown[] | null) => [
  { event: 'message_chunk', content_type: 'text', content: 'Looking at ACME.', agent: 'main' },
  { event: 'tool_calls', tool_calls: [{ id: 'c1', name: 'ExecuteCode', args: {} }], agent: 'main' },
  { event: 'artifact', agent: 'main', artifact_type: artifactType, artifact_id: 'acme-channel', payload: { op: 'add', ...LAYERS[0] } },
  {
    event: 'tool_call_result', tool_call_id: 'c1', content: 'SUCCESS', agent: 'main',
    artifact: layers ? { type: 'execute_code', chart_layers: layers } : { type: 'execute_code' },
  },
  { event: 'message_chunk', content_type: 'text', content: 'Done.', agent: 'main' },
  { event: 'metadata', run_id: 'run-2', turn_index: 1, report_source: layers ? { ...REPORT, chart_layers: layers } : REPORT },
];

const CHART_ANCHOR = {
  kind: 'chart', marks: [{ type: 'point', time: '2030-01-02', price: 101.5 }],
} as unknown as ArtifactCommentAnchor;
const UNKNOWN_ANCHOR = { kind: 'some_unknown_kind' } as unknown as ArtifactCommentAnchor;

beforeEach(() => {
  vi.clearAllMocks();
  vi.useFakeTimers({ toFake: ['Date'], now: new Date('2030-01-03T00:00:00Z') });
  return () => vi.useRealTimers();
});

describe('message blocks with no pack', () => {
  it('registers no kind of its own beyond base', () => {
    expect(packBlockKind('chart_layers')).toBeUndefined();
    expect(packBlockKind('text')).toBeUndefined();
  });

  it('draws a call that published chart layers as the same call with none', () => {
    expect(drawn(settled({ type: 'execute_code', chart_layers: LAYERS }))).toBe(drawn(settled({ type: 'execute_code' })));
    const message = {
      id: 'a0', role: 'assistant', content: 'Done.', contentType: 'text', contentSegments: segments,
      reasoningProcesses: {}, toolCallProcesses: { t1: settled({ type: 'execute_code', chart_layers: LAYERS }) },
    } as unknown as MessageRecord;
    const projection = projectMessageContent(message);
    expect(projection.blocks.map((b) => b.type)).toEqual(['activity', 'text']);
    expect(projection.hasRetained).toBe(false);
  });

  it("streams a layer's artifact as an unknown one, and a report's layers as a report with none", async () => {
    const withLayers = await streamed(turn('chart_layer', LAYERS));
    const unknown = await streamed(turn('some_unknown_artifact', null));
    expect(JSON.stringify(withLayers.messages).replaceAll('chart_layer"', 'some_unknown_artifact"'))
      .toBe(JSON.stringify(unknown.messages).replace(/"artifact":\{"type":"execute_code"\}/, `"artifact":{"type":"execute_code","chart_layers":${JSON.stringify(LAYERS)}}`));
    expect(withLayers.cache).toEqual(unknown.cache);
    const report = withLayers.messages.find((m) => m.id === 'report-run-2');
    expect(report?.provenance).not.toHaveProperty('chartLayers');
  });

  it('replays a thread whose calls and report published layers, drawing no block for them', async () => {
    const at = { thread_id: 'thread-1' };
    api.replayThreadHistory.mockImplementation(replayOf([
      { event: 'user_message', data: { ...at, turn_index: 0, content: 'chart it' } },
      { event: 'tool_calls', data: { ...at, turn_index: 0, tool_calls: [{ id: 'c1', name: 'ExecuteCode', args: {} }] } },
      { event: 'artifact', data: { ...at, turn_index: 0, artifact_type: 'chart_layer', artifact_id: 'acme-channel', payload: { op: 'add', ...LAYERS[0] } } },
      { event: 'tool_call_result', data: { ...at, turn_index: 0, tool_call_id: 'c1', content: 'SUCCESS', status: 'success', artifact: { type: 'execute_code', chart_layers: LAYERS } } },
      { event: 'message_chunk', data: { ...at, turn_index: 0, role: 'assistant', content_type: 'text', content: 'Done.' } },
      {
        event: 'user_message',
        data: { ...at, turn_index: 1, content: '', query_type: 'system', report_run_id: 'run-2', metadata: { report_source: { ...REPORT, chart_layers: LAYERS } } },
      },
      { event: 'message_chunk', data: { ...at, turn_index: 1, role: 'assistant', content_type: 'text', content: 'Redrawn.' } },
    ]));
    const { rt, read } = buildRuntime();
    await loadConversationHistory(rt, makeDeps());
    const messages = read() as unknown as MessageRecord[];
    const report = (read() as UserMessage[]).find((m) => m.provenance?.kind === 'command_report');
    expect(report).toBeDefined();
    expect(report?.provenance).not.toHaveProperty('chartLayers');
    const reports = planReportBlocks(projectTurns(messages) as never);
    expect(reports.byReport.size).toBe(0);
    expect(reports.leftByMessage.size).toBe(0);
    const kinds = messages.filter((m) => m.role === 'assistant').flatMap((m) => projectMessageContent(m).blocks.map((b) => b.type));
    expect(kinds).not.toContain('pack');
  });

  it('keeps nothing for a pack on a report row', () => {
    const source = { ...REPORT, chart_layers: LAYERS } as unknown as ReportSource;
    expect(reportRowProvenance(source)).toEqual(reportRowProvenance(REPORT));
  });
});

describe('comments with no pack', () => {
  it('names and places a chart-anchored comment as one on an anchor no viewer knows', () => {
    for (const read of [anchorLabel, partEntries, outlineOf]) expect(read(CHART_ANCHOR)).toEqual(read(UNKNOWN_ANCHOR));
    expect(spotPhrase(t, CHART_ANCHOR)).toBe(spotPhrase(t, UNKNOWN_ANCHOR));
    expect(draftHeading(t, CHART_ANCHOR)).toEqual(draftHeading(t, UNKNOWN_ANCHOR));
    expect(partLabels(t, CHART_ANCHOR)).toBeNull();
    expect(outlineOf(CHART_ANCHOR)).toBe('words');
  });

  it("names a chart's comments by their path, as a file with no title", () => {
    expect(commentTargetKind('chart')).toBeUndefined();
    expect(PACK_COMMENT_TARGETS).toEqual([]);
    expect(commentFileTitle({ kind: 'chart', path: 'ACME:1day', title: null })).toBe('ACME:1day');
  });

  it("lists no other timeframes and opens nothing for a chart's comment", () => {
    const client = new QueryClient();
    const wrapper = ({ children }: { children: React.ReactNode }) => createElement(QueryClientProvider, { client }, children);
    const target = { kind: 'chart', path: 'ACME:1day' } as Parameters<typeof useOtherTimeframeRecords>[1];
    const others = renderHook(() => useOtherTimeframeRecords('ws-1', target, true), { wrapper });
    expect(others.result.current).toMatchObject({ records: [], failed: false });
    expect(client.getQueryCache().getAll().map((q) => q.state.fetchStatus)).not.toContain('fetching');

    for (const isMobile of [false, true]) {
      const panel = renderHook(() => useRightPanel({
        isMobile, workspaceId: 'ws-1', threadId: null, isActive: true,
        containerRef: { current: null }, setFilePanelWorkspaceId: vi.fn(), messages: [],
      }), { wrapper: ({ children }) => createElement(MemoryRouter, { initialEntries: ['/chat/t1'] }, children) });
      act(() => panel.result.current.handleOpenArtifactComment({
        artifactId: 'a-1', workspaceId: 'ws-1', kind: 'chart', path: 'ACME:1day', commentId: 'c-9',
      }));
      expect(panel.result.current.panelTarget).toBeNull();
      panel.unmount();
    }
    expect(navigate).not.toHaveBeenCalled();
  });
});
