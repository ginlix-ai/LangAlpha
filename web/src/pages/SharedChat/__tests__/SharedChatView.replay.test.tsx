/**
 * This view replays the public stream itself rather than going through
 * `replayHistory`, so what a replayed turn's row reads has to be picked up
 * here too.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, waitFor } from '@testing-library/react';

const capturedMessages: Record<string, unknown>[][] = [];

vi.mock('react-router', () => ({
  Link: ({ children }: { children?: React.ReactNode }) => <span>{children}</span>,
}));

vi.mock('../../../contexts/AuthContext', () => ({ useAuth: () => ({ isLoggedIn: false }) }));
vi.mock('../../../contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'light' }),
}));

// MessageList is mocked, so nothing registers with the dispatch-status
// provider the view hosts above it.
vi.mock('../../ChatAgent/hooks/useAnalystDispatchStatus', () => ({
  DispatchStatusProvider: ({ children }: { children: React.ReactNode }) => children,
}));

vi.mock('../../ChatAgent/components/MessageList', () => ({
  default: ({ messages }: { messages: Record<string, unknown>[] }) => {
    capturedMessages.push(messages);
    return <div data-testid="message-list" />;
  },
}));

vi.mock('../../ChatAgent/components/FilePanel', () => ({ default: () => null }));

vi.mock('../../ChatAgent/contexts/WorkspaceContext', () => ({
  WorkspaceProvider: ({ children }: { children?: React.ReactNode }) => <>{children}</>,
}));

let replayEvents: unknown[] = [];

vi.mock('../api', () => ({
  replaySharedThread: vi.fn(async (_token: string, onEvent: (e: unknown) => void) => {
    replayEvents.forEach(onEvent);
  }),
  getSharedFiles: vi.fn(async () => []),
  readSharedFile: vi.fn(async () => ''),
  downloadSharedFile: vi.fn(async () => undefined),
  servedObjectUrl: vi.fn(async () => ''),
  servedBytes: vi.fn(async () => new ArrayBuffer(0)),
  sharedServePrefix: (token: string) => `/api/v1/public/shared/${token}/files/serve/`,
}));

import SharedChatView from '../SharedChatView';
import type { SharedThreadMetadata } from '../api';

const metadata = { kind: 'thread', thread_id: 't1', title: 'Shared', workspace_name: '', msg_type: 'chat', created_at: '', updated_at: '', permissions: {} } as SharedThreadMetadata;

const latest = () => capturedMessages[capturedMessages.length - 1];

const STARTED = '2026-09-21T15:04:00.000Z';
const RUN_STARTED = '2026-09-21T15:04:30.000Z';
const SETTLED = '2026-09-21T15:05:18.000Z';

const turnEvents = [
  {
    event: 'user_message',
    turn_index: 0,
    role: 'user',
    content: 'how long did that take',
    timestamp: STARTED,
    run_started_at: RUN_STARTED,
    run_completed_at: SETTLED,
  },
  {
    event: 'message_chunk',
    turn_index: 0,
    role: 'assistant',
    content_type: 'reasoning_signal',
    content: 'start',
  },
  {
    event: 'message_chunk',
    turn_index: 0,
    role: 'assistant',
    content_type: 'reasoning',
    content: 'weighing it up',
  },
  {
    event: 'message_chunk',
    turn_index: 0,
    role: 'assistant',
    content_type: 'reasoning_signal',
    content: 'complete',
    elapsed_ms: 23000,
  },
  {
    event: 'message_chunk',
    turn_index: 0,
    role: 'assistant',
    content_type: 'text',
    content: '78 seconds.',
  },
  { event: 'replay_done' },
];

/**
 * A shared transcript folds like any other, so it needs the same two numbers.
 * Without them the row still renders, and says the bare `Worked` over a turn
 * whose duration the payload was carrying all along.
 */
describe('SharedChatView turn duration', () => {
  beforeEach(() => {
    capturedMessages.length = 0;
    replayEvents = turnEvents;
  });

  it('stamps the run\'s start and end on the bubble that closes the turn', async () => {
    render(<SharedChatView shareToken="tok" metadata={metadata} />);
    await waitFor(() => expect(capturedMessages.length).toBeGreaterThan(0));

    await waitFor(() => {
      const assistant = latest().find((m) => m.role === 'assistant');
      expect(assistant?.completedAt).toBe(Date.parse(SETTLED));
      expect(assistant?.startedAt).toBe(Date.parse(RUN_STARTED));
    });

    // What a turn from a server that names no start is measured from.
    const user = latest().find((m) => m.role === 'user');
    expect((user?.timestamp as Date).getTime()).toBe(Date.parse(STARTED));
  });

  it('carries the reasoning duration onto the row that shows it', async () => {
    render(<SharedChatView shareToken="tok" metadata={metadata} />);
    await waitFor(() => expect(capturedMessages.length).toBeGreaterThan(0));

    await waitFor(() => {
      const assistant = latest().find((m) => m.role === 'assistant');
      const processes = assistant?.reasoningProcesses as Record<string, Record<string, unknown>>;
      const [process] = Object.values(processes ?? {});
      expect(process?.elapsedMs).toBe(23000);
    });
  });
});

const rejectedCall = [
  { event: 'user_message', turn_index: 0, role: 'user', content: 'sell 10 AAPL' },
  {
    event: 'tool_calls',
    turn_index: 0,
    tool_calls: [{ id: 'tc1', name: 'mcp__moomoo__place_order', args: {} }],
  },
  {
    event: 'tool_call_result',
    turn_index: 0,
    tool_call_id: 'tc1',
    content: 'User rejected the tool call with reason: not now',
    content_type: 'text',
    status: 'error',
  },
  { event: 'replay_done' },
];

/**
 * The public replay is a fourth construction site for the tool-result record,
 * and the only one with no live stream behind it. The regression this guards:
 * a rejected direct order rendered on a shared link as a successful call,
 * because `status` was dropped here and LangChain's rejection prose ("User
 * rejected the tool call") matches none of the failure-prose rules.
 */
describe('SharedChatView tool result replay', () => {
  beforeEach(() => {
    capturedMessages.length = 0;
    replayEvents = rejectedCall;
  });

  it('carries the wire status so a rejected call replays as a failure', async () => {
    render(<SharedChatView shareToken="tok" metadata={metadata} />);

    await waitFor(() => {
      expect(capturedMessages.length).toBeGreaterThan(0);
    });

    await waitFor(() => {
      const assistant = latest().find(
        (m) => (m.toolCallProcesses as Record<string, unknown> | undefined)?.tc1,
      );
      const process = (assistant?.toolCallProcesses as Record<string, Record<string, unknown>>).tc1;
      expect(process.isFailed).toBe(true);
    });
  });
});

const CHUNK = { turn_index: 0, role: 'assistant', id: 'lc_run--x', agent: 'model:abc' };

const stoppedTurn = [
  { event: 'user_message', turn_index: 0, role: 'user', content: 'Summarise the filing' },
  { event: 'message_chunk', ...CHUNK, content_type: 'reasoning_signal', content: 'start' },
  { event: 'message_chunk', ...CHUNK, content_type: 'reasoning', content: 'Reading the risk factors' },
  { event: 'message_chunk', ...CHUNK, content_type: 'reasoning_signal', content: 'complete' },
  { event: 'message_chunk', ...CHUNK, content_type: 'text', content: 'The filing flags three' },
  { event: 'message_chunk', ...CHUNK, finish_reason: 'stopped' },
  { event: 'replay_done' },
];

/**
 * A stopped turn keeps its Stopped chip in a shared transcript: the
 * content-less `finish_reason: "stopped"` close has to reach the handler that
 * stamps `stopped` here too.
 */
describe('SharedChatView stopped turn', () => {
  beforeEach(() => {
    capturedMessages.length = 0;
    replayEvents = stoppedTurn;
  });

  it('stamps the message the stop closed', async () => {
    render(<SharedChatView shareToken="tok" metadata={metadata} />);
    await waitFor(() => expect(capturedMessages.length).toBeGreaterThan(0));

    await waitFor(() => {
      const assistant = latest().find((m) => m.role === 'assistant');
      expect(assistant?.content).toBe('The filing flags three');
      expect(assistant?.stopped).toBe(true);
    });
    const assistant = latest().find((m) => m.role === 'assistant');
    expect(assistant?.isStreaming).toBe(false);
  });
});
