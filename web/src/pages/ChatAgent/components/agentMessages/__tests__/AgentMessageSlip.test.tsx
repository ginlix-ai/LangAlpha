/**
 * A sent agent message is one line. The row opens the whole message in the
 * panel through the detail handler; Open goes to the thread it went to.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { AgentMessageSlip } from '../AgentMessageSlip';
import { AgentMessageDetail } from '../AgentMessageDetail';
import { ThreadLinkChip } from '../../ThreadLinkChip';
import { LinkActionsContext, NO_LINK_ACTIONS } from '../../../contexts/LinkActionsContext';
import { getAgentMessageLiveness } from '../../../utils/api';
import type { ToolCallProcessRecord } from '../../messageList/types';
import { botsClient, makeBot } from '../../bots/__tests__/fixtures';

vi.mock('../../../utils/api', async (orig) => ({
  ...(await orig<Record<string, unknown>>()),
  getAgentMessageLiveness: vi.fn(),
}));
const liveness = vi.mocked(getAgentMessageLiveness);
const MESSAGE = 'a1b2c3d4-0000-4000-8000-000000000001';
const answer = (turn_index: number | null) =>
  ({ message_id: MESSAGE, thread_id: '3f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b', as_report: false, turn_index });

beforeEach(() => {
  liveness.mockReset();
  liveness.mockResolvedValue(null);
});

const THREAD = '3f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b';
const LONG = '## Findings\n\nThe **margin** story holds.\n\n- one\n- two\n\n' + 'More detail. '.repeat(40);

const proc = (artifact: Record<string, unknown> | null, extra: Partial<ToolCallProcessRecord> = {}): ToolCallProcessRecord => ({
  toolName: 'message_agent',
  toolCall: { id: 'tc1', args: { target: THREAD, text: LONG } },
  toolCallResult: artifact ? { content: 'Sent.', artifact } : null,
  ...extra,
});

const SENT = { status: 'sent', message_id: MESSAGE, thread_id: THREAD, title: 'Q3 model', workspace_name: 'Research' };
const OTTO_PHOTO = { kind: 'photo', url: 'https://example.com/otto.png' };
const TO_OTTO = { ...SENT, title: 'Chat', workspace_name: null, home: true, bot: { bot_id: 'b-otto', name: 'Otto', handle: 'otto' } };

function withThreads(openThread: (id: string, workspaceId?: string | null, focusTurn?: number) => void, node: React.ReactNode) {
  return renderWithProviders(
    <LinkActionsContext value={{ ...NO_LINK_ACTIONS, openThread }}>{node}</LinkActionsContext>,
  );
}

describe('AgentMessageSlip', () => {
  it('is one line: title, status and place, with no message text', () => {
    withThreads(vi.fn(), <AgentMessageSlip proc={proc(SENT)} onOpenDetail={vi.fn()} />);
    expect(screen.getByText('Message to Q3 model')).toBeInTheDocument();
    expect(screen.getByText('Sent')).toBeInTheDocument();
    expect(screen.getByText('Research')).toBeInTheDocument();
    expect(screen.queryByText(/margin/)).toBeNull();
    expect(screen.queryByText('Show all')).toBeNull();
  });

  it('opens the detail with the row, and the thread with Open only', async () => {
    const openThread = vi.fn();
    const onOpenDetail = vi.fn();
    withThreads(openThread, <AgentMessageSlip proc={proc(SENT)} onOpenDetail={onOpenDetail} />);
    fireEvent.click(screen.getByRole('button', { name: /Message to Q3 model/ }));
    expect(onOpenDetail).toHaveBeenCalledTimes(1);
    expect(openThread).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole('button', { name: /^Open/ }));
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(THREAD, undefined));
    expect(onOpenDetail).toHaveBeenCalledTimes(1);
  });

  it('leaves a message to any other thread with its envelope and place, and no face', () => {
    withThreads(vi.fn(), <AgentMessageSlip proc={proc(SENT)} onOpenDetail={vi.fn()} />);
    expect(screen.queryByTestId('bot-avatar')).toBeNull();
    expect(screen.queryByTestId('bot-avatar-pending')).toBeNull();
    expect(screen.queryByText(/^@/)).toBeNull();
  });

  it("names a bot's conversation by the bot, with its face and @handle in place of where it lives", async () => {
    renderWithProviders(<AgentMessageSlip proc={proc(TO_OTTO)} onOpenDetail={vi.fn()} />, {
      queryClient: botsClient({ bots: [makeBot({ bot_id: 'b-otto', name: 'Otto', handle: 'otto', thread_id: THREAD, settings: { avatar: OTTO_PHOTO } })] }),
    });
    expect(screen.getByText('Message to Otto')).toBeInTheDocument();
    expect(screen.getByText('@otto')).toBeInTheDocument();
    expect(screen.queryByText('Home')).toBeNull();
    expect(await screen.findByTestId('bot-avatar')).toHaveAttribute('data-look', 'photo');
  });

  it('draws a bot the list does not hold from what the message says, with a look seeded from its name', async () => {
    renderWithProviders(<AgentMessageSlip proc={proc(TO_OTTO)} readOnly onOpenDetail={vi.fn()} />);
    expect(screen.getByText('Message to Otto')).toBeInTheDocument();
    expect(screen.getByText('@otto')).toBeInTheDocument();
    expect(await screen.findByTestId('bot-avatar')).toHaveAttribute('data-look', 'character');
  });

  it('names a renamed bot as the bots list has it now, not as the message saved it', async () => {
    renderWithProviders(<AgentMessageSlip proc={proc(TO_OTTO)} onOpenDetail={vi.fn()} />, {
      queryClient: botsClient({ bots: [makeBot({ bot_id: 'b-otto', name: 'Nova', handle: 'nova', thread_id: THREAD })] }),
    });
    expect(screen.getByText('Message to Nova')).toBeInTheDocument();
    expect(screen.getByText('@nova')).toBeInTheDocument();
    expect(screen.queryByText('@otto')).toBeNull();
    expect(await screen.findByTestId('bot-avatar')).toBeInTheDocument();
  });

  it("finds the bot of a message saved before messages named it, by its thread, under the call's old names", async () => {
    const old = proc({ ...SENT, title: 'Chat' }, { toolCall: { id: 'tc1', args: { to: THREAD, message: 'Ping' } } });
    renderWithProviders(<AgentMessageSlip proc={old} onOpenDetail={vi.fn()} />, {
      queryClient: botsClient({ bots: [makeBot({ name: 'Otto', handle: 'otto', thread_id: THREAD })] }),
    });
    expect(screen.getByText('Message to Otto')).toBeInTheDocument();
    expect(screen.getByText('@otto')).toBeInTheDocument();
    expect(screen.queryByText('Research')).toBeNull();
    expect(await screen.findByTestId('bot-avatar')).toBeInTheDocument();
  });

  it('has no Open when the message was not sent, in a share, or with no thread', () => {
    const { unmount } = withThreads(vi.fn(), <AgentMessageSlip proc={proc({ status: 'not_sent', reason: 'archived', thread_id: THREAD })} onOpenDetail={vi.fn()} />);
    expect(screen.getByText('Not sent: archived or deleted')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^Open/ })).toBeNull();
    unmount();
    const share = renderWithProviders(<AgentMessageSlip proc={proc(SENT)} readOnly onOpenDetail={vi.fn()} />);
    expect(screen.queryByRole('button', { name: /^Open/ })).toBeNull();
    share.unmount();
    renderWithProviders(<AgentMessageSlip proc={proc({ status: 'sent' }, { toolCall: { id: 'tc1', args: { target: 'x', text: 'hi' } } })} onOpenDetail={vi.fn()} />);
    expect(screen.queryByRole('button', { name: /^Open/ })).toBeNull();
  });
});

describe('AgentMessageDetail', () => {
  it('renders the whole message as markdown under a header with Open conversation', async () => {
    const openThread = vi.fn();
    withThreads(openThread, <AgentMessageDetail proc={proc(SENT)} />);
    expect(screen.getByText('Message to Q3 model')).toBeInTheDocument();
    expect(screen.getByRole('heading', { level: 2, name: 'Findings' })).toBeInTheDocument();
    expect(screen.getByText('margin').tagName).toBe('STRONG');
    expect(screen.getAllByRole('listitem')).toHaveLength(2);
    fireEvent.click(screen.getByRole('button', { name: /Open conversation/ }));
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(THREAD, undefined));
  });

  it('stops reading after a live turn once three reads failed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      liveness.mockRejectedValue(new Error('offline'));
      const { rerender } = withThreads(vi.fn(), <AgentMessageSlip proc={proc(SENT)} isStreaming onOpenDetail={vi.fn()} />);
      rerender(
        <LinkActionsContext value={{ ...NO_LINK_ACTIONS, openThread: vi.fn() }}>
          <AgentMessageSlip proc={proc(SENT)} onOpenDetail={vi.fn()} />
        </LinkActionsContext>,
      );
      await waitFor(() => expect(liveness).toHaveBeenCalledTimes(1));
      for (let i = 0; i < 6; i++) await vi.advanceTimersByTimeAsync(4000);
      expect(liveness).toHaveBeenCalledTimes(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it('opens at the turn the slip already read, with no second request', async () => {
    liveness.mockResolvedValue(answer(6));
    const openThread = vi.fn();
    withThreads(openThread, <AgentMessageDetail proc={proc(SENT)} />);
    await waitFor(() => expect(liveness).toHaveBeenCalledTimes(1));
    await screen.findByRole('button', { name: /Open conversation/ });
    await new Promise((r) => setTimeout(r, 20));
    fireEvent.click(screen.getByRole('button', { name: /Open conversation/ }));
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(THREAD, undefined, 6));
    expect(liveness).toHaveBeenCalledTimes(1);
  });

  it('drops an Open whose read lands after another thread link was clicked', async () => {
    let answerRead: (v: ReturnType<typeof answer>) => void = () => {};
    liveness.mockReturnValueOnce(new Promise((r) => { answerRead = r; }) as never);
    const openThread = vi.fn();
    renderWithProviders(
      <LinkActionsContext value={{ ...NO_LINK_ACTIONS, openThread }}>
        <AgentMessageDetail proc={proc(SENT)} />
        <ThreadLinkChip route="/chat/t/thread-b" threadId="thread-b" pasted={false} plain={false}>B</ThreadLinkChip>
      </LinkActionsContext>,
    );
    fireEvent.click(await screen.findByRole('button', { name: /Open conversation/ }));
    fireEvent.click(screen.getByRole('link', { name: /B/ }));
    expect(openThread).toHaveBeenCalledWith('thread-b', undefined);
    await act(async () => answerRead(answer(4)));
    expect(openThread).toHaveBeenCalledTimes(1);
  });

  it('reads the turn again on click once its answer is over a minute old, and opens at the end if that fails', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      liveness.mockResolvedValueOnce(answer(6)).mockRejectedValue(new Error('offline'));
      const openThread = vi.fn();
      withThreads(openThread, <AgentMessageDetail proc={proc(SENT)} />);
      await waitFor(() => expect(liveness).toHaveBeenCalledTimes(1));
      await vi.advanceTimersByTimeAsync(61_000);
      fireEvent.click(screen.getByRole('button', { name: /Open conversation/ }));
      await waitFor(() => expect(openThread).toHaveBeenCalledWith(THREAD, undefined));
      expect(liveness).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it('asks once more on click when the answer has no turn yet', async () => {
    liveness.mockResolvedValueOnce(answer(null)).mockResolvedValue(answer(2));
    const openThread = vi.fn();
    withThreads(openThread, <AgentMessageDetail proc={proc(SENT)} />);
    await waitFor(() => expect(liveness).toHaveBeenCalledTimes(1));
    await new Promise((r) => setTimeout(r, 20));
    fireEvent.click(screen.getByRole('button', { name: /Open conversation/ }));
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(THREAD, undefined, 2));
    expect(liveness).toHaveBeenCalledTimes(2);
  });

  it('shows the text that has arrived while the call streams, with no way in yet', () => {
    renderWithProviders(
      <AgentMessageDetail proc={{ toolName: 'message_agent', isInProgress: true, toolCall: { id: 'tc1', args: { text: 'Half a thou' } } }} />,
    );
    expect(screen.getByText(/Half a thou/)).toBeInTheDocument();
    expect(screen.getByText('Sending…')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Open conversation/ })).toBeNull();
  });
});
