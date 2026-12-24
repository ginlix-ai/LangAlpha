import { describe, it, expect, vi, beforeEach } from 'vitest';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { AgentMessageGroup } from '../AgentMessageGroup';
import { LinkActionsContext, NO_LINK_ACTIONS } from '../../../contexts/LinkActionsContext';
import { getAgentMessageLiveness } from '../../../utils/api';
import type { ToolCallProcessRecord } from '../../messageList/types';

vi.mock('../../../utils/api', async (orig) => ({
  ...(await orig<Record<string, unknown>>()),
  getAgentMessageLiveness: vi.fn(),
}));
beforeEach(() => { vi.mocked(getAgentMessageLiveness).mockReset(); vi.mocked(getAgentMessageLiveness).mockResolvedValue(null); });

const T1 = '3f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b';
const T2 = '4f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b';
const sent = (id: string, thread: string, message: string, title = 'Q3 model'): ToolCallProcessRecord => ({
  toolName: 'message_agent',
  toolCall: { id, args: { to: thread, message } },
  toolCallResult: { content: 'Sent.', artifact: { status: 'sent', message_id: `m-${id}`, thread_id: thread, title, workspace_name: 'Research' } },
});
const refused = (id: string, thread: string): ToolCallProcessRecord => ({
  toolName: 'message_agent',
  toolCall: { id, args: { to: thread, message: 'lost' } },
  toolCallResult: { content: 'No.', artifact: { status: 'not_sent', reason: 'archived', thread_id: thread } },
});
const three = [
  sent('a', T1, '## First\n\nCheck the **margin** story'),
  sent('b', T1, 'Second note'),
  sent('c', T1, 'Third note'),
];

function show(procs: ToolCallProcessRecord[], extra: { openThread?: () => void; onOpenDetail?: (id: string) => void } = {}) {
  const node = (ps: ToolCallProcessRecord[]) => (
    <LinkActionsContext value={{ ...NO_LINK_ACTIONS, openThread: extra.openThread ?? vi.fn() }}>
      <AgentMessageGroup procs={ps} onOpenDetail={extra.onOpenDetail} />
    </LinkActionsContext>
  );
  const view = renderWithProviders(node(procs));
  return { ...view, rerenderWith: (ps: ToolCallProcessRecord[]) => view.rerender(node(ps)) };
}

describe('AgentMessageGroup', () => {
  it('folds sends to one thread into one row with place and Open', async () => {
    const openThread = vi.fn();
    show(three, { openThread });
    expect(screen.getByText('Sent 3 messages to 1 agent')).toBeInTheDocument();
    expect(screen.getByText('Q3 model')).toBeInTheDocument();
    expect(screen.getByText('Research')).toBeInTheDocument();
    expect(screen.queryByTestId('agent-message-preview')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: /^Open/ }));
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(T1, undefined));
    expect(screen.queryByTestId('agent-message-preview')).toBeNull();
  });

  it('counts the agents, with no place or Open, when targets differ', () => {
    show([sent('a', T1, 'one'), sent('b', T2, 'two', 'Other')]);
    expect(screen.getByText('Sent 2 messages to 2 agents')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^Open/ })).toBeNull();
    expect(screen.queryByText('Research')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: /Sent 2 messages/ }));
    expect(screen.getByText('Other')).toBeInTheDocument();
  });

  it('opens to the sends under the conversation each went to, first written first', async () => {
    const openThread = vi.fn();
    show([sent('a', T1, 'one'), sent('b', T2, 'two', 'Other'), sent('c', T1, 'three')], { openThread });
    fireEvent.click(screen.getByRole('button', { name: /Sent 3 messages/ }));
    const list = screen.getByRole('button', { name: /Sent 3 messages/ }).closest('[data-testid="agent-message-group"]')!;
    const order = [...list.querySelectorAll('[title], [data-testid="agent-message-preview"]')]
      .map((el) => el.getAttribute('data-testid') ? el.textContent : el.getAttribute('title'))
      .filter((text) => text === 'Q3 model' || text === 'Other' || ['one', 'two', 'three'].includes(text ?? ''));
    expect(order).toEqual(['Q3 model', 'one', 'three', 'Other', 'two']);
    expect(screen.getByText('· 2 messages')).toBeInTheDocument();
    expect(screen.getByText('· 1 message')).toBeInTheDocument();
    fireEvent.click(screen.getAllByRole('button', { name: /^Open/ })[1]);
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(T2, undefined));
  });

  it('counts the sends that were not sent apart from those that went', () => {
    show([...three.slice(0, 2), refused('x', T1)]);
    expect(screen.getByText('Sent 2 messages to 1 agent')).toBeInTheDocument();
    expect(screen.getByText(/1 not sent/)).toBeInTheDocument();
  });

  it('counts only the agents a send reached', () => {
    show([sent('a', T1, 'one'), refused('x', T2)]);
    expect(screen.getByText('Sent 1 message to 1 agent')).toBeInTheDocument();
    expect(screen.getByText(/1 not sent/)).toBeInTheDocument();
  });

  it('says none went when none did, with no count beside it', () => {
    show([refused('x', T1), refused('y', T2)]);
    expect(screen.getByText('2 messages not sent')).toBeInTheDocument();
    expect(screen.queryByText(/^Sent/)).toBeNull();
    expect(screen.queryByText(/^\d+ not sent$/)).toBeNull();
  });

  it('opens where the last click asked, whichever read lands first', async () => {
    const openThread = vi.fn();
    let reads = 0;
    let first: (row: unknown) => void = () => {};
    vi.mocked(getAgentMessageLiveness).mockImplementation(() => {
      reads += 1;
      if (reads === 2) return new Promise((resolve) => { first = resolve as (row: unknown) => void; });
      return Promise.resolve(reads === 1 ? null : { message_id: 'm-a', thread_id: T1, as_report: false, turn_index: 4 });
    });
    show(three, { openThread });
    await waitFor(() => expect(reads).toBe(1));
    const open = screen.getByRole('button', { name: /^Open/ });
    fireEvent.click(open);
    fireEvent.click(open);
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(T1, undefined, 4));
    first({ message_id: 'm-a', thread_id: T1, as_report: false, turn_index: 1 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(openThread).toHaveBeenCalledTimes(1);
  });

  it('opens the recipient clicked last when an earlier one reads slower', async () => {
    const openThread = vi.fn();
    let landA: (row: unknown) => void = () => {};
    let clicked = false;
    vi.mocked(getAgentMessageLiveness).mockImplementation((id: string) => {
      if (clicked && id === 'm-a') return new Promise((resolve) => { landA = resolve as (row: unknown) => void; });
      return Promise.resolve(null);
    });
    show([sent('a', T1, 'one'), sent('b', T2, 'two', 'Other')], { openThread });
    fireEvent.click(screen.getByText('Sent 2 messages to 2 agents'));
    const opens = await screen.findAllByRole('button', { name: /^Open/ });
    expect(opens).toHaveLength(2);
    clicked = true;
    fireEvent.click(opens[0]);
    fireEvent.click(opens[1]);
    await waitFor(() => expect(openThread).toHaveBeenCalledWith(T2, undefined));
    landA({ message_id: 'm-a', thread_id: T1, as_report: false, turn_index: 4 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(openThread).toHaveBeenCalledTimes(1);
  });

  it('opens nothing once it is gone before its read lands', async () => {
    const openThread = vi.fn();
    let land: (row: unknown) => void = () => {};
    let reads = 0;
    vi.mocked(getAgentMessageLiveness).mockImplementation(() => {
      reads += 1;
      return reads === 1 ? Promise.resolve(null) : new Promise((resolve) => { land = resolve as (row: unknown) => void; });
    });
    const { unmount } = show(three, { openThread });
    await waitFor(() => expect(reads).toBe(1));
    fireEvent.click(screen.getByRole('button', { name: /^Open/ }));
    await waitFor(() => expect(reads).toBe(2));
    unmount();
    land({ message_id: 'm-a', thread_id: T1, as_report: false, turn_index: 4 });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(openThread).not.toHaveBeenCalled();
  });

  it('shows Sending while a send is in flight', () => {
    show([three[0], { toolName: 'message_agent', toolCall: { id: 'x', args: { to: T1, message: 'now' } }, isInProgress: true }]);
    expect(screen.getAllByText('Sending…').length).toBeGreaterThan(0);
  });

  it('opens to one line per send with plain previews, each opening its message', () => {
    const onOpenDetail = vi.fn();
    show(three, { onOpenDetail });
    fireEvent.click(screen.getByRole('button', { name: /Sent 3 messages/ }));
    const previews = screen.getAllByTestId('agent-message-preview').map((n) => n.textContent);
    expect(previews).toEqual(['First Check the margin story', 'Second note', 'Third note']);
    fireEvent.click(screen.getByText('Second note'));
    expect(onOpenDetail).toHaveBeenCalledWith('b');
  });

  it('keeps its open state when a send joins it', () => {
    const { rerenderWith } = show(three);
    fireEvent.click(screen.getByRole('button', { name: /Sent 3 messages/ }));
    rerenderWith([...three, sent('d', T1, 'Fourth note')]);
    expect(screen.getByText('Sent 4 messages to 1 agent')).toBeInTheDocument();
    expect(screen.getAllByTestId('agent-message-preview')).toHaveLength(4);
  });
});
