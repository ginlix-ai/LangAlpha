/**
 * An agent message a running turn took in is one line; back-to-back ones fold
 * into one row; one that started its own turn is still boxed.
 */
import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { screen, fireEvent, within } from '@testing-library/react';
import MessageList from '../../MessageList';
import { MessageActionsProvider, type MessageActions } from '../MessageActionsContext';
import { renderWithProviders } from '@/test/utils';
import type { MessageRecord } from '../types';
import type { ShownPlan } from '../requestPlans';

const openThread = vi.fn();
vi.mock('../../../hooks/useOpenLinkedThread', () => ({ useOpenLinkedThread: () => openThread }));

const at = new Date('2026-10-10T12:00:00Z');
const sent = (id: string, text: string, over: Partial<MessageRecord> = {}, workspaceName = 'Credit research'): MessageRecord => ({
  id, role: 'user', content: '', contentType: 'text', timestamp: at, isStreaming: false, isHistory: true, turnIndex: 1,
  steeringDelivered: true,
  provenance: { kind: 'agent_message', threadId: `t-${id}`, workspaceId: 'ws-1', workspaceName, senderKind: 'workspace', senderName: null, messageId: `msg-${id}`, text },
  ...over,
} as MessageRecord);

function renderList(messages: MessageRecord[], actions?: MessageActions, plans?: ReadonlyMap<string, ShownPlan>) {
  return renderWithProviders(
    <MessageActionsProvider actions={actions ?? {}}>
      <MessageList messages={messages} plans={plans} />
    </MessageActionsProvider>,
  );
}

const work = (id: string, over: Record<string, unknown> = {}): MessageRecord => ({
  id, role: 'assistant', content: '', contentType: 'text', timestamp: at, isStreaming: false, isHistory: true, turnIndex: 1,
  contentSegments: [{ type: 'tool_call', order: 0, toolCallId: `tc-${id}` }],
  reasoningProcesses: {},
  toolCallProcesses: { [`tc-${id}`]: { toolName: 'Bash', toolCall: { args: {} }, isInProgress: false, isComplete: true, isFailed: false } },
  ...over,
} as unknown as MessageRecord);

describe('a steered agent message', () => {
  it('folds messages taken in at different steps when the step between draws nothing', () => {
    const { container } = renderList([
      { id: 'u-0', role: 'user', content: 'run it', contentType: 'text', timestamp: at, isStreaming: false, isHistory: true, turnIndex: 1 } as MessageRecord,
      work('a-0'),
      sent('m-1', 'one'),
      sent('m-2', 'two'),
      work('a-1'),
      sent('m-3', 'three'),
      work('a-2', {
        content: 'done', completedAt: Date.parse('2026-10-10T12:00:30Z'),
        contentSegments: [{ type: 'tool_call', order: 0, toolCallId: 'tc-a-2' }, { type: 'text', content: 'done', order: 1 }],
      }),
    ]);
    expect(container.querySelector('[data-turn-fold]')?.getAttribute('data-turn-fold')).toBe('collapsed');
    expect(screen.getByRole('button', { name: /Credit research sent 3 messages/ })).toBeInTheDocument();
  });

  it('is one line with a plain preview, and opens the panel on click', () => {
    const onOpenAgentMessage = vi.fn();
    renderList([sent('m-1', '## Findings\n\nThe **spread** widened.')], { onOpenAgentMessage });
    expect(screen.getByTestId('agent-message-preview')).toHaveTextContent('Findings The spread widened.');
    expect(screen.queryByTestId('agent-message-text')).toBeNull();
    // Named by what it shows, not by a label standing in for it.
    fireEvent.click(screen.getByRole('button', { name: 'Findings The spread widened.' }));
    expect(onOpenAgentMessage).toHaveBeenCalledWith('msg-m-1');
  });

  it('has no label over its visible words, and no button inside another', () => {
    renderList([sent('m-1', 'hello there')], { onOpenAgentMessage: vi.fn() });
    const preview = screen.getByRole('button', { name: 'hello there' });
    expect(preview).not.toHaveAttribute('aria-label');
    expect(preview.querySelector('button')).toBeNull();
    expect(preview.closest('button')).toBe(preview);
  });

  it('opens the sender\'s thread, not the panel, from the sender name', () => {
    const onOpenAgentMessage = vi.fn();
    renderList([sent('m-1', 'hello')], { onOpenAgentMessage });
    fireEvent.click(screen.getByRole('button', { name: 'Credit research' }));
    expect(openThread).toHaveBeenCalledWith('t-m-1', 'ws-1');
    expect(onOpenAgentMessage).not.toHaveBeenCalled();
  });

  it('expands in place where there is no panel', () => {
    renderList([sent('m-1', 'The full text.')]);
    expect(screen.queryByTestId('agent-message-text')).toBeNull();
    const open = screen.getByRole('button', { name: 'The full text.' });
    expect(open).toHaveAttribute('aria-expanded', 'false');
    fireEvent.click(open);
    expect(open).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByTestId('agent-message-text')).toHaveTextContent('The full text.');
  });

  it('carries the steered hint as a title', () => {
    const { container } = renderList([sent('m-1', 'hi')]);
    expect(container.querySelector('[title="Credit research · Taken in by a run already going"]')).not.toBeNull();
  });

  it('folds three in a row from one sender into one row that opens to three lines', () => {
    const { container } = renderList([sent('m-1', 'one'), sent('m-2', 'two'), sent('m-3', 'three')]);
    const group = screen.getByRole('button', { name: /Credit research sent 3 messages/ });
    expect(group).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryAllByTestId('agent-message-preview')).toHaveLength(0);
    // The row is the first message's, for focus and the minimap.
    expect(container.querySelectorAll('[data-report]')).toHaveLength(1);
    expect(container.querySelector('[data-report]')).toHaveAttribute('data-message-id', 'm-1');
    // Every member's id finds the row, for a jump to a message folded away.
    expect(container.querySelector('[data-report]')).toHaveAttribute('data-message-ids', 'm-1 m-2 m-3');
    fireEvent.click(group);
    expect(screen.getAllByTestId('agent-message-preview').map((el) => el.textContent)).toEqual(['one', 'two', 'three']);
    const second = container.querySelector<HTMLElement>('[data-message-id="m-2"]')!;
    expect(within(second).getByTestId('agent-message-preview')).toHaveTextContent('two');
    expect(container.querySelector('[data-message-id="m-3"]')).not.toBeNull();
  });

  it('names the count of agents when the senders differ', () => {
    renderList([sent('m-1', 'one'), sent('m-2', 'two', {}, 'Macro'), sent('m-3', 'three')]);
    expect(screen.getByRole('button', { name: /3 messages from 2 agents/ })).toBeInTheDocument();
  });

  it('does not fold across turns', () => {
    renderList([sent('m-1', 'one'), sent('m-2', 'two', { turnIndex: 2 })]);
    expect(screen.queryByRole('button', { name: /sent 2 messages/ })).toBeNull();
    expect(screen.getAllByTestId('agent-message-preview')).toHaveLength(2);
  });

  it('draws the plan it asked for under it when it started its own turn', () => {
    const plan: ShownPlan = { steps: [{ title: 'Read the filing', status: 'completed' }], state: 'ended' };
    const { container, unmount } = renderList([sent('m-1', 'A boxed note', { steeringDelivered: false })], undefined, new Map([['m-1', plan]]));
    expect(container.querySelector('[data-agent-plan]')).toHaveTextContent('Read the filing');
    unmount();
    // A line carries its turn's request on, so it has no plan of its own.
    const steered = renderList([sent('m-1', 'A line')], undefined, new Map([['m-1', plan]]));
    expect(steered.container.querySelector('[data-agent-plan]')).toBeNull();
  });

  it('is still boxed when it started its own turn', () => {
    renderList([sent('m-1', 'A boxed note', { steeringDelivered: false })]);
    expect(screen.getByTestId('agent-message-text')).toHaveTextContent('A boxed note');
    expect(screen.getByText('Credit research sent a message')).toBeInTheDocument();
    expect(screen.queryByTestId('agent-message-preview')).toBeNull();
  });
});
