/**
 * A received agent message is clipped by how tall it renders, not how many
 * characters it has: a tall one gets Show all and its length, a short one is
 * whole. Show all opens the message tab through the panel handler, and
 * expands in place where there is none (a share).
 */
import { afterEach, describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { MessageActionsProvider, type MessageActions } from '../MessageActionsContext';
import { ReportRow } from '../ReportRow';
import type { MessageProvenance } from '@/types/chat';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

const message = (text: string): Extract<MessageProvenance, { kind: 'agent_message' }> => ({
  kind: 'agent_message',
  threadId: 't-2',
  workspaceId: 'ws-1',
  workspaceName: 'Research',
  senderKind: 'workspace',
  senderName: null,
  messageId: 'msg-1',
  text,
});

const TALL = Array.from({ length: 40 }, (_, i) => `Line ${i} of the findings.`).join('\n\n');

// jsdom lays nothing out: the rendered height is whatever the test says.
let height = 0;
const original = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'scrollHeight');
function renderedHeight(px: number) {
  height = px;
  Object.defineProperty(HTMLElement.prototype, 'scrollHeight', { configurable: true, get: () => height });
}
afterEach(() => {
  if (original) Object.defineProperty(HTMLElement.prototype, 'scrollHeight', original);
  else delete (HTMLElement.prototype as { scrollHeight?: number }).scrollHeight;
});

function renderRow(text: string, actions: MessageActions = {}) {
  return render(
    <MemoryRouter>
      <MessageActionsProvider actions={actions}>
        <ReportRow id="row-1" provenance={message(text)} />
      </MessageActionsProvider>
    </MemoryRouter>,
  );
}

describe('a received agent message', () => {
  it('is clipped under a fade when it renders taller than the clip, with Show all and its length', () => {
    renderedHeight(900);
    renderRow(TALL);
    expect(screen.getByTestId('agent-message-fade')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Show all' })).toBeInTheDocument();
    expect(screen.getByText('200 words')).toBeInTheDocument();
  });

  it('is shown whole, with no control, when it fits, however many characters it has', () => {
    renderedHeight(60);
    renderRow('A short note.\n\n' + 'x'.repeat(400));
    expect(screen.queryByTestId('agent-message-fade')).toBeNull();
    expect(screen.queryByRole('button', { name: 'Show all' })).toBeNull();
  });

  it('opens the message in the panel by its id with Show all', () => {
    renderedHeight(900);
    const onOpenAgentMessage = vi.fn();
    renderRow(TALL, { onOpenAgentMessage });
    fireEvent.click(screen.getByRole('button', { name: 'Show all' }));
    expect(onOpenAgentMessage).toHaveBeenCalledWith('msg-1');
    expect(screen.getByTestId('agent-message-fade')).toBeInTheDocument();
  });

  it('expands in place where there is no panel to open it in', () => {
    renderedHeight(900);
    renderRow(TALL);
    fireEvent.click(screen.getByRole('button', { name: 'Show all' }));
    expect(screen.queryByTestId('agent-message-fade')).toBeNull();
    expect(screen.queryByRole('button', { name: 'Show all' })).toBeNull();
  });
});
