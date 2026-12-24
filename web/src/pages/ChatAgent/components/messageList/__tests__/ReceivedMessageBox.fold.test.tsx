/**
 * A received agent message starts folded to its caption. The caption opens
 * and folds it in place, as a quote; Open, under the quote, goes to the
 * sender's thread. A share keeps the caption alone.
 */
import { describe, it, expect, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';
import { ReportRow } from '../ReportRow';
import type { MessageProvenance } from '@/types/chat';

const openThread = vi.fn();
vi.mock('../../../hooks/useOpenLinkedThread', () => ({ useOpenLinkedThread: () => openThread }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

const message = (text: string | null): Extract<MessageProvenance, { kind: 'agent_message' }> => ({
  kind: 'agent_message',
  threadId: 't-2',
  workspaceId: 'ws-1',
  workspaceName: 'Research',
  senderKind: 'workspace',
  senderName: null,
  messageId: 'msg-1',
  text,
});

const renderRow = (text: string | null, readOnly = false) =>
  renderWithProviders(<ReportRow id="row-1" provenance={message(text)} readOnly={readOnly} />);

describe('a received agent message', () => {
  it('starts folded to its caption', () => {
    renderRow('The spread widened.');
    const caption = screen.getByRole('button', { name: 'Research sent a message' });
    expect(caption).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByTestId('agent-message-text')).toBeNull();
    expect(screen.queryByText('The spread widened.')).toBeNull();
  });

  it('opens and folds from its caption, the text whole with nothing cut', () => {
    const long = Array.from({ length: 40 }, (_, i) => `Line ${i} of the findings.`).join('\n\n');
    renderRow(long);
    const caption = screen.getByRole('button', { name: 'Research sent a message' });
    fireEvent.click(caption);
    expect(caption).toHaveAttribute('aria-expanded', 'true');
    const body = screen.getByTestId('agent-message-text');
    expect(caption).toHaveAttribute('aria-controls', body.id);
    expect(body).toHaveTextContent('Line 39 of the findings.');
    expect(screen.queryByRole('button', { name: 'Show all' })).toBeNull();
    fireEvent.click(caption);
    expect(caption).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByTestId('agent-message-text')).toBeNull();
  });

  it('opens from the keyboard', async () => {
    const user = userEvent.setup();
    renderRow('The spread widened.');
    const caption = screen.getByRole('button', { name: 'Research sent a message' });
    caption.focus();
    await user.keyboard('{Enter}');
    expect(screen.getByTestId('agent-message-text')).toHaveTextContent('The spread widened.');
    await user.keyboard(' ');
    expect(screen.queryByTestId('agent-message-text')).toBeNull();
  });

  it('offers the sender\'s thread under the message once it is open, not on the caption', () => {
    openThread.mockClear();
    renderRow('The spread widened.');
    expect(screen.queryByRole('button', { name: 'Open the conversation' })).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Research sent a message' }));
    fireEvent.click(screen.getByRole('button', { name: 'Open the conversation' }));
    expect(openThread).toHaveBeenCalledWith('t-2', 'ws-1');
  });

  it('is a caption alone in a share, with nothing to open', () => {
    renderRow(null, true);
    expect(screen.getByText('Research sent a message')).toBeInTheDocument();
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('leads to the sender\'s thread from its caption when it was saved without its text', () => {
    openThread.mockClear();
    renderRow(null);
    fireEvent.click(screen.getByRole('button', { name: 'Research sent a message' }));
    expect(openThread).toHaveBeenCalledWith('t-2', 'ws-1');
  });
});
