import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { ChatInputHandle } from '@/components/ui/chat-input';
import type { QueuedTurn } from '../../../session/queuedTurns';
import { QueuedTray } from '../QueuedTray';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'me' } }) }));

const row = (extra: Partial<QueuedTurn> = {}): QueuedTurn =>
  ({ requestKey: 'k', content: 'then GOOG', carries: [], needsOwnTurn: false, heldAt: 1, ...extra });

function show(queuedTurns: QueuedTurn[], isLoading = true) {
  const chat = {
    queuedTurns, isLoading,
    sendQueuedNow: vi.fn().mockResolvedValue(undefined),
    editQueued: vi.fn().mockResolvedValue(undefined),
    cancelQueued: vi.fn().mockResolvedValue(undefined),
  };
  const focus = vi.fn();
  renderWithProviders(<QueuedTray chat={chat} composer={{ current: { focus } as unknown as ChatInputHandle }} />);
  return { chat, focus };
}

const actions = () => screen.queryAllByRole('button').map((b) => b.getAttribute('aria-label'));

describe('QueuedTray', () => {
  it('draws nothing with nothing queued', () => {
    show([]);
    expect(screen.queryByTestId('queued-tray')).toBeNull();
  });

  it('offers each message its three actions, by its key', async () => {
    const { chat, focus } = show([row()]);
    expect(actions()).toEqual(['Send now', 'Edit', 'Cancel']);
    fireEvent.click(screen.getByRole('button', { name: 'Edit' }));
    expect(chat.editQueued).toHaveBeenCalledWith('k');
    await waitFor(() => expect(focus).toHaveBeenCalled());
  });

  it('has no Send now for one a running turn cannot take', () => {
    show([row({ needsOwnTurn: true, carries: ['q3.csv'] })]);
    expect(actions()).toEqual(['Edit', 'Cancel']);
    expect(screen.getByText('q3.csv')).toBeInTheDocument();
  });

  it('says which one could not be sent', () => {
    show([row({ refused: true })], false);
    expect(screen.getByText("Couldn't send")).toBeInTheDocument();
    expect(screen.getByRole('status')).toHaveTextContent("A queued message couldn't be sent");
    expect(actions()).toEqual(['Edit', 'Cancel']);
  });

  it('has no Send now once no turn runs', () => {
    show([row()], false);
    expect(actions()).toEqual(['Edit', 'Cancel']);
  });

  it('acts on nothing the server has yet to take', () => {
    const { chat } = show([row({ heldAt: null })]);
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(chat.cancelQueued).not.toHaveBeenCalled();
  });

  it('names who queued another person\'s message, and leaves it to them', () => {
    show([row({ sender: { userId: 'ana', name: 'Ana' } })]);
    expect(screen.getByText('Ana')).toBeInTheDocument();
    expect(actions()).toEqual([]);
  });
});
