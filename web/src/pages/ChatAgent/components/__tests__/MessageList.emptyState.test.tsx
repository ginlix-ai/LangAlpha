/**
 * An empty chat's prompt to type, and what a host puts in its place (a bot's
 * introduction), in the same centred spot.
 */
import { describe, it, expect, vi } from 'vitest';
import '@testing-library/jest-dom';
import { screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import MessageList from '../MessageList';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));

const PROMPT = 'Start a conversation by typing a message below';

describe('MessageList: an empty chat', () => {
  it('shows the prompt to type', () => {
    renderWithProviders(<MessageList messages={[]} />);
    expect(screen.getByText(PROMPT)).toBeInTheDocument();
  });

  it("shows the host's empty state instead, and only that", () => {
    renderWithProviders(<MessageList messages={[]} emptyState={<p>Meet Ada</p>} />);
    expect(screen.getByText('Meet Ada')).toBeInTheDocument();
    expect(screen.queryByText(PROMPT)).toBeNull();
    expect(screen.getByText('Meet Ada').parentElement).toHaveClass('justify-center', 'min-h-full');
  });

  it('shows neither while the history loads', () => {
    renderWithProviders(<MessageList messages={[]} isLoadingHistory emptyState={<p>Meet Ada</p>} />);
    expect(screen.queryByText('Meet Ada')).toBeNull();
  });
});
