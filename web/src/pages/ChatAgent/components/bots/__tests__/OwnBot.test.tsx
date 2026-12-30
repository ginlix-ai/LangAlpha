/** A bot's `@handle` in a message its person sent. */
import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { OwnBotChip } from '../OwnBot';

const bot = (handle: string, more = {}) => ({ bot_id: handle, name: handle.toUpperCase(), handle, settings: {}, thread_id: `chat-${handle}`, ...more });
vi.mock('@/hooks/useBots', () => ({
  useOwnBots: () => [bot('sage'), bot('mute', { thread_id: null })],
}));

const draw = (token: string) => render(<MemoryRouter><OwnBotChip token={token} /></MemoryRouter>);

describe('OwnBotChip', () => {
  it("is a link to the bot's chat, by its name", () => {
    draw('@sage');
    expect(screen.getByRole('link', { name: 'SAGE' })).toHaveAttribute('href', '/chat/t/chat-sage');
  });

  it.each(['@nobody', '@mute', '@src/sage.py'])('leaves %s the tinted word it was', (token) => {
    draw(token);
    expect(screen.queryByRole('link')).toBeNull();
    expect(screen.getByText(token)).toHaveClass('draft-token');
  });
});
