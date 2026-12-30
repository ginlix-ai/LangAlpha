/**
 * The note a workspace bot's chat puts where the computer would be: it says who
 * reads the chat, and gives way to the computer starting while a turn waits
 * on it.
 */
import { describe, expect, it } from 'vitest';
import { render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { SharedBotChatNote } from '../../bots/BotChatHeader';
import { ComposerStatusBar } from '../ComposerStatusBar';

function renderBar(starting: false | 'starting') {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter>
        <ComposerStatusBar
          computer={null}
          starting={starting}
          threadId={null}
          tokenUsage={null}
          running={false}
          note={<SharedBotChatNote workspace="Research" />}
        />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe("a workspace bot's composer note", () => {
  it('says the private chat is the reader\'s alone and runs on their credits', () => {
    renderBar(false);
    expect(screen.getByTestId('shared-bot-chat-note')).toHaveTextContent('Only you see this chat, and it runs on your credits. Files it saves belong to Research, and so does what it learns about the work there.');
  });

  it('gives way to the computer starting', () => {
    renderBar('starting');
    expect(screen.queryByTestId('shared-bot-chat-note')).toBeNull();
    expect(screen.getByRole('status')).toHaveTextContent('Starting workspace');
  });
});
