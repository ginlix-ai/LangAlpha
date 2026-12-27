/**
 * A workspace bot's address on a person's bot settings page: its editors go to
 * its own settings page, and anyone else to their chat with it, made on the
 * way where they have none yet, never to "not found".
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import type { Bot } from '@/types/bots';
import { botsClient, makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import BotSettings from '../BotSettings';

vi.mock('@/api/bots', () => ({ listBots: vi.fn(), listBotThreads: vi.fn() }));
vi.mock('@/api/workspaceBots', () => ({ openWorkspaceBotChat: vi.fn() }));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { name: 'Research' } }) }));
import { listBots } from '@/api/bots';
import { openWorkspaceBotChat } from '@/api/workspaceBots';

const sage = (mayEdit: boolean, threadId: string | null) => makeBot({
  bot_id: 'b-sage', name: 'Sage', handle: 'sage', thread_id: threadId, thread_workspace_id: threadId ? 'ws-acme' : null,
  shared: { workspace_id: 'ws-acme', workspace_name: 'Acme', may_edit: mayEdit },
});

function Where() {
  return <output data-testid="where">{useLocation().pathname}</output>;
}

function renderPage(bot: Bot) {
  vi.mocked(listBots).mockResolvedValue([bot]);
  render(
    <QueryClientProvider client={botsClient({ bots: [bot] })}>
      <MemoryRouter initialEntries={['/chat/bots/b-sage']}>
        <Routes>
          <Route path="/chat/bots/:botId" element={<BotSettings />} />
          <Route path="*" element={<Where />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe("a workspace bot's address on the bot settings page", () => {
  beforeEach(() => vi.clearAllMocks());

  it('sends an editor to its own settings page', async () => {
    renderPage(sage(true, 't-mine'));
    expect(await screen.findByTestId('where')).toHaveTextContent('/chat/workspace-bots/b-sage');
  });

  it('sends anyone else to their chat with it', async () => {
    renderPage(sage(false, 't-mine'));
    expect(await screen.findByTestId('where')).toHaveTextContent('/chat/t/t-mine');
    expect(openWorkspaceBotChat).not.toHaveBeenCalled();
  });

  it('makes that chat on the way for someone who has none yet', async () => {
    vi.mocked(openWorkspaceBotChat).mockResolvedValue({ thread_id: 't-new', workspace_id: 'ws-acme' });
    renderPage(sage(false, null));
    // The list read after the chat is made holds it, as the server's does.
    vi.mocked(listBots).mockImplementation(async () => [
      vi.mocked(openWorkspaceBotChat).mock.calls.length ? sage(false, 't-new') : sage(false, null),
    ]);
    await waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-new'));
    expect(openWorkspaceBotChat).toHaveBeenCalledTimes(1);
    expect(screen.queryByText('Bot not found')).toBeNull();
  });
});
