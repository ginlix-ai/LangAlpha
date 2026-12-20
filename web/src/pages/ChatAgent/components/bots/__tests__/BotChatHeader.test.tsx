/**
 * A bot's chat header on a phone: the name over its handle, with the bot's
 * two actions of its own (settings, sharing) in one menu, so the header holds
 * as many buttons as an ordinary thread's and the name keeps its room.
 */
import { describe, it, expect, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { BotChatTitle, BotHeaderMenu } from '../BotChatHeader';
import { QueryClientProvider } from '@tanstack/react-query';
import { botsClient, makeBot } from './fixtures';

// The share popover's panel stands in for what it shows.
vi.mock('../../ThreadSharePanel', () => ({
  ThreadSharePanel: () => <p>Share panel</p>,
}));

function Where() {
  return <output data-testid="where">{useLocation().pathname}</output>;
}

function renderPhoneHeader() {
  const bot = makeBot({ name: 'Maximilianne', handle: 'maximilianne' });
  return render(
    <QueryClientProvider client={botsClient({ bots: [bot] })}>
      <MemoryRouter initialEntries={['/chat/t/t-bot']}>
        <BotChatTitle threadId={bot.thread_id} running={false} waiting={false} bot={bot} name={bot.name} isMobile onScrollToTop={() => {}} />
        <BotHeaderMenu botId={bot.bot_id} name={bot.name} threadId="t-bot" workspaceId="ws-home" />
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('BotChatTitle and BotHeaderMenu on a phone', () => {
  it('shows the name over the handle, and one button for the bot\'s own actions', () => {
    renderPhoneHeader();
    expect(screen.getByRole('heading', { name: 'Maximilianne' })).toBeInTheDocument();
    expect(screen.getByText('@maximilianne')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Bot settings' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Share conversation' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Options for Maximilianne' })).toBeInTheDocument();
  });

  it('reaches the bot\'s settings and its sharing from that menu', async () => {
    const user = userEvent.setup();
    renderPhoneHeader();
    await user.click(screen.getByRole('button', { name: 'Options for Maximilianne' }));
    await user.click(await screen.findByRole('menuitem', { name: 'Share conversation' }));
    await waitFor(() => expect(screen.getByRole('dialog')).toHaveTextContent('Share panel'));

    await user.keyboard('{Escape}');
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    await user.click(screen.getByRole('button', { name: 'Options for Maximilianne' }));
    await user.click(await screen.findByRole('menuitem', { name: 'Bot settings' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/bots/b1');
  });
});
