/**
 * A bot's chat header on a phone: the name over its handle, with the bot's
 * two actions of its own (settings, sharing) in one menu, so the header holds
 * as many buttons as an ordinary thread's and the name keeps its room. A
 * workspace bot's header says which workspace it lives in, every member goes
 * between their own chat with it and the calls to it there, its settings
 * are for those who may change it, and it is never shared by link.
 */
import { describe, it, expect, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { BotChatTitle, BotHeaderMenu, BotSettingsButton, type BotSide } from '../BotChatHeader';
import type { Bot } from '@/types/bots';
import { QueryClientProvider } from '@tanstack/react-query';
import { botsClient, makeBot } from './fixtures';

// The share popover's panel stands in for what it shows.
vi.mock('../../ThreadSharePanel', () => ({
  ThreadSharePanel: () => <p>Share panel</p>,
}));

function Where() {
  return <output data-testid="where">{useLocation().pathname}</output>;
}

/** `bot` is null where the list does not hold it, since undefined would take the default. */
function renderPhoneHeader(bot: Bot | null = makeBot({ name: 'Maximilianne', handle: 'maximilianne' }), { side, name = bot?.name ?? 'Sage' }: { side?: BotSide; name?: string } = {}) {
  return render(
    <QueryClientProvider client={botsClient({ bots: bot ? [bot] : [] })}>
      <MemoryRouter initialEntries={['/chat/t/t-bot']}>
        <BotChatTitle threadId="t-bot" running={false} waiting={false} bot={bot ?? undefined} name={name} isMobile onScrollToTop={() => {}} side={side} />
        <BotHeaderMenu bot={bot ?? undefined} name={name} threadId="t-bot" workspaceId="ws-home" side={side} />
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

const sage = (mayEdit: boolean) => makeBot({
  bot_id: 'b-sage', name: 'Sage', handle: 'sage',
  shared: { workspace_id: 'ws-research', workspace_name: 'Research', may_edit: mayEdit },
});

function renderDesktopTitle(bot: Bot, { side }: { side?: BotSide } = {}) {
  return render(
    <QueryClientProvider client={botsClient({ bots: [bot] })}>
      <MemoryRouter initialEntries={['/chat/t/t-bot']}>
        <BotChatTitle threadId="t-bot" running={false} waiting={false} bot={bot} name={bot.name} isMobile={false} onScrollToTop={() => {}} side={side} />
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe("a workspace bot's chat header", () => {
  it('says which workspace it lives in beside the handle', () => {
    renderPhoneHeader(sage(false));
    expect(screen.getByTestId('bot-chat-owner')).toHaveTextContent('In Research');
  });

  it('calls a workspace the server has no name for this workspace', () => {
    renderPhoneHeader(makeBot({ name: 'Sage', shared: { workspace_id: 'ws-research', workspace_name: null, may_edit: false } }));
    expect(screen.getByTestId('bot-chat-owner')).toHaveTextContent('In this workspace');
  });

  it('gives someone who may only talk to it the switch, and no settings', async () => {
    const user = userEvent.setup();
    renderPhoneHeader(sage(false));
    await user.click(screen.getByRole('button', { name: 'Options for Sage' }));
    expect(await screen.findByRole('menuitem', { name: 'Calls' })).toBeInTheDocument();
    expect(screen.getByRole('menuitem', { name: 'Your chat' })).toBeInTheDocument();
    expect(screen.queryByRole('menuitem', { name: 'Bot settings' })).toBeNull();
  });

  it('opens the workspace bot settings page for an editor', async () => {
    const user = userEvent.setup();
    renderPhoneHeader(sage(true));
    await user.click(screen.getByRole('button', { name: 'Options for Sage' }));
    await user.click(await screen.findByRole('menuitem', { name: 'Bot settings' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/workspace-bots/b-sage');
  });

  it("names its workspace in the desktop title's menu, with settings for an editor alone", async () => {
    const user = userEvent.setup();
    const { unmount } = renderDesktopTitle(sage(false));
    await user.click(screen.getByRole('button', { name: 'Sage' }));
    expect(await screen.findByTestId('bot-chat-owner')).toHaveTextContent('In Research');
    expect(screen.queryByRole('link', { name: 'Bot settings' })).toBeNull();
    unmount();
    renderDesktopTitle(sage(true));
    await user.click(screen.getByRole('button', { name: 'Sage' }));
    expect(await screen.findByRole('link', { name: 'Bot settings' })).toHaveAttribute('href', '/chat/workspace-bots/b-sage');
  });

  it("gives the desktop's settings button to an editor alone", async () => {
    const user = userEvent.setup();
    const { unmount } = render(
      <MemoryRouter><BotSettingsButton bot={sage(false)} /></MemoryRouter>,
    );
    expect(screen.queryByRole('button', { name: 'Bot settings' })).toBeNull();
    unmount();
    render(
      <MemoryRouter>
        <BotSettingsButton bot={sage(true)} />
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>,
    );
    await user.click(screen.getByRole('button', { name: 'Bot settings' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/workspace-bots/b-sage');
  });

  it('is never shared by link, its editors included', async () => {
    const user = userEvent.setup();
    renderPhoneHeader(sage(true));
    await user.click(screen.getByRole('button', { name: 'Options for Sage' }));
    expect(await screen.findByRole('menuitem', { name: 'Bot settings' })).toBeInTheDocument();
    expect(screen.queryByRole('menuitem', { name: 'Share conversation' })).toBeNull();
  });

  it('switches every member between their own chat and its calls on a phone', async () => {
    const user = userEvent.setup();
    const { unmount } = renderPhoneHeader(sage(false));
    await user.click(screen.getByRole('button', { name: 'Options for Sage' }));
    expect(await screen.findByRole('menuitem', { name: 'Your chat' })).toHaveAttribute('aria-current', 'page');
    await user.click(screen.getByRole('menuitem', { name: 'Calls' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/bots/b-sage/calls');
    unmount();
    renderPhoneHeader(sage(false), { side: 'calls' });
    await user.click(screen.getByRole('button', { name: 'Options for Sage' }));
    expect(await screen.findByRole('menuitem', { name: 'Calls' })).toHaveAttribute('aria-current', 'page');
    await user.click(screen.getByRole('menuitem', { name: 'Your chat' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-bot');
  });

  it("switches from the desktop title's menu too, the open thread marked", async () => {
    const user = userEvent.setup();
    renderDesktopTitle(sage(false), { side: 'calls' });
    await user.click(screen.getByRole('button', { name: 'Sage' }));
    const group = await screen.findByTestId('bot-thread-switch');
    expect(group).toHaveTextContent('Your chat');
    expect(screen.getByTestId('bot-thread-calls')).toHaveAttribute('aria-current', 'page');
    expect(screen.getByTestId('bot-thread-chat')).not.toHaveAttribute('aria-current');
    await user.click(screen.getByTestId('bot-thread-chat'));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-bot');
  });

  it('marks neither side over the work behind a call, and opens either', async () => {
    const user = userEvent.setup();
    renderDesktopTitle(sage(false), { side: 'work' });
    await user.click(screen.getByRole('button', { name: 'Sage' }));
    expect(await screen.findByTestId('bot-thread-calls')).not.toHaveAttribute('aria-current');
    expect(screen.getByTestId('bot-thread-chat')).not.toHaveAttribute('aria-current');
    await user.click(screen.getByTestId('bot-thread-calls'));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/bots/b-sage/calls');
  });

  it("offers no switch for the person's own bot", async () => {
    const user = userEvent.setup();
    renderDesktopTitle(makeBot({ name: 'Ada', handle: 'ada' }));
    await user.click(screen.getByRole('button', { name: 'Ada' }));
    await screen.findByRole('link', { name: 'Bot settings' });
    expect(screen.queryByTestId('bot-thread-switch')).toBeNull();
  });
});

describe('a bot chat whose bot the list does not hold yet', () => {
  it('offers no settings, which may be a workspace bot\'s that the reader may not change', () => {
    renderPhoneHeader(null);
    expect(screen.getByRole('heading', { name: 'Sage' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^Options for/ })).toBeNull();
    render(<MemoryRouter><BotSettingsButton bot={undefined} /></MemoryRouter>);
    expect(screen.queryByRole('button', { name: 'Bot settings' })).toBeNull();
  });
});
