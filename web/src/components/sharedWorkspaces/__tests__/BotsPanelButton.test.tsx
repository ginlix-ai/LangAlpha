import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ChatBots, MyBotPlace } from '@/hooks/useBotSeats';
import type { Bot, SeatedBot } from '@/types/bots';
import { ChatBotsButton, WorkspaceBotsButton } from '../BotsPanelButton';

const mutate = vi.fn();
let chat: ChatBots;
let mine: { bots: MyBotPlace[]; allowed: boolean; isPending: boolean; isError: boolean };

vi.mock('@/hooks/useBotSeats', () => ({
  useChatBots: () => chat,
  useMyBotPlaces: () => mine,
  usePlaceBot: () => ({ mutate, isPending: false, variables: undefined }),
}));
vi.mock('@/hooks/useBotOwnerFaces', () => ({
  useBotOwnerFaces: () => new Map([['bo', { name: 'Bo Bell', avatarUrl: null }]]),
}));

const seated = (name: string, over: Partial<SeatedBot> = {}): SeatedBot => ({
  bot_id: name.toLowerCase(),
  name,
  handle: name.toLowerCase(),
  owner: { user_id: 'alan', name: 'Alan Archer' },
  mine: true,
  added_at: '2026-12-01T00:00:00Z',
  place: 'workspace',
  chat_count: 0,
  ...over,
});

const bot = (name: string) => ({ bot_id: name.toLowerCase(), name, handle: name.toLowerCase(), seats: [] }) as unknown as Bot;

function chatBots(over: Partial<ChatBots> = {}): ChatBots {
  return {
    access: { read: true, act: true },
    switchOn: true,
    here: [],
    others: [],
    ownCount: 0,
    isPending: false,
    isError: false,
    refetch: vi.fn(),
    ...over,
  };
}

const button = () => screen.queryByTestId('bots-panel-button');

beforeEach(() => {
  mutate.mockReset();
  chat = chatBots();
  mine = { bots: [], allowed: true, isPending: false, isError: false };
});

describe('ChatBotsButton: who sees it', () => {
  it('counts the bots added to the chat, a teammate’s included, and lists those in every chat apart', async () => {
    chat = chatBots({
      here: [seated('Ada'), seated('Kit', { place: 'chats' }), seated('Kai', { mine: false, owner: { user_id: 'bo', name: 'Bo Bell' }, place: 'chats' })],
      ownCount: 2,
    });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    expect(button()).toHaveTextContent('Bots 2');
    await userEvent.click(button()!);
    const added = within(screen.getByRole('list', { name: 'Added to this group chat' }));
    expect(added.getAllByRole('listitem').map((r) => r.textContent)).toEqual([expect.stringContaining('Kit'), expect.stringContaining('Kai')]);
    const every = within(screen.getByRole('list', { name: 'In every group chat in this workspace' }));
    expect(every.getAllByRole('listitem')).toHaveLength(1);
    expect(every.getByText('Ada')).toBeInTheDocument();
  });

  it("draws a teammate's bot with the look its owner set", async () => {
    const look = { kind: 'photo', url: 'https://example.com/kai.png' };
    chat = chatBots({ here: [seated('Kai', { mine: false, owner: { user_id: 'bo', name: 'Bo Bell' }, place: 'chats', avatar: look })] });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    await userEvent.click(button()!);
    const row = screen.getByTestId('bots-panel-row');
    await waitFor(() => expect(within(row).getByTestId('bot-avatar').dataset.look).toBe('photo'));
  });

  it('says none was added where the only bots are those in every chat', async () => {
    chat = chatBots({ here: [seated('Ada')], ownCount: 1 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    expect(button()).toHaveTextContent(/^Bots$/);
    await userEvent.click(button()!);
    expect(screen.getByText('None added yet.')).toBeInTheDocument();
  });

  it('is absent while the workspace keeps members’ bots out', () => {
    chat = chatBots({ switchOn: false, here: [seated('Ada')], ownCount: 1 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    expect(button()).toBeNull();
  });

  it('is absent when there is nothing to see and nothing to add', () => {
    chat = chatBots({ here: [], others: [], ownCount: 0 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    expect(button()).toBeNull();
  });

  it('shows an empty chat to someone who has bots to bring', () => {
    chat = chatBots({ others: [bot('Kit')], ownCount: 1 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    expect(button()).toHaveTextContent(/^Bots$/);
  });

  it('lists the bots, without the field or a menu, for someone who may only read them', async () => {
    chat = chatBots({
      access: { read: true, act: false },
      here: [seated('Ada', { mine: false })],
    });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    await userEvent.click(button()!);
    expect(screen.getByRole('heading', { name: 'Bots in this group chat' })).toBeInTheDocument();
    expect(screen.getByText('Alan Archer\'s bot')).toBeInTheDocument();
    expect(screen.queryByRole('combobox', { name: 'Add a bot' })).toBeNull();
    expect(screen.queryByRole('combobox', { name: 'Where Ada is' })).toBeNull();
  });
});

describe('ChatBotsButton: moves', () => {
  it('takes a whole-workspace bot out of the whole workspace, not this chat alone', async () => {
    chat = chatBots({ here: [seated('Ada', { place: 'workspace' })], ownCount: 1 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    await userEvent.click(button()!);
    await userEvent.selectOptions(screen.getByRole('combobox', { name: 'Where Ada is' }), 'out');
    expect(mutate.mock.calls[0][0]).toEqual({ botId: 'ada', workspaceId: 'w', place: 'out', threadId: null });
  });

  it('takes a bot in single chats out of this chat only', async () => {
    chat = chatBots({ here: [seated('Kit', { place: 'chats', chat_count: 2 })], ownCount: 1 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    await userEvent.click(button()!);
    await userEvent.selectOptions(screen.getByRole('combobox', { name: 'Where Kit is' }), 'out');
    expect(mutate.mock.calls[0][0]).toEqual({ botId: 'kit', workspaceId: 'w', place: 'out', threadId: 't1' });
  });

  it('adds one of the person’s bots to this chat from the field', async () => {
    chat = chatBots({ here: [seated('Ada')], others: [bot('Kit'), bot('Pip')], ownCount: 3 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    await userEvent.click(button()!);
    await userEvent.type(screen.getByRole('combobox', { name: 'Add a bot' }), 'pi');
    // jsdom keeps the modal panel's `pointer-events: none` on what floats over it.
    await userEvent.setup({ pointerEventsCheck: 0 }).click(screen.getByText('Pip'));
    expect(mutate.mock.calls[0][0]).toEqual({ botId: 'pip', workspaceId: 'w', place: 'chat', threadId: 't1' });
  });

  it('says what the server said when a move is refused', async () => {
    mutate.mockImplementation((_move, { onError }) => onError({
      response: { status: 403, data: { detail: { type: 'member_bots_off', message: 'This workspace does not allow members\' bots.' } } },
    }));
    chat = chatBots({ here: [seated('Ada')], others: [bot('Kit')], ownCount: 2 });
    render(<ChatBotsButton workspaceId="w" threadId="t1" />);
    await userEvent.click(button()!);
    await userEvent.type(screen.getByRole('combobox', { name: 'Add a bot' }), 'kit{Enter}');
    expect(await screen.findByRole('alert')).toHaveTextContent('This workspace does not allow members\' bots.');
  });
});

describe('WorkspaceBotsButton', () => {
  const place = (name: string, where: MyBotPlace['place'], chats = 0): MyBotPlace => ({
    bot: bot(name),
    place: where,
    seat: where === 'out' ? null : ({ chats: Array.from({ length: chats }, (_, i) => `t${i}`) } as unknown as MyBotPlace['seat']),
  });

  it('counts only the person’s bots in the workspace', () => {
    mine.bots = [place('Ada', 'workspace'), place('Juno', 'other_chats', 2), place('Kit', 'out')];
    render(<WorkspaceBotsButton workspaceId="w" />);
    expect(button()).toHaveTextContent(/^2$/);
    expect(button()).toHaveAccessibleName('Bots 2');
  });

  it('is absent for someone who may not bring bots here, or has none', () => {
    mine = { bots: [place('Ada', 'workspace')], allowed: false, isPending: false, isError: false };
    const { rerender } = render(<WorkspaceBotsButton workspaceId="w" />);
    expect(button()).toBeNull();
    mine = { bots: [], allowed: true, isPending: false, isError: false };
    rerender(<WorkspaceBotsButton workspaceId="w" />);
    expect(button()).toBeNull();
  });

  it('shows a bot in single chats by their count and moves it to the whole workspace', async () => {
    mine.bots = [place('Juno', 'other_chats', 2), place('Kit', 'out')];
    render(<WorkspaceBotsButton workspaceId="w" />);
    await userEvent.click(button()!);
    expect(screen.getByRole('heading', { name: 'Your bots in this workspace' })).toBeInTheDocument();
    const where = screen.getByRole('combobox', { name: 'Where Juno is' });
    expect(where).toHaveDisplayValue('In 2 group chats');
    await userEvent.selectOptions(where, 'workspace');
    expect(mutate.mock.calls[0][0]).toEqual({ botId: 'juno', workspaceId: 'w', place: 'workspace' });
  });

  it('adds a bot to the whole workspace from the field', async () => {
    mine.bots = [place('Ada', 'workspace'), place('Kit', 'out')];
    render(<WorkspaceBotsButton workspaceId="w" />);
    await userEvent.click(button()!);
    await userEvent.type(screen.getByRole('combobox', { name: 'Add a bot' }), 'kit{Enter}');
    expect(mutate.mock.calls[0][0]).toEqual({ botId: 'kit', workspaceId: 'w', place: 'workspace' });
  });
});
