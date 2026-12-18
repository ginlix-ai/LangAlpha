import type { ReactNode } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { MyBotPlace } from '@/hooks/useBotSeats';
import type { Bot, SeatedBot } from '@/types/bots';
import NewGroupChatDialog from '../NewGroupChatDialog';

const createGroupChat = vi.fn();
const placeAsync = vi.fn();
const toast = vi.fn();
let mine: { bots: MyBotPlace[]; allowed: boolean; isPending: boolean; isError: boolean };

let seated: SeatedBot[];

vi.mock('@/api/groupChats', () => ({ createGroupChat: (...args: unknown[]) => createGroupChat(...args) }));
vi.mock('@/hooks/useBotSeats', () => ({
  useMyBotPlaces: () => mine,
  usePlaceBot: () => ({ mutateAsync: placeAsync }),
  useSeatedBots: () => ({ data: { member_bots: true, bots: seated } }),
}));
vi.mock('@/components/ui/use-toast', () => ({ toast: (...args: unknown[]) => toast(...args) }));

const place = (name: string, where: MyBotPlace['place'] = 'out'): MyBotPlace => ({
  bot: { bot_id: name.toLowerCase(), name, handle: name.toLowerCase(), seats: [] } as unknown as Bot,
  place: where,
  seat: null,
});

function setup() {
  const onCreated = vi.fn();
  const onClose = vi.fn();
  const qc = new QueryClient();
  const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
  render(<NewGroupChatDialog open workspaceId="w1" workspaceName="Desk" onClose={onClose} onCreated={onCreated} />, { wrapper });
  return { onCreated, onClose };
}

const create = () => screen.getByTestId('create-group-chat');

async function pick(user: ReturnType<typeof userEvent.setup>, handle: string) {
  await user.click(screen.getByRole('combobox', { name: /Your bots/ }));
  await user.click(await within(await screen.findByRole('listbox', { hidden: true })).findByText(`@${handle}`));
}

beforeEach(() => {
  createGroupChat.mockReset();
  placeAsync.mockReset();
  toast.mockReset();
  createGroupChat.mockResolvedValue({ thread_id: 'new-1', workspace_id: 'w1', title: 'Earnings week' });
  placeAsync.mockResolvedValue(undefined);
  seated = [];
  mine = { bots: [place('Ada'), place('Kai')], allowed: true, isPending: false, isError: false };
});

describe('NewGroupChatDialog', () => {
  it('keeps Create off until a name is typed', async () => {
    const user = userEvent.setup();
    setup();
    expect(create()).toBeDisabled();
    await user.type(screen.getByTestId('group-chat-name'), '   ');
    expect(create()).toBeDisabled();
    await user.type(screen.getByTestId('group-chat-name'), 'Earnings');
    expect(create()).toBeEnabled();
  });

  it('adds a chip for a bot picked from the @ field', async () => {
    const user = userEvent.setup();
    setup();
    await pick(user, 'ada');
    expect(screen.getByTestId('group-chat-bot-chip')).toHaveTextContent('@ada');
  });

  it('makes the chat with the trimmed name, puts each picked bot in it and opens it', async () => {
    const user = userEvent.setup();
    const { onCreated } = setup();
    await user.type(screen.getByTestId('group-chat-name'), '  Earnings week  ');
    await pick(user, 'ada');
    await pick(user, 'kai');
    await user.click(create());
    await waitFor(() => expect(onCreated).toHaveBeenCalledWith('new-1'));
    expect(createGroupChat).toHaveBeenCalledWith('w1', 'Earnings week');
    expect(placeAsync).toHaveBeenCalledWith({ botId: 'ada', workspaceId: 'w1', place: 'chat', threadId: 'new-1' });
    expect(placeAsync).toHaveBeenCalledWith({ botId: 'kai', workspaceId: 'w1', place: 'chat', threadId: 'new-1' });
    expect(toast).not.toHaveBeenCalled();
  });

  it('still opens the chat and names the bot that could not be put in it', async () => {
    const user = userEvent.setup();
    const { onCreated } = setup();
    placeAsync.mockImplementation(async ({ botId }: { botId: string }) => { if (botId === 'kai') throw new Error('no'); });
    await user.type(screen.getByTestId('group-chat-name'), 'Earnings week');
    await pick(user, 'ada');
    await pick(user, 'kai');
    await user.click(create());
    await waitFor(() => expect(onCreated).toHaveBeenCalledWith('new-1'));
    expect(toast).toHaveBeenCalledTimes(1);
    expect(toast.mock.calls[0][0].title).toContain('Kai');
    expect(toast.mock.calls[0][0].title).not.toContain('Ada');
  });

  it('does not offer a bot already in the whole workspace', async () => {
    const user = userEvent.setup();
    mine = { ...mine, bots: [place('Ada', 'workspace'), place('Kai')] };
    setup();
    await user.click(screen.getByRole('combobox', { name: /Your bots/ }));
    expect(await within(await screen.findByRole('listbox', { hidden: true })).findByText('@kai')).toBeInTheDocument();
    expect(screen.queryByText('@ada')).toBeNull();
  });

  it('names the bots that will be there unpicked, a teammate\'s with its owner', () => {
    const at = (name: string, over: Partial<SeatedBot> = {}): SeatedBot => ({
      bot_id: name, name, handle: name.toLowerCase(), owner: { user_id: 'alan', name: 'Alan Archer' }, mine: true, added_at: '', place: 'workspace', chat_count: 0, ...over,
    });
    seated = [at('Kai', { mine: false, owner: { user_id: 'bo', name: 'Bo Bell' } }), at('Ada'), at('Kit', { place: 'chats' })];
    setup();
    expect(screen.getByTestId('group-chat-bots-already')).toHaveTextContent(
      'Ada and Kai (Bo Bell) are in every group chat in this workspace, so they will be in this one too.');
  });
});
