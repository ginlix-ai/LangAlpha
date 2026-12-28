import { describe, expect, it } from 'vitest';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import type { Bot, SeatedBot, ThreadPost } from '@/types/bots';
import { BotMentionList } from '@/components/ui/chat-input.botMentionList';
import { mentionBotMenu, type MentionBot } from '@/components/ui/chat-input.botMentions';
import { SharedThreadContext } from '../../messageList/SharedThreadContext';
import type { SharedThreadView } from '../../../session/sharedThread';
import { ThreadPostRow } from '../ThreadPostRow';
import { BotCardBody } from '../BotCard';
import { chatBotDirectory, ChatBotsContext, type BotRef } from '../chatBots';

const ALAN = { user_id: 'u-alan', name: 'Alan Archer' };
const BO = { user_id: 'u-bo', name: 'Bo Bell' };

const view = (me: string, emails: Record<string, string | null> = { 'u-alan': 'alan@example.com', 'u-bo': 'bo@example.com' }): SharedThreadView => ({
  me: { userId: me, name: null },
  avatars: {},
  names: { 'u-alan': ALAN.name, 'u-bo': BO.name },
  emails,
  lastOthersTurn: -1,
  ownTurns: new Set(),
});
const seated = (bot_id: string, name: string, handle: string, owner: typeof ALAN, me: string, place: SeatedBot['place'] = 'chats'): SeatedBot => ({
  bot_id, name, handle, owner, mine: owner.user_id === me, added_at: '', place, chat_count: 1,
});
const call = (owner: typeof ALAN, bot_id: string, name = 'Ada', handle = 'ada'): ThreadPost => ({
  post_id: `m-${bot_id}`, thread_id: 't1', text: 'redo the comps', created_at: '',
  author: { kind: 'member', user_id: owner.user_id, name: owner.name },
  to_bots: [{ bot_id, name, handle, owner }],
});
const answer = (owner: typeof ALAN, bot_id: string | null, name = 'Ada', handle = 'ada'): ThreadPost => ({
  post_id: `r-${bot_id}-${handle}`, thread_id: 't1', text: 'Done.', created_at: '', to_bots: [],
  author: { kind: 'bot', user_id: owner.user_id, name, bot_id, bot_name: name, bot_handle: handle, owner_name: owner.name },
});
const own = (bot_id: string, name = 'Ada', handle = 'ada') => ({ bot_id, name, handle, thread_id: `c-${bot_id}` }) as Bot;

/** Alan's Ada (a-ada) and Bo's Ada (b-ada) both in the chat. */
function chat(me: string, over: { seated?: SeatedBot[]; mine?: Bot[]; posts?: ThreadPost[]; emails?: Record<string, string | null> } = {}) {
  const seatedBots = over.seated ?? [seated('a-ada', 'Ada', 'ada', ALAN, me, 'workspace'), seated('b-ada', 'Ada', 'ada', BO, me)];
  const dir = chatBotDirectory({ seated: seatedBots, seatedRead: true, posts: over.posts ?? [], mine: over.mine ?? null, meId: me });
  const client = new QueryClient();
  return ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <SharedThreadContext.Provider value={view(me, over.emails)}>
          <ChatBotsContext value={dir}>{children}</ChatBotsContext>
        </SharedThreadContext.Provider>
      </MemoryRouter>
    </QueryClientProvider>
  );
}

describe('two people’s bots of one name in one chat', () => {
  it("follows the other person's handle with its owner and tints the viewer's own in the accent", () => {
    render(<><ThreadPostRow post={call(ALAN, 'a-ada')} /><ThreadPostRow post={call(BO, 'b-ada')} /></>, { wrapper: chat('u-alan') });
    const chips = screen.getAllByTestId('post-called-bot');
    expect(chips.map((b) => b.textContent)).toEqual(['@ada', '@ada']);
    expect(chips.map((b) => b.dataset.mine ?? null)).toEqual(['true', null]);
    expect(chips[0]).toHaveAccessibleName('@ada, Your bot');
    expect(screen.getAllByTestId('post-called-owner').map((b) => b.textContent)).toEqual(["Bo's"]);
  });

  it('adds nothing where no other bot shares the name or handle', () => {
    const Wrapper = chat('u-alan', { seated: [seated('a-ada', 'Ada', 'ada', ALAN, 'u-alan'), seated('b-kai', 'Kai', 'kai', BO, 'u-alan')] });
    render(<ThreadPostRow post={call(BO, 'b-kai', 'Kai', 'kai')} awaiting={{ state: 'sent', bots: ['b-kai'] }} />, { wrapper: Wrapper });
    expect(screen.queryByTestId('post-called-owner')).toBeNull();
    expect(screen.getByTestId('post-sent-to').textContent).toBe('Sent to Kai');
  });

  it("says whose bot a call went to while it waits", () => {
    const { unmount } = render(<ThreadPostRow post={call(BO, 'b-ada')} awaiting={{ state: 'sent', bots: ['b-ada'] }} />, { wrapper: chat('u-alan') });
    expect(screen.getByTestId('post-sent-to').textContent).toBe("Sent to Bo Bell's Ada");
    unmount();
    render(<ThreadPostRow post={call(BO, 'b-ada')} awaiting={{ state: 'sent', bots: ['b-ada'] }} />, { wrapper: chat('u-bo') });
    expect(screen.getByTestId('post-sent-to').textContent).toBe('Sent to Ada');
  });

  it("names the other person's answer by its owner, and badges only that one, for each viewer", () => {
    const both = <><ThreadPostRow post={answer(ALAN, 'a-ada')} /><ThreadPostRow post={answer(BO, 'b-ada')} /></>;
    const { unmount } = render(both, { wrapper: chat('u-alan') });
    expect(screen.getAllByTestId('bot-post-owner').map((e) => e.textContent)).toEqual(["Bo Bell's bot"]);
    expect(screen.getAllByTestId('bot-owner-badge')).toHaveLength(1);
    expect(screen.getAllByTestId('bot-post-header').map((e) => e.getAttribute('aria-label'))).toEqual(['Ada, Your bot', "Ada, Bo Bell's bot"]);
    unmount();
    render(both, { wrapper: chat('u-bo') });
    expect(screen.getAllByTestId('bot-post-owner').map((e) => e.textContent)).toEqual(["Alan Archer's bot"]);
    expect(screen.getAllByTestId('bot-post-name').map((e) => e.dataset.mine ?? null)).toEqual([null, 'true']);
  });

  it("draws another person's bot with the look its owner set, as its owner sees it", async () => {
    const look = { kind: 'photo', url: 'https://example.com/bo-ada.png' };
    const post = answer(BO, 'b-ada');
    const drawn = { ...post, author: { ...post.author, bot_avatar: look } };
    const looks = () => screen.getAllByTestId('bot-avatar').map((e) => e.dataset.look);
    const { unmount } = render(<ThreadPostRow post={drawn} />, { wrapper: chat('u-alan', { seated: [{ ...seated('b-ada', 'Ada', 'ada', BO, 'u-alan'), avatar: look }] }) });
    await waitFor(() => expect(looks()).toEqual(['photo']));
    unmount();
    // Taken out of the chat since: the post's own look still draws it.
    render(<ThreadPostRow post={drawn} />, { wrapper: chat('u-alan', { seated: [] }) });
    await waitFor(() => expect(looks()).toEqual(['photo']));
  });

  it('adds the handle to the byline only where one owner has two bots of that name here', () => {
    const twins = [seated('a-ada', 'Ada', 'ada', ALAN, 'u-bo'), seated('a-ada2', 'Ada', 'ada2', ALAN, 'u-bo'), seated('b-ada', 'Ada', 'ada', BO, 'u-bo')];
    render(<><ThreadPostRow post={answer(ALAN, 'a-ada2', 'Ada', 'ada2')} /><ThreadPostRow post={answer(BO, 'b-ada')} /></>, { wrapper: chat('u-bo', { seated: twins }) });
    expect(screen.getAllByTestId('bot-post-handle').map((e) => e.textContent)).toEqual(['@ada2']);
    expect(screen.getAllByTestId('bot-post-header')[0]).toHaveAccessibleName("Ada, @ada2, Alan Archer's bot");
  });
});

const ref = (botId: string | null, owner: typeof ALAN, name = 'Ada', handle = 'ada'): BotRef => ({
  botId, name, handle, owner: { userId: owner.user_id, name: owner.name },
});
const card = (bot: BotRef, me: string, over: Parameters<typeof chat>[1] = {}) => {
  render(<BotCardBody bot={bot} />, { wrapper: chat(me, over) });
  return within(screen.getByTestId('bot-card'));
};

describe('the bot card', () => {
  it("names another person's bot, its owner with their email, who can call it and where it is", () => {
    const c = card(ref('b-ada', BO), 'u-alan');
    expect(c.getByTestId('bot-card-name').textContent).toBe('Ada');
    expect(c.getByText('@ada')).toBeTruthy();
    expect(c.getByTestId('bot-card-owner').textContent).toContain('Bo Bell');
    expect(c.getByTestId('bot-card-email').textContent).toBe('bo@example.com');
    expect(c.getByTestId('bot-card-callers').textContent).toBe('Only Bo Bell can call it');
    expect(c.getByTestId('bot-card-where').textContent).toBe('In this group chat');
    expect(c.queryByTestId('bot-card-open-chat')).toBeNull();
  });

  it('says its owner lets others call it, where they do', () => {
    const c = card(ref('b-ada', BO), 'u-alan', { seated: [{ ...seated('b-ada', 'Ada', 'ada', BO, 'u-alan'), callable: true }] });
    expect(c.getByTestId('bot-card-callers').textContent).toBe('Bo Bell lets others here call it');
  });

  it("keeps the viewer's own bot to its name, handle and a link to its chat", () => {
    const c = card(ref('a-ada', ALAN), 'u-alan', { mine: [own('a-ada')] });
    expect(c.getByTestId('bot-card-name').textContent).toBe('Ada');
    expect(c.getByText('@ada')).toBeTruthy();
    expect(c.getByTestId('bot-card-open-chat').getAttribute('href')).toBe('/chat/t/c-a-ada');
    for (const id of ['bot-card-owner', 'bot-card-email', 'bot-card-callers', 'bot-card-where']) expect(c.queryByTestId(id)).toBeNull();
  });

  it("says another person's bot is no longer here, and still opens your own", () => {
    const none = { seated: [] };
    const theirs = card(ref('b-ada', BO), 'u-alan', none);
    expect(theirs.getByTestId('bot-card-where').textContent).toBe('No longer in this group chat');
    expect(theirs.queryByTestId('bot-card-callers')).toBeNull();
    document.body.innerHTML = '';
    const c = card(ref('a-ada', ALAN), 'u-alan', { ...none, mine: [own('a-ada')] });
    expect(c.queryByTestId('bot-card-where')).toBeNull();
    expect(c.getByTestId('bot-card-open-chat')).toBeTruthy();
  });

  it('says plainly that a deleted bot was deleted, with no link and no callers', () => {
    const c = card(ref(null, ALAN), 'u-alan', { mine: [] });
    expect(c.getByTestId('bot-card-where').textContent).toBe('This bot was deleted');
    expect(c.queryByTestId('bot-card-callers')).toBeNull();
    expect(c.queryByTestId('bot-card-open-chat')).toBeNull();
    document.body.innerHTML = '';
    const gone = card(ref('a-ada', ALAN), 'u-alan', { seated: [], mine: [] });
    expect(gone.getByTestId('bot-card-where').textContent).toBe('This bot was deleted');
    expect(gone.queryByTestId('bot-card-open-chat')).toBeNull();
  });

  it("draws another person's bot with the look the chat's list gives it", async () => {
    const look = { kind: 'photo', url: 'https://example.com/bo-ada.png' };
    const c = card(ref('b-ada', BO), 'u-alan', { seated: [{ ...seated('b-ada', 'Ada', 'ada', BO, 'u-alan'), avatar: look }] });
    await waitFor(() => expect(c.getByTestId('bot-avatar').dataset.look).toBe('photo'));
  });

  it('gives a renamed bot its name now', () => {
    const c = card(ref('b-ada', BO, 'Ada'), 'u-alan', { seated: [seated('b-ada', 'Augusta', 'ada', BO, 'u-alan')] });
    expect(c.getByTestId('bot-card-name').textContent).toBe('Augusta');
  });

  it('tells two owners of one name apart by email, and leaves out an email the workspace does not give', () => {
    const c = card(ref('b-ada', BO), 'u-alan', { emails: { 'u-bo': null } });
    expect(c.queryByTestId('bot-card-email')).toBeNull();
  });

  it('opens on a tap, however early in the page, and a second tap on it closes it', async () => {
    const clock = vi.spyOn(performance, 'now').mockReturnValue(100);
    render(<ThreadPostRow post={answer(BO, 'b-ada')} />, { wrapper: chat('u-alan') });
    const trigger = screen.getByTestId('bot-post-header');
    await act(async () => {
      fireEvent.pointerDown(trigger, { pointerType: 'touch' });
      fireEvent.click(trigger);
    });
    expect(screen.getByTestId('bot-card')).toBeTruthy();
    await act(async () => {
      fireEvent.pointerDown(trigger, { pointerType: 'touch' });
      fireEvent.click(trigger);
    });
    expect(screen.queryByTestId('bot-card')).toBeNull();
    clock.mockRestore();
  });
});

describe('the @ menu with two Adas', () => {
  const ada = (owner: typeof ALAN, mine: boolean, bot_id: string): MentionBot => ({
    bot_id, name: 'Ada', handle: 'ada', ownerName: owner.name, owner: { name: owner.name, avatarUrl: null }, mine, yours: mine,
  });

  it("draws the person's own with no badge, badges the teammate's with its owner, dimmed and not pickable", () => {
    const menu = mentionBotMenu([ada(BO, false, 'b-ada'), ada(ALAN, true, 'a-ada')], 'ad', []);
    render(<BotMentionList listRef={null} menu={menu} activeIndex={0} onSelect={() => {}} onHover={() => {}} />);
    const rows = screen.getAllByRole('group')[0].querySelectorAll('[data-slot=menu-item]');
    expect(rows).toHaveLength(2);
    expect(rows[0].getAttribute('aria-disabled')).toBeNull();
    expect(rows[1].getAttribute('aria-disabled')).toBe('true');
    expect(rows[1].className).toContain('is-blocked');
    expect(rows[1].textContent).toContain("Its owner hasn't let others call it");
    expect(rows[0].querySelector('[data-testid=bot-owner-badge]')).toBeNull();
    expect(rows[0].textContent).toContain('Your bot');
    expect(rows[1].querySelector('[data-testid=bot-owner-badge]')).toBeTruthy();
    expect(rows[1].textContent).not.toContain('Your bot');
  });

  it('says the organization closes the teammate\'s bot where its rule does', () => {
    const menu = mentionBotMenu([{ ...ada(BO, false, 'b-ada'), deniedBy: 'organization' }], 'ad', []);
    render(<BotMentionList listRef={null} menu={menu} activeIndex={0} onSelect={() => {}} onHover={() => {}} />);
    expect(screen.getByTestId('bot-mention-note').textContent).toBe('Blocked by your organization');
  });
});

describe('a renamed bot with no saved look', () => {
  const body = (el: ParentNode) => el.querySelector('[data-part="body"]')?.getAttribute('d');

  it('draws its comment face from its current name, as its card does', async () => {
    const { BotCommentFace } = await import('../BotRow');
    const { BotAvatar } = await import('../../bots/BotAvatarView');
    // Posted as "Ada", renamed since to "Wren"; no look saved.
    const ref: BotRef = { botId: 'a-ada', name: 'Ada', handle: 'ada', owner: { userId: ALAN.user_id, name: ALAN.name } };
    const { container } = render(<BotCommentFace bot={ref} size={24} />, {
      wrapper: chat('u-alan', { seated: [], mine: [{ ...own('a-ada', 'Wren', 'wren') }] }),
    });
    await screen.findByTestId('bot-character');
    const now = render(<BotAvatar name="Wren" size={24} />).container;
    const then = render(<BotAvatar name="Ada" size={24} />).container;
    expect(body(now)).not.toBe(body(then));
    expect(body(container)).toBe(body(now));
  });
});
