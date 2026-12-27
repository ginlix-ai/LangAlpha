/**
 * A workspace's bot in a group chat: named by its workspace wherever the
 * chat names a bot ("Acme's bot"), never by the account that holds it, and
 * its card says which workspace it lives in, whose credits a call spends and
 * whose memory it works with. Before a call, its menu row says where it
 * lives, or why this chat cannot call it. The card opens the viewer's own chat with it,
 * making one where they have none yet.
 */
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { openWorkspaceBotChat } from '@/api/workspaceBots';
import type { ReactNode } from 'react';
import type { SeatedBot, ThreadPost } from '@/types/bots';
import { BotMentionList } from '@/components/ui/chat-input.botMentionList';
import { mentionBotMenu, type MentionBot } from '@/components/ui/chat-input.botMentions';
import { SharedThreadContext } from '../../messageList/SharedThreadContext';
import type { SharedThreadView } from '../../../session/sharedThread';
import { GoesToLine } from '../../groupChats/GoesToLine';
import { CommentRow, ThreadPostRow } from '../ThreadPostRow';
import { BotCardBody } from '../BotCard';
import { authorRef, calledRefs, chatBotDirectory, ChatBotsContext, type BotRef } from '../chatBots';

vi.mock('@/api/workspaceBots', () => ({ openWorkspaceBotChat: vi.fn() }));

function Where() {
  return <output data-testid="where">{useLocation().pathname}</output>;
}

const ANA = { user_id: 'u-ana', name: 'Ana Abbot' };
const BO = { user_id: 'u-bo', name: 'Bo Bell' };
/** The accounts that hold the workspace bots: nobody in the chat. */
const ACME = { user_id: 'h-acme', name: 'Acme' };
const DESK = { user_id: 'h-desk', name: 'Desk' };

const view: SharedThreadView = {
  me: { userId: ANA.user_id, name: null },
  avatars: {},
  names: { [ANA.user_id]: ANA.name, [BO.user_id]: BO.name },
  emails: {},
  lastOthersTurn: -1,
  ownTurns: new Set(),
};

const sage: SeatedBot = {
  bot_id: 'b-sage', name: 'Sage', handle: 'sage', owner: ACME, kind: 'workspace', home_workspace: { workspace_id: 'ws-acme', name: 'Acme' }, mine: false, callable: true,
  added_at: '', place: 'workspace', chat_count: 0,
};
const ledger: SeatedBot = {
  bot_id: 'b-ledger', name: 'Ledger', handle: 'ledger', owner: DESK, kind: 'workspace', home_workspace: { workspace_id: 'ws-desk', name: 'Desk' },
  mine: false, callable: true, added_at: '', place: 'workspace', chat_count: 0,
};
const kit: SeatedBot = {
  bot_id: 'b-kit', name: 'Kit', handle: 'kit', owner: BO, mine: false, callable: true, added_at: '', place: 'chats', chat_count: 1,
};

function chat({ children }: { children: ReactNode }) {
  const dir = chatBotDirectory({ seated: [sage, ledger, kit], seatedRead: true, posts: [], mine: [], meId: ANA.user_id });
  return (
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter>
        <SharedThreadContext.Provider value={view}>
          <ChatBotsContext value={dir}>{children}</ChatBotsContext>
        </SharedThreadContext.Provider>
      </MemoryRouter>
    </QueryClientProvider>
  );
}

const sageAnswer: ThreadPost = {
  post_id: 'r1', thread_id: 't1', text: 'Done.', created_at: '', to_bots: [],
  author: { kind: 'bot', user_id: ACME.user_id, name: 'Sage', bot_id: 'b-sage', bot_name: 'Sage', bot_handle: 'sage', owner_name: 'Acme', owner_kind: 'workspace', home_workspace: { workspace_id: 'ws-acme', name: 'Acme' } },
};
const anaCalls: ThreadPost = {
  post_id: 'p1', thread_id: 't1', text: 'close the month', created_at: '',
  author: { kind: 'member', user_id: ANA.user_id, name: ANA.name },
  to_bots: [{ bot_id: 'b-ledger', name: 'Ledger', handle: 'ledger', owner: { user_id: DESK.user_id, name: 'Desk', kind: 'workspace', home_workspace: { workspace_id: 'ws-desk', name: 'Desk' } } }],
};

const mention = (bot: SeatedBot, over: Partial<MentionBot> = {}): MentionBot => ({
  bot_id: bot.bot_id, name: bot.name, handle: bot.handle, ownerName: bot.owner.name, owner: { name: bot.owner.name, avatarUrl: null },
  mine: true, yours: false, ...(bot.kind ? { kind: bot.kind } : {}), ...over,
});

describe('a workspace bot in the @ menu', () => {
  it("says which workspace it lives in, and says nothing of a teammate's", () => {
    const menu = mentionBotMenu([mention(sage), mention(ledger), mention(kit)], '', []);
    render(<BotMentionList listRef={null} menu={menu} activeIndex={0} onSelect={() => {}} onHover={() => {}} />);
    const rows = [...screen.getAllByRole('group')[0].querySelectorAll('[data-slot=menu-item]')];
    const note = (name: string) => rows.find((r) => r.textContent?.includes(name))?.querySelector('[data-testid=bot-mention-note]')?.textContent ?? null;
    expect(note('Sage')).toBe('In Acme');
    expect(note('Ledger')).toBe('In Desk');
    expect(note('Kit')).toBeNull();
    // Callable, so pickable.
    expect(rows.every((r) => r.getAttribute('aria-disabled') === null)).toBe(true);
  });

  it('gives way to why it cannot be picked', () => {
    const menu = { here: [{ bot: mention(sage), blocked: 'callsFull' as const }], others: [], moreOf: null };
    render(<BotMentionList listRef={null} menu={menu} activeIndex={0} onSelect={() => {}} onHover={() => {}} />);
    expect(screen.getByTestId('bot-mention-note').textContent).toBe('Up to 5 bots per message');
  });
});

describe('where a comment goes, to a workspace bot', () => {
  it("names it by its workspace, and a teammate's by its owner", () => {
    render(<GoesToLine id="g" answersTo={mention(sage)} toBots={[mention(sage), mention(kit, { ownerName: 'Bo' })]} called onToggle={() => {}} />);
    expect(screen.getByTestId('comment-goes-to').textContent).toBe("Goes to Sage (Acme) and Kit (Bo)");
  });
});

describe('a workspace bot in the chat', () => {
  it("names its answer as the workspace's bot", () => {
    render(<ThreadPostRow post={sageAnswer} />, { wrapper: chat });
    expect(screen.getByTestId('bot-post-owner').textContent).toBe("Acme's bot");
    expect(screen.getByTestId('bot-post-header')).toHaveAccessibleName("Sage, Acme's bot");
  });

  it('carries whose kind of bot it is from the post and the call', () => {
    expect(authorRef(sageAnswer)?.owner).toEqual({ userId: ACME.user_id, name: 'Acme', kind: 'workspace' });
    expect(calledRefs(anaCalls)[0].owner).toEqual({ userId: DESK.user_id, name: 'Desk', kind: 'workspace' });
  });
});

const card = (bot: BotRef) => {
  render(<BotCardBody bot={bot} />, { wrapper: chat });
  return within(screen.getByTestId('bot-card'));
};

describe("a workspace bot's card", () => {
  it('says in one line where it lives, whose credits a call spends and whose memory it works with, then where it is', () => {
    const c = card(authorRef(sageAnswer)!);
    expect(c.getByTestId('bot-card-shared').textContent).toBe(
      "Lives in Acme. Calls run on the caller's credits, and it works with Acme's memory.",
    );
    expect(c.getByTestId('bot-card-where').textContent).toBe('In every group chat');
    // No person behind it to show, and no owner who lets others call it.
    expect(c.queryByTestId('bot-card-owner')).toBeNull();
    expect(c.queryByTestId('bot-card-callers')).toBeNull();
    expect(c.queryByTestId('bot-card-open-chat')).toBeNull();
  });

  const forAna = (threadId: string | null) => chatBotDirectory({
    seated: [sage], seatedRead: true, posts: [], meId: ANA.user_id,
    mine: [{
      bot_id: 'b-sage', name: 'Sage', handle: 'sage', description: '', reach: 'all', workspace_id: null, settings: {},
      thread_id: threadId, thread_workspace_id: threadId ? 'ws-acme' : null, conversation: null, created_at: '', updated_at: '',
      shared: { workspace_id: 'ws-acme', workspace_name: 'Acme', may_edit: false },
    }],
  });
  const cardFor = (dir: ReturnType<typeof forAna>) => render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter>
        <SharedThreadContext.Provider value={view}>
          <ChatBotsContext value={dir}><BotCardBody bot={authorRef(sageAnswer)!} /></ChatBotsContext>
        </SharedThreadContext.Provider>
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );

  it("opens the viewer's own chat with it, for a viewer it is for, whose bots list holds it", () => {
    cardFor(forAna('t-sage'));
    expect(screen.getByTestId('bot-card-open-chat').getAttribute('href')).toBe('/chat/t/t-sage');
  });

  it('makes that chat on the way, for a viewer who has none yet', async () => {
    vi.mocked(openWorkspaceBotChat).mockResolvedValue({ thread_id: 't-new', workspace_id: 'ws-acme' });
    cardFor(forAna(null));
    fireEvent.click(screen.getByTestId('bot-card-open-chat'));
    await waitFor(() => expect(screen.getByTestId('where').textContent).toBe('/chat/t/t-new'));
    expect(openWorkspaceBotChat).toHaveBeenCalledWith('b-sage');
  });

  it("names another workspace's bot by its workspace", () => {
    const c = card(calledRefs(anaCalls)[0]);
    expect(c.getByTestId('bot-card-shared').textContent).toMatch(/^Lives in Desk\. /);
  });

  it('knows it as a workspace bot from the chat\'s list, where a ref an older post gave does not say', () => {
    const c = card({ botId: 'b-sage', name: 'Sage', handle: 'sage', owner: { userId: ACME.user_id, name: 'Acme' } });
    expect(c.getByTestId('bot-card-shared')).toBeTruthy();
  });

  it("says only that workspace's people can call a workspace bot the viewer's list leaves out", () => {
    const c = card({ botId: 'b-tally', name: 'Tally', handle: 'tally', owner: { userId: 'h-ops', name: 'Ops', kind: 'workspace' } });
    expect(c.getByTestId('bot-card-shared').textContent).toMatch(/^Lives in Ops\. /);
    expect(c.getByTestId('bot-card-where').textContent).toBe('Only people in Ops can call it');
  });

  const unavailableCard = (reason: SeatedBot['unavailable']) => {
    const dir = chatBotDirectory({
      seated: [{ ...sage, callable: false, unavailable: reason }], seatedRead: true, posts: [], mine: [], meId: ANA.user_id,
    });
    render(
      <QueryClientProvider client={new QueryClient()}>
        <MemoryRouter>
          <ChatBotsContext value={dir}><BotCardBody bot={authorRef(sageAnswer)!} /></ChatBotsContext>
        </MemoryRouter>
      </QueryClientProvider>,
    );
    return within(screen.getByTestId('bot-card'));
  };

  it.each([
    ['kept_inside', 'Acme keeps its work inside.'],
    ['outside_calls_off', 'Lives in Acme. Call it there.'],
    ['members_bots_off', "Members' bots are off here."],
    ['not_for_you', 'Only people in Acme can call it.'],
    [null, 'Lives in Acme. Call it there.'],
  ] as const)('says why this chat cannot call it (%s), and not where it is', (reason, words) => {
    const c = unavailableCard(reason);
    expect(c.getByTestId('bot-card-unavailable').textContent).toBe(words);
    expect(c.queryByTestId('bot-card-where')).toBeNull();
  });

  it("keeps a teammate's card as it was", () => {
    const c = card({ botId: 'b-kit', name: 'Kit', handle: 'kit', owner: { userId: BO.user_id, name: BO.name } });
    expect(c.queryByTestId('bot-card-shared')).toBeNull();
    expect(c.getByTestId('bot-card-callers').textContent).toBe('Bo Bell lets others here call it');
  });
});

describe('a refused call to a workspace bot', () => {
  const refused = {
    post_id: 'p1', answered_in: 'p0', bot: anaCalls.to_bots[0], state: 'refused' as const, since: '',
    refusal: { type: 'insufficient_credits', message: 'You are out of credits.' },
  };

  it('says why under its caller\'s comment, and not that it went or went unanswered', () => {
    render(<CommentRow post={{ ...anaCalls, parent_id: 'p0' }} awaiting={{ state: 'unanswered', bots: [], refused: [refused] }} />, { wrapper: chat });
    expect(screen.getByTestId('post-call-refused').textContent).toBe("Ledger couldn't answer: You are out of credits.");
    expect(screen.queryByTestId('post-sent-to')).toBeNull();
  });

  it('falls back to saying it did not answer where the server gave no reason', () => {
    render(<ThreadPostRow post={anaCalls} awaiting={{ state: 'unanswered', bots: [], refused: [{ ...refused, refusal: null }] }} />, { wrapper: chat });
    expect(screen.getByTestId('post-call-refused').textContent).toBe("Ledger didn't answer");
  });
});
