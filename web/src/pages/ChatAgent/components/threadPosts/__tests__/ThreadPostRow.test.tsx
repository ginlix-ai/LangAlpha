import { describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { SharedThreadContext } from '../../messageList/SharedThreadContext';
import type { SharedThreadView } from '../../../session/sharedThread';
import { CommentRow, ThreadPostRow } from '../ThreadPostRow';
import { MentionBox } from '../MentionBox';
import type { SeatedBot, ThreadPost } from '@/types/bots';
import { queryKeys } from '@/lib/queryKeys';
import { chatBotDirectory, ChatBotsContext } from '../chatBots';

const openThread = vi.fn();
vi.mock('../../../hooks/useOpenLinkedThread', () => ({ useOpenLinkedThread: () => openThread }));

const view = (me: string): SharedThreadView => ({
  me: { userId: me, name: null },
  avatars: {},
  names: { 'u-alan': 'Alan', 'u-bo': 'Bo' },
  lastOthersTurn: -1,
  ownTurns: new Set(),
});

const member: ThreadPost = {
  post_id: 'm1', thread_id: 't1', text: 'redo the NVDA comps', created_at: '2026-12-15T10:00:00Z',
  author: { kind: 'member', user_id: 'u-alan', name: 'Alan' },
  to_bots: [{ bot_id: 'b-ada', name: 'Ada', handle: 'ada' }],
};
const answer: ThreadPost = {
  post_id: 'r1', thread_id: 't1', text: 'Done: margins updated.', created_at: '2026-12-15T10:01:00Z', to_bots: [],
  author: { kind: 'bot', user_id: 'u-alan', name: 'Ada', bot_id: 'b-ada', bot_name: 'Ada', bot_handle: 'ada', owner_name: 'Alan' },
};

function inThread(me: string, node: React.ReactNode) {
  return render(<MemoryRouter><SharedThreadContext.Provider value={view(me)}>{node}</SharedThreadContext.Provider></MemoryRouter>);
}

describe('ThreadPostRow', () => {
  it("names a bot's post with its owner for another member, the bot first", () => {
    inThread('u-bo', <ThreadPostRow post={answer} />);
    expect(screen.getByTestId('bot-post-name').textContent).toBe('Ada');
    expect(screen.getByTestId('bot-post-owner').textContent).toBe("Alan's bot");
    expect(screen.getByTestId('bot-post-header')).toHaveAccessibleName("Ada, Alan's bot");
    expect(screen.getByTestId('bot-owner-badge')).toBeTruthy();
  });

  it("draws the viewer's own bot with its name alone, saying whose to a screen reader", () => {
    inThread('u-alan', <ThreadPostRow post={answer} />);
    expect(screen.queryByTestId('bot-post-owner')).toBeNull();
    expect(screen.queryByTestId('bot-owner-badge')).toBeNull();
    expect(screen.getByTestId('bot-post-name').dataset.mine).toBe('true');
    expect(screen.getByTestId('bot-post-header')).toHaveAccessibleName('Ada, Your bot');
    expect(screen.queryByTestId('bot-post-handle')).toBeNull();
  });

  it("shows a member's call with the bot's handle, and where it went until the bot answers", () => {
    const { rerender } = inThread('u-bo', <ThreadPostRow post={member} awaiting={{ state: 'sent', bots: ['b-ada'] }} />);
    expect(screen.getByText('Sent to Ada')).toBeTruthy();
    expect(document.querySelector('[data-post-id="m1"]')?.textContent).toContain('@ada');
    rerender(<MemoryRouter><SharedThreadContext.Provider value={view('u-bo')}><ThreadPostRow post={member} /></SharedThreadContext.Provider></MemoryRouter>);
    expect(screen.queryByTestId('post-sent-to')).toBeNull();
  });

  it("shows each bot a call went to, in its order, and names only those yet to answer", () => {
    const both: ThreadPost = { ...member, to_bots: [...member.to_bots, { bot_id: 'b-rex', name: 'Rex', handle: 'rex' }] };
    const { rerender } = inThread('u-bo', <ThreadPostRow post={both} awaiting={{ state: 'sent', bots: ['b-ada', 'b-rex'] }} />);
    expect(screen.getAllByTestId('post-called-bot').map((chip) => chip.textContent)).toEqual(['@ada', '@rex']);
    expect(document.querySelector('[data-post-id="m1"] .pf-bubble, [data-post-id="m1"]')?.textContent).toContain('redo the NVDA comps');
    expect(screen.getByTestId('post-sent-to').textContent).toBe('Sent to Ada and Rex');
    rerender(<MemoryRouter><SharedThreadContext.Provider value={view('u-bo')}><ThreadPostRow post={both} awaiting={{ state: 'unanswered', bots: ['b-rex'] }} /></SharedThreadContext.Provider></MemoryRouter>);
    expect(screen.getAllByTestId('post-called-bot')).toHaveLength(2);
    expect(screen.getByTestId('post-sent-to').textContent).toBe("Rex didn't answer");
  });

  it('names each bot a call went to with its own owner, where another bot here shares its name', () => {
    const seat = (bot_id: string, name: string, handle: string, owner: { user_id: string; name: string }): SeatedBot => ({
      bot_id, name, handle, owner, mine: false, callable: true, added_at: '', place: 'workspace', chat_count: 0,
    });
    const seated = [
      seat('b-ada', 'Ada', 'ada', { user_id: 'u-alan', name: 'Alan' }),
      seat('b-ada2', 'Ada', 'ada-2', { user_id: 'u-cy', name: 'Cy' }),
      seat('b-rex', 'Rex', 'rex', { user_id: 'u-bo', name: 'Bo' }),
    ];
    const dir = chatBotDirectory({ seated, seatedRead: true, posts: [], mine: [], meId: 'u-dee' });
    const mixed: ThreadPost = {
      ...member,
      to_bots: [
        { bot_id: 'b-ada', name: 'Ada', handle: 'ada', owner: { user_id: 'u-alan', name: 'Alan' } },
        { bot_id: 'b-ada2', name: 'Ada', handle: 'ada-2', owner: { user_id: 'u-cy', name: 'Cy' } },
        { bot_id: 'b-rex', name: 'Rex', handle: 'rex', owner: { user_id: 'u-bo', name: 'Bo' } },
      ],
    };
    render(
      <MemoryRouter>
        <SharedThreadContext.Provider value={view('u-dee')}>
          <ChatBotsContext value={dir}><ThreadPostRow post={mixed} awaiting={{ state: 'sent', bots: ['b-ada', 'b-ada2', 'b-rex'] }} /></ChatBotsContext>
        </SharedThreadContext.Provider>
      </MemoryRouter>,
    );
    expect(screen.getByTestId('post-sent-to').textContent).toBe("Sent to Alan's Ada, Cy's Ada, and Rex");
  });

  it('draws two called bots with one handle each as its own', () => {
    const twins: ThreadPost = {
      ...member,
      to_bots: [
        { bot_id: 'b-desk', name: 'Ada', handle: 'ada', owner: { user_id: 'shared-desk', name: 'Desk', kind: 'workspace' } },
        { bot_id: 'b-ada', name: 'Ada', handle: 'ada', owner: { user_id: 'u-alan', name: 'Alan' } },
      ],
    };
    const dir = chatBotDirectory({ seated: [], seatedRead: true, posts: [twins], mine: [], meId: 'u-alan' });
    render(
      <MemoryRouter>
        <SharedThreadContext.Provider value={view('u-alan')}>
          <ChatBotsContext value={dir}><ThreadPostRow post={twins} /></ChatBotsContext>
        </SharedThreadContext.Provider>
      </MemoryRouter>,
    );
    const chips = screen.getAllByTestId('post-called-bot');
    expect(chips.map((chip) => chip.textContent)).toEqual(['@ada', '@ada']);
    expect(chips.map((chip) => chip.dataset.mine)).toEqual([undefined, 'true']);
    expect(screen.getByTestId('post-called-owner').textContent).toBe("Desk's");
  });
});

describe('ThreadPostRow quotes', () => {
  const quoting = (quote: ThreadPost['quote']): ThreadPost => ({
    post_id: 'q1', thread_id: 't1', text: 'this is the line', created_at: '2026-12-15T10:02:00Z', to_bots: [],
    author: { kind: 'member', user_id: 'u-bo', name: 'Bo' }, quote,
  });
  const adaQuote = { post_id: 'r1', author: answer.author, text: 'margins updated', whole: false };

  it("names another person's bot in a quote with its owner, and goes to the original when pressed", () => {
    const open = vi.fn();
    inThread('u-bo', <ThreadPostRow post={quoting(adaQuote)} onOpenQuote={open} />);
    expect(screen.getByTestId('post-quote-name').textContent).toBe("Ada, Alan's bot");
    screen.getByTestId('post-quote').click();
    expect(open).toHaveBeenCalledWith('r1');
  });

  it.each([['a person', quoting(adaQuote)], ['a bot', { ...answer, quote: adaQuote }]] as const)('keeps the quote out of the bubble of %s', (_, post) => {
    inThread('u-bo', <ThreadPostRow post={post} />);
    expect(document.querySelector('.pf-bubble, .bot-bubble')).toHaveTextContent(post.text);
    expect(screen.getByTestId('post-quote').closest('.pf-bubble, .bot-bubble')).toBeNull();
  });

  it("names the viewer's own bot in a quote by its name alone", () => {
    inThread('u-alan', <ThreadPostRow post={quoting(adaQuote)} />);
    const name = screen.getByTestId('post-quote-name');
    expect(name.textContent).toBe('Ada');
    expect(name.className).toContain('post-quote-name--own-bot');
  });

  it('keeps a quote whose original is gone, not pressable', () => {
    inThread('u-alan', <ThreadPostRow post={quoting({ post_id: null, author: null, text: 'gone words', whole: true })} onOpenQuote={vi.fn()} />);
    expect(screen.getByTestId('post-quote').tagName).toBe('DIV');
    expect(screen.getByTestId('post-quote').textContent).toContain('gone words');
  });

  it('draws a comment flat, with its writer, time and quote', () => {
    inThread('u-alan', <CommentRow post={{ ...quoting(adaQuote), parent_id: 'm1' }} />);
    const row = document.querySelector('[data-post-id="q1"]');
    expect(row?.textContent).toContain('Bo');
    expect(row?.querySelector('time')).toBeTruthy();
    expect(screen.getByTestId('post-quote-name').textContent).toBe('Ada');
  });
});

describe('a message about a place in a file', () => {
  const html = { file_id: 'f1', name: 'deck.html', mime_type: 'text/html', size: 10 };
  const note = { file_id: 'f2', name: 'notes.md', mime_type: 'text/markdown', size: 10 };
  const about = (extra: Partial<ThreadPost> = {}): ThreadPost => ({
    post_id: 's1', thread_id: 't1', text: 'is this right?', created_at: '2026-12-15T10:03:00Z', to_bots: [],
    author: { kind: 'member', user_id: 'u-bo', name: 'Bo' }, files: [html],
    spot: { root_post_id: 's1', file: html, file_on: null, label: null, quote: 'CoWoS grows', anchor: null },
    ...extra,
  });

  it('says after the name which file it is about, and opens it at the place from the name or the words', () => {
    const open = vi.fn();
    inThread('u-alan', <ThreadPostRow post={about()} onOpenSpot={open} />);
    expect(screen.getByTestId('spot-about')).toHaveTextContent('commented ondeck.html');
    expect(screen.getByTestId('spot-about')).not.toHaveTextContent(/you/i);
    fireEvent.click(screen.getByTestId('spot-file'));
    fireEvent.click(screen.getByTestId('spot-words'));
    expect(screen.getByTestId('spot-words')).toHaveTextContent('CoWoS grows');
    expect(open).toHaveBeenCalledTimes(2);
  });

  it('says "You commented on" to the one who wrote it', () => {
    inThread('u-bo', <ThreadPostRow post={about()} onOpenSpot={vi.fn()} />);
    expect(screen.getByTestId('spot-about')).toHaveTextContent('You commented ondeck.html');
  });

  it('does not list its own copied file again, but lists any other', () => {
    const row = (post: ThreadPost) => (
      <QueryClientProvider client={new QueryClient()}><ThreadPostRow post={post} onOpenSpot={vi.fn()} /></QueryClientProvider>
    );
    inThread('u-alan', row(about()));
    // The name line's button is the only place it appears.
    expect(screen.getAllByText('deck.html')).toHaveLength(1);
    cleanup();
    inThread('u-alan', row(about({ files: [html, note] })));
    expect(screen.getByText('notes.md')).toBeTruthy();
    expect(screen.getAllByText('deck.html')).toHaveLength(1);
  });
});

describe('CommentRow and a place', () => {
  const html = { file_id: 'f1', name: 'deck.html', mime_type: 'text/html', size: 10 };
  const spot = (root: string) => ({ root_post_id: root, file: html, file_on: null, label: null, quote: 'CoWoS grows', anchor: null });
  const reply = (id: string, root: string): ThreadPost => ({
    post_id: id, thread_id: 't1', text: 'yes', created_at: '2026-12-15T10:04:00Z', to_bots: [], parent_id: 's1',
    author: { kind: 'member', user_id: 'u-bo', name: 'Bo' }, spot: spot(root),
  });

  it('draws the line naming the place only on the message that opened it', () => {
    const open = vi.fn();
    inThread('u-alan', <CommentRow post={reply('s1', 's1')} onOpenSpot={open} />);
    fireEvent.click(screen.getByTestId('spot-line'));
    expect(open).toHaveBeenCalledWith(expect.objectContaining({ root_post_id: 's1' }));
    cleanup();
    inThread('u-alan', <CommentRow post={reply('c1', 's1')} onOpenSpot={open} />);
    expect(screen.queryByTestId('spot-line')).toBeNull();
  });
});

describe('CommentRow', () => {
  it("shows the @handle of a called bot, except under that bot's own message", () => {
    const { unmount } = inThread('u-alan', <CommentRow post={member} impliedBotId="b-kit" awaiting={{ state: 'sent', bots: ['b-ada'] }} />);
    expect(document.querySelector('[data-post-id="m1"]')?.textContent).toContain('@ada');
    unmount();
    inThread('u-alan', <CommentRow post={member} impliedBotId="b-ada" awaiting={{ state: 'sent', bots: ['b-ada'] }} />);
    expect(document.querySelector('[data-post-id="m1"]')?.textContent).not.toContain('@ada');
    expect(screen.getByText('Sent to Ada')).toBeTruthy();
  });
});

/** A client whose signed-in reader is `me`, as `useUser` reads them. */
function readerClient(me: string): QueryClient {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  client.setQueryData(queryKeys.user.me(), { user_id: me, name: null });
  return client;
}

describe('MentionBox', () => {
  const asReader = (me: string) => ({ wrapper: ({ children }: { children: React.ReactNode }) => (
    <QueryClientProvider client={readerClient(me)}>{children}</QueryClientProvider>
  ) });

  it('draws a call on the side of its owner in the outlined bubble, under where it came from', () => {
    render(<MentionBox provenance={{
      kind: 'mention', threadId: 't1', threadHandle: 'nvda-margins-4821', threadTitle: null, workspaceId: 'w1',
      workspaceName: 'Semis coverage', postId: 'm1', senderName: 'Alan', text: 'redo the NVDA comps',
    }} />, asReader('u-alan'));
    expect(screen.getByText('From Semis coverage, nvda-margins-4821')).toBeTruthy();
    const box = screen.getByTestId('mention-box');
    expect(box.className).toContain('items-end');
    expect(box.querySelector('.pf-bubble-outlined')?.textContent).toBe('redo the NVDA comps');
    expect(box.textContent).not.toContain('Alan');
    screen.getByRole('button').click();
    expect(openThread).toHaveBeenCalledWith('t1', 'w1');
  });

  // A call names its caller whenever that is not the bot's owner.
  const call = {
    kind: 'mention' as const, threadId: 't1', threadHandle: 'nvda-margins-4821', threadTitle: null, workspaceId: 'w1',
    workspaceName: 'Semis coverage', postId: 'm1', senderName: 'Bo Bell', text: 'redo the NVDA comps',
  };
  const people: SharedThreadView = {
    me: { userId: 'u-ana', name: 'Ana Abbot' }, avatars: {}, names: {}, lastOthersTurn: -1, ownTurns: new Set(),
  };
  const inSharedChat = (provenance: Parameters<typeof MentionBox>[0]['provenance']) => render(
    <SharedThreadContext.Provider value={people}><MentionBox provenance={provenance} /></SharedThreadContext.Provider>,
    asReader('u-ana'),
  );

  it("draws another member's call at the start under their name and initials, with where it came from", () => {
    inSharedChat({ ...call, caller: { userId: 'u-bo', name: 'Bo Bell' } });
    const box = screen.getByTestId('mention-box');
    expect(box.className).toContain('items-start');
    expect(box.className).not.toContain('ml-auto');
    expect(screen.getByTestId('message-sender').textContent).toBe('Bo Bell');
    expect(screen.getByTestId('message-sender-avatar').textContent).toBe('BB');
    expect(screen.getByText('From Semis coverage, nvda-margins-4821')).toBeTruthy();
    expect(box.querySelector('.pf-bubble-outlined')?.textContent).toBe('redo the NVDA comps');
  });

  it("keeps the reader's own call on their side, naming nobody", () => {
    inSharedChat({ ...call, caller: { userId: 'u-ana', name: 'Ana Abbot' } });
    const box = screen.getByTestId('mention-box');
    expect(box.className).toContain('items-end');
    expect(screen.queryByTestId('message-sender-avatar')).toBeNull();
    expect(box.textContent).not.toContain('Ana');
  });

  it("draws a teammate's call into a person's own bot chat as theirs, with their name", () => {
    // A person's own bot's chat has no sender view: the reader is the signed-in person.
    render(<MentionBox provenance={{ ...call, caller: { userId: 'u-bo', name: null } }} />, asReader('u-alan'));
    const box = screen.getByTestId('mention-box');
    expect(box.dataset.sender).toBe('theirs');
    expect(box.className).toContain('items-start');
    expect(screen.getByTestId('message-sender').textContent).toBe('Bo Bell');
  });

  it("keeps the owner's own call, which names no caller, on their side", () => {
    render(<MentionBox provenance={call} />, asReader('u-alan'));
    expect(screen.getByTestId('mention-box').className).toContain('items-end');
    expect(screen.queryByTestId('message-sender')).toBeNull();
  });
});
