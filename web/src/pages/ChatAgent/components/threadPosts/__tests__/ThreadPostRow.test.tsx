import { describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { SharedThreadContext } from '../../messageList/SharedThreadContext';
import type { SharedThreadView } from '../../../session/sharedThread';
import { CommentRow, ThreadPostRow } from '../ThreadPostRow';
import { MentionBox } from '../MentionBox';
import type { ThreadPost } from '@/types/bots';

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
  to_bot: { bot_id: 'b-ada', name: 'Ada', handle: 'ada' },
};
const answer: ThreadPost = {
  post_id: 'r1', thread_id: 't1', text: 'Done: margins updated.', created_at: '2026-12-15T10:01:00Z', to_bot: null,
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
    const { rerender } = inThread('u-bo', <ThreadPostRow post={member} awaiting="sent" />);
    expect(screen.getByText('Sent to Ada')).toBeTruthy();
    expect(document.querySelector('[data-post-id="m1"]')?.textContent).toContain('@ada');
    rerender(<MemoryRouter><SharedThreadContext.Provider value={view('u-bo')}><ThreadPostRow post={member} /></SharedThreadContext.Provider></MemoryRouter>);
    expect(screen.queryByTestId('post-sent-to')).toBeNull();
  });
});

describe('ThreadPostRow quotes', () => {
  const quoting = (quote: ThreadPost['quote']): ThreadPost => ({
    post_id: 'q1', thread_id: 't1', text: 'this is the line', created_at: '2026-12-15T10:02:00Z', to_bot: null,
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
    post_id: 's1', thread_id: 't1', text: 'is this right?', created_at: '2026-12-15T10:03:00Z', to_bot: null,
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
    post_id: id, thread_id: 't1', text: 'yes', created_at: '2026-12-15T10:04:00Z', to_bot: null, parent_id: 's1',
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
    const { unmount } = inThread('u-alan', <CommentRow post={member} impliedBotId="b-kit" awaiting="sent" />);
    expect(document.querySelector('[data-post-id="m1"]')?.textContent).toContain('@ada');
    unmount();
    inThread('u-alan', <CommentRow post={member} impliedBotId="b-ada" awaiting="sent" />);
    expect(document.querySelector('[data-post-id="m1"]')?.textContent).not.toContain('@ada');
    expect(screen.getByText('Sent to Ada')).toBeTruthy();
  });
});

describe('MentionBox', () => {
  it('draws a call on the side of its owner in the outlined bubble, under where it came from', () => {
    render(<MentionBox provenance={{
      kind: 'mention', threadId: 't1', threadHandle: 'nvda-margins-4821', threadTitle: null, workspaceId: 'w1',
      workspaceName: 'Semis coverage', postId: 'm1', senderName: 'Alan', text: 'redo the NVDA comps',
    }} />);
    expect(screen.getByText('From Semis coverage, nvda-margins-4821')).toBeTruthy();
    const box = screen.getByTestId('mention-box');
    expect(box.className).toContain('items-end');
    expect(box.querySelector('.pf-bubble-outlined')?.textContent).toBe('redo the NVDA comps');
    expect(box.textContent).not.toContain('Alan');
    screen.getByRole('button').click();
    expect(openThread).toHaveBeenCalledWith('t1', 'w1');
  });
});
