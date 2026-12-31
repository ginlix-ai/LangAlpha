import { createRef, useEffect, type ReactNode } from 'react';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import { act, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, useNavigate } from 'react-router';
import { callKey } from '@/lib/threadPostCalls';
import type { ThreadPostCall } from '@/types/bots';
import type { PlaceCalls } from '../useOpenCalls';
import type { ShownPost, useGroupChatPosts } from '../useGroupChatPosts';
import { ThreadPostRow } from '../../threadPosts/ThreadPostRow';

const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));
vi.mock('../GroupChatComposer', () => ({ GroupChatComposer: () => null }));

import { PostsPane } from '../PostsPane';

// jsdom scrolls nothing.
beforeAll(() => { Element.prototype.scrollTo = vi.fn() as never; });

const bea = { bot_id: 'b-bea', name: 'Bea', handle: 'bea', owner: { user_id: 'alan', name: 'Alan Archer' } };
const ask: ShownPost = {
  key: 'p1', post_id: 'p1', thread_id: 't1', text: 'margins?', to_bots: [bea], created_at: '2026-12-17T09:00:00Z',
  author: { kind: 'member', user_id: 'alan', name: 'Alan Archer' },
};
const call: ThreadPostCall = { post_id: 'p1', answered_in: null, bot: bea, state: 'working', since: '2026-12-17T09:00:00Z' };

function pane(calls: Partial<PlaceCalls>, post: ShownPost = ask, older: Partial<ReturnType<typeof useGroupChatPosts>> = {}) {
  const place = {
    posts: [post], calls: { here: [], under: () => [], open: new Set<string>(), refused: new Map(), ...calls }, parent: null, unseenComments: [], latestComment: null,
    hasMore: false, isPending: false, isError: false, refetch: vi.fn(), loadOlder: vi.fn(), loadingOlder: false, olderFailed: false, reveal: vi.fn(), send: vi.fn(), ...older,
  };
  return render(
    <MemoryRouter>
      <PostsPane
        kind="chat" place={place as never} meId="bo" active label="Messages" empty={null} composerRef={createRef()} draftKey="d" bots={[]}
        onSend={vi.fn()} renderPost={(p, ctx) => <ThreadPostRow post={p} pending={p.pending} awaiting={ctx.awaiting} continues={ctx.continues} />}
      />
    </MemoryRouter>,
  );
}
const atWork = () => document.querySelector('[data-bot-at-work]');
const standing = () => screen.queryByTestId('post-sent-to')?.textContent;

describe('a list too short to scroll', () => {
  it('reads further back on its own, but leaves a page that failed to its button', () => {
    const loadOlder = vi.fn(() => Promise.resolve(false));
    const { unmount } = pane({}, ask, { hasMore: true, loadOlder });
    expect(loadOlder).toHaveBeenCalledTimes(1);
    unmount();
    loadOlder.mockClear();
    pane({}, ask, { hasMore: true, olderFailed: true, loadOlder });
    expect(loadOlder).not.toHaveBeenCalled();
    act(() => screen.getByRole('button', { name: /older messages/i }).click());
    expect(loadOlder).toHaveBeenCalledTimes(1);
  });
});

describe('a called bot in the chat', () => {
  it('shows at work by its avatar and name, the post saying nothing more', () => {
    pane({ here: [call], open: new Set([callKey('p1', 'b-bea')]) });
    expect(atWork()?.querySelector('[data-testid=bot-post-avatar]')).toBeTruthy();
    expect(atWork()?.textContent).toContain('Bea');
    expect(atWork()?.textContent).toContain('Working');
    expect(standing()).toBeUndefined();
  });

  it('marks the work without offering to open it: its turn runs in the bot\'s own chat', () => {
    pane({ here: [call], open: new Set([callKey('p1', 'b-bea')]) });
    expect(atWork()?.querySelector('[data-bot-live]')).toBeTruthy();
    expect(atWork()?.querySelector('[data-bot-live] button')).toBeNull();
    expect(atWork()?.querySelector('.bot-live-chevron')).toBeNull();
  });

  it('says whom it waits for to anyone but its owner', () => {
    pane({ here: [{ ...call, state: 'waiting' }], open: new Set([callKey('p1', 'b-bea')]) });
    expect(atWork()?.textContent).toContain('Waiting for Alan Archer');
  });

  it('says it did not answer once its turn is over, and only where it went while that is unknown', () => {
    const { unmount } = pane({});
    expect(atWork()).toBeNull();
    expect(standing()).toBe("Bea didn't answer");
    unmount();
    pane({ open: null });
    expect(standing()).toBe('Sent to Bea');
  });

  it('shows each bot one post called on its own: one at work, the other named as not answering', () => {
    const kit = { ...bea, bot_id: 'b-kit', name: 'Kit', handle: 'kit' };
    const both: ShownPost = { ...ask, to_bots: [bea, kit] };
    pane({ here: [call, { ...call, bot: kit }], open: new Set([callKey('p1', 'b-bea'), callKey('p1', 'b-kit')]) }, both);
    expect(document.querySelectorAll('[data-bot-at-work]')).toHaveLength(2);
    expect(standing()).toBeUndefined();
  });

  it('names only the bots of a post that ended without answering', () => {
    const kit = { ...bea, bot_id: 'b-kit', name: 'Kit', handle: 'kit' };
    pane({ here: [call], open: new Set([callKey('p1', 'b-bea')]) }, { ...ask, to_bots: [bea, kit] });
    expect(document.querySelectorAll('[data-bot-at-work]')).toHaveLength(1);
    expect(standing()).toBe("Kit didn't answer");
  });

  it('says nothing of a post still on its way', () => {
    pane({}, { ...ask, pending: true });
    expect(standing()).toBeUndefined();
  });
});

describe('a call to a workspace bot its caller could not run', () => {
  const sage = { bot_id: 'b-sage', name: 'Sage', handle: 'sage', owner: { user_id: 'h-acme', name: 'Acme', kind: 'workspace' as const, home_workspace: { workspace_id: 'ws-acme', name: 'Acme' } } };
  const asked: ShownPost = { ...ask, author: { kind: 'member', user_id: 'bo', name: 'Bo Bell' }, to_bots: [sage] };
  const refused: ThreadPostCall = {
    post_id: 'p1', answered_in: null, bot: sage, state: 'refused', since: '2026-12-17T09:00:00Z',
    refusal: { type: 'insufficient_credits', message: 'You are out of credits.' },
  };
  const refusedLines = () => screen.queryAllByTestId('post-call-refused').map((e) => e.textContent);

  it('says why under the post, quietly, and shows the bot neither at work nor as not answering', () => {
    pane({ refused: new Map([[callKey('p1', 'b-sage'), refused]]) }, asked);
    expect(refusedLines()).toEqual(['Sage couldn\'t answer: You are out of credits.']);
    expect(atWork()).toBeNull();
    expect(standing()).toBeUndefined();
  });

  it('says it beside another bot the same post called that is still at work', () => {
    const both: ShownPost = { ...asked, to_bots: [sage, bea] };
    pane({ here: [call], open: new Set([callKey('p1', 'b-bea')]), refused: new Map([[callKey('p1', 'b-sage'), refused]]) }, both);
    expect(refusedLines()).toEqual(['Sage couldn\'t answer: You are out of credits.']);
    expect(document.querySelectorAll('[data-bot-at-work]')).toHaveLength(1);
  });
});

describe('an address naming a message a search found', () => {
  const comment: ShownPost = { ...ask, key: 'c1', post_id: 'c1', parent_id: 'p1', text: 'the margin is on row 40' };
  const open = (kind: 'chat' | 'comments', address: string, reveal = vi.fn<(id: string) => Promise<'shown' | 'missing' | 'failed'>>(async () => 'shown'), beside: ReactNode = null) => {
    const place = {
      posts: kind === 'chat' ? [ask] : [comment], calls: { here: [], under: () => [], open: new Set<string>(), refused: new Map() }, parent: null, unseenComments: [], latestComment: null,
      hasMore: false, isPending: false, isError: false, refetch: vi.fn(), loadOlder: vi.fn(), loadingOlder: false, olderFailed: false, reveal, send: vi.fn(),
    };
    render(
      <MemoryRouter initialEntries={[address]}>
        <PostsPane
          kind={kind} place={place as never} meId="bo" active label="Messages" empty={null} composerRef={createRef()} draftKey="d" bots={[]} lead={kind === 'comments' ? ask : null}
          onSend={vi.fn()} renderPost={(p, ctx) => <ThreadPostRow post={p} pending={p.pending} awaiting={ctx.awaiting} continues={ctx.continues} />}
        />
        {beside}
      </MemoryRouter>,
    );
    return reveal;
  };
  beforeAll(() => { Element.prototype.scrollIntoView = vi.fn(); });
  const flashed = () => document.querySelector('[data-post-flash]')?.getAttribute('data-post-row');

  it('goes to the message, reading back to it, and gives it focus', async () => {
    const reveal = open('chat', '/chat/t/t1?find=margins&post=p1');
    expect(reveal).toHaveBeenCalledWith('p1');
    await waitFor(() => expect(flashed()).toBe('p1'));
    expect(document.activeElement?.getAttribute('data-post-row')).toBe('p1');
  });

  const old: ShownPost = { ...ask, key: 'old', post_id: 'old' };
  const linkedTo = (posts: ShownPost[]) => {
    const place = {
      posts, calls: { here: [], under: () => [], open: new Set<string>(), refused: new Map() }, parent: null, unseenComments: [], latestComment: null,
      hasMore: false, isPending: false, isError: false, refetch: vi.fn(), loadOlder: vi.fn(), loadingOlder: false, olderFailed: false, reveal: async () => 'shown', send: vi.fn(),
    };
    return (
      <MemoryRouter initialEntries={['/chat/t/t1?post=old']}>
        <PostsPane
          kind="chat" place={place as never} meId="bo" active label="Messages" empty={null} composerRef={createRef()} draftKey="d" bots={[]}
          onSend={vi.fn()} renderPost={(p, ctx) => <ThreadPostRow post={p} pending={p.pending} awaiting={ctx.awaiting} continues={ctx.continues} />}
        />
      </MemoryRouter>
    );
  };

  it('goes to a message drawn some frames after it is read, and says so of one never drawn', async () => {
    toast.mockClear();
    const { rerender, unmount } = render(linkedTo([ask]));
    await act(async () => { await new Promise((done) => setTimeout(done, 100)); });
    expect(flashed()).toBeUndefined();
    rerender(linkedTo([old, ask]));
    await waitFor(() => expect(flashed()).toBe('old'));
    expect(toast).not.toHaveBeenCalled();
    unmount();

    render(linkedTo([ask]));
    await waitFor(() => expect(toast).toHaveBeenCalledWith({ title: "Couldn't load that message." }), { timeout: 4000 });
  });

  it.each([['read', 0], ['drawn', 100]])('leaves a reader who scrolls before the message is %s where they are', async (_, after) => {
    const { rerender } = render(linkedTo([ask]));
    if (after) await act(async () => { await new Promise((done) => setTimeout(done, after)); });
    document.querySelector('[data-posts-scroll]')!.dispatchEvent(new Event('wheel'));
    toast.mockClear();
    rerender(linkedTo([old, ask]));
    await act(async () => { await new Promise((done) => setTimeout(done, 200)); });
    expect(flashed()).toBeUndefined();
    expect(toast).not.toHaveBeenCalled();
  });

  it('goes to a comment in its own message’s pane, and in no other', async () => {
    expect(open('comments', '/chat/t/t1?find=margin&post=p1&comment=c1')).toHaveBeenCalledWith('c1');
    await waitFor(() => expect(flashed()).toBe('c1'));
    expect(open('comments', '/chat/t/t1?find=margin&post=other&comment=c9')).not.toHaveBeenCalled();
  });

  it('leaves focus to that pane when the chat comes to the comment\u2019s message', async () => {
    open('chat', '/chat/t/t1?find=margin&post=p1&comment=c1');
    await waitFor(() => expect(flashed()).toBe('p1'));
    expect(document.activeElement).toBe(document.body);
  });

  it('stays at the message asked for last, though an older one is read back to later', async () => {
    let older!: (found: 'shown') => void;
    const reveal = vi.fn((id: string) => (id === 'old' ? new Promise<'shown'>((done) => { older = done; }) : Promise.resolve('shown' as const)));
    let go!: ReturnType<typeof useNavigate>;
    const Go = () => { const navigate = useNavigate(); useEffect(() => { go = navigate; }); return null; };
    open('chat', '/chat/t/t1?find=margin&post=old', reveal, <Go />);
    act(() => void go('/chat/t/t1?find=margins&post=p1'));
    await waitFor(() => expect(flashed()).toBe('p1'));
    document.querySelector('[data-post-flash]')!.removeAttribute('data-post-flash');
    toast.mockClear();
    await act(async () => { older('shown'); await new Promise((done) => setTimeout(done, 60)); });
    expect(flashed()).toBeUndefined();

    // Nor does it come back to one the reader left for no message at all.
    act(() => void go('/chat/t/t1?find=margin&post=old'));
    act(() => void go('/chat/t/t1'));
    await act(async () => { older('shown'); await new Promise((done) => setTimeout(done, 60)); });
    expect(flashed()).toBeUndefined();
    expect(toast).not.toHaveBeenCalled();
  });

  it('clears the marks of a hit when Back leaves it for the chat as it was', async () => {
    class Marks extends Set<Range> { constructor(...ranges: Range[]) { super(ranges); } }
    vi.stubGlobal('Highlight', Marks);
    vi.stubGlobal('CSS', { escape: (id: string) => id, highlights: new Map() });
    let go!: ReturnType<typeof useNavigate>;
    const Go = () => { const navigate = useNavigate(); useEffect(() => { go = navigate; }); return null; };
    open('chat', '/chat/t/t1', undefined, <Go />);
    act(() => void go('/chat/t/t1?find=margins&post=p1'));
    await waitFor(() => expect(CSS.highlights.has('search-match')).toBe(true));
    act(() => void go(-1));
    expect(CSS.highlights.has('search-match')).toBe(false);
    vi.unstubAllGlobals();
  });

  it('tells a message that is gone from one that could not be read', async () => {
    open('chat', '/chat/t/t1?find=x&post=p9', vi.fn(async () => 'failed' as const));
    await waitFor(() => expect(toast).toHaveBeenLastCalledWith({ title: "Couldn't load that message." }));
    open('chat', '/chat/t/t1?find=x&post=p9', vi.fn(async () => 'missing' as const));
    await waitFor(() => expect(toast).toHaveBeenLastCalledWith({ title: 'That message is no longer in this thread.' }));
  });
});
