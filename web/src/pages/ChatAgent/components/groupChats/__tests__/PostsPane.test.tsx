import { createRef } from 'react';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import type { ThreadPostCall } from '@/types/bots';
import type { PlaceCalls } from '../useOpenCalls';
import type { ShownPost } from '../useGroupChatPosts';
import { ThreadPostRow } from '../../threadPosts/ThreadPostRow';

vi.mock('../GroupChatComposer', () => ({ GroupChatComposer: () => null }));

import { PostsPane } from '../PostsPane';

// jsdom scrolls nothing.
beforeAll(() => { Element.prototype.scrollTo = vi.fn() as never; });

const bea = { bot_id: 'b-bea', name: 'Bea', handle: 'bea', owner: { user_id: 'alan', name: 'Alan Archer' } };
const ask: ShownPost = {
  key: 'p1', post_id: 'p1', thread_id: 't1', text: 'margins?', to_bot: bea, created_at: '2026-12-17T09:00:00Z',
  author: { kind: 'member', user_id: 'alan', name: 'Alan Archer' },
};
const call: ThreadPostCall = { post_id: 'p1', answered_in: null, bot: bea, state: 'working', since: '2026-12-17T09:00:00Z' };

function pane(calls: Partial<PlaceCalls>, post: ShownPost = ask) {
  const place = {
    posts: [post], calls: { here: [], under: () => [], open: new Set<string>(), ...calls }, parent: null, unseenComments: [], latestComment: null,
    hasMore: false, isPending: false, isError: false, refetch: vi.fn(), loadOlder: vi.fn(), loadingOlder: false, olderFailed: false, reveal: vi.fn(), send: vi.fn(),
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

describe('a called bot in the chat', () => {
  it('shows at work by its avatar and name, the post saying nothing more', () => {
    pane({ here: [call], open: new Set(['p1']) });
    expect(atWork()?.querySelector('[data-testid=bot-post-avatar]')).toBeTruthy();
    expect(atWork()?.textContent).toContain('Bea');
    expect(atWork()?.textContent).toContain('Working');
    expect(standing()).toBeUndefined();
  });

  it('marks the work without offering to open it: its turn runs in the bot\'s own chat', () => {
    pane({ here: [call], open: new Set(['p1']) });
    expect(atWork()?.querySelector('[data-bot-live]')).toBeTruthy();
    expect(atWork()?.querySelector('[data-bot-live] button')).toBeNull();
    expect(atWork()?.querySelector('.bot-live-chevron')).toBeNull();
  });

  it('says whom it waits for to anyone but its owner', () => {
    pane({ here: [{ ...call, state: 'waiting' }], open: new Set(['p1']) });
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

  it('says nothing of a post still on its way', () => {
    pane({}, { ...ask, pending: true });
    expect(standing()).toBeUndefined();
  });
});
