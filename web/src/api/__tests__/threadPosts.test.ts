// @vitest-environment node
/**
 * A post from a server older than `to_bots`, which names its one called bot
 * as `to_bot`, reads as one with `to_bots` at every read of posts.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { createThreadPost, listPostComments, listThreadPosts } from '../threadPosts';

const client = vi.hoisted(() => ({ get: vi.fn(), post: vi.fn() }));
vi.mock('@/api/client', () => ({ api: client }));

const ADA = { bot_id: 'b-ada', name: 'Ada', handle: 'ada' };
const older = (id: string, toBot: typeof ADA | null) => ({
  post_id: id, thread_id: 't1', text: 'redo the comps', created_at: '2026-12-15T10:00:00Z',
  author: { kind: 'member', user_id: 'u-alan', name: 'Alan' }, to_bot: toBot,
});

describe('posts from an older server', () => {
  beforeEach(() => {
    client.get.mockReset();
    client.post.mockReset();
  });

  it("read from the chat's page name their one bot in `to_bots`, and none as empty", async () => {
    client.get.mockResolvedValueOnce({ data: { posts: [older('p1', ADA), older('p2', null)] } });
    const page = await listThreadPosts('t1');
    expect(page.posts.map((p) => p.to_bots)).toEqual([[ADA], []]);
  });

  it("read from a message's comments, the message's own too", async () => {
    client.get.mockResolvedValueOnce({ data: { post: older('p0', ADA), posts: [older('p1', null)] } });
    const page = await listPostComments('t1', 'p0');
    expect(page.post.to_bots).toEqual([ADA]);
    expect(page.posts[0].to_bots).toEqual([]);
  });

  it("answering a send", async () => {
    client.post.mockResolvedValueOnce({ data: older('p3', ADA) });
    await expect(createThreadPost('t1', { text: 'hi', bot_id: 'b-ada' })).resolves.toMatchObject({ to_bots: [ADA] });
  });

  it('keep the `to_bots` a current server sends', async () => {
    const rex = { bot_id: 'b-rex', name: 'Rex', handle: 'rex' };
    client.get.mockResolvedValueOnce({ data: { posts: [{ ...older('p4', ADA), to_bots: [ADA, rex] }] } });
    expect((await listThreadPosts('t1')).posts[0].to_bots).toEqual([ADA, rex]);
  });
});
