import { describe, expect, it } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { runAuthResets } from '@/lib/authResets';
import type { Thread } from '@/types/api';
import {
  cachedThreadRow, cachedThreadTitle, dropThreadFromViews, holdThreadTitle, insertOptimisticThread, patchThreadHandle, patchThreadTitle, patchThreadTuning,
} from '@/lib/threadListCache';

describe('patchThreadTitle', () => {
  it('reaches the hand-off cards\' and the roster\'s liveness reads, which stop polling once a run settles', () => {
    const qc = new QueryClient();
    const cardKey = queryKeys.threads.dispatchLiveness({ threads: ['t-1', 't-2'], runs: ['r-1'], steers: [] });
    const rosterKey = queryKeys.threads.dispatchActivity(['t-1', 't-2'], 'rev-1');
    const read = () => ({
      liveness: [
        { thread_id: 't-1', status: 'completed', title: 'Build a demo-ready' },
        { thread_id: 't-2', status: 'running', title: 'Other' },
      ],
      runs: [{ run_id: 'r-1' }],
    });
    qc.setQueryData(cardKey, read());
    qc.setQueryData(rosterKey, read());

    patchThreadTitle(qc, 't-1', 'Credit Cycle Dashboard', '2026-10-14T00:00:00Z');

    const expected = {
      liveness: [
        { thread_id: 't-1', status: 'completed', title: 'Credit Cycle Dashboard' },
        { thread_id: 't-2', status: 'running', title: 'Other' },
      ],
      runs: [{ run_id: 'r-1' }],
    };
    expect(qc.getQueryData(cardKey)).toEqual(expected);
    expect(qc.getQueryData(rosterKey)).toEqual(expected);
  });

  it('marks a renamed search hit as titled, and a cleared one as not, leaving rows without the flag without it', () => {
    const qc = new QueryClient();
    const searchKey = queryKeys.threads.search({ q: 'nvda', limit: 6 });
    const pageKey = queryKeys.threads.page('ws-1', 10);
    qc.setQueryData(searchKey, { threads: [{ thread_id: 't-1', title: 'what about nvda', has_title: false, match: [] }], turns: [] });
    qc.setQueryData(pageKey, { threads: [{ thread_id: 't-1', title: '' }], total: 1 });

    patchThreadTitle(qc, 't-1', 'NVDA margins');
    expect((qc.getQueryData(searchKey) as { threads: object[] }).threads[0]).toMatchObject({ title: 'NVDA margins', has_title: true });
    expect((qc.getQueryData(pageKey) as { threads: object[] }).threads[0]).not.toHaveProperty('has_title');

    patchThreadTitle(qc, 't-1', '');
    expect((qc.getQueryData(searchKey) as { threads: object[] }).threads[0]).toMatchObject({ title: '', has_title: false });
  });

  it('leaves a read that does not hold the thread as it was', () => {
    const qc = new QueryClient();
    const key = queryKeys.threads.dispatchLiveness({ threads: ['t-2'], runs: [], steers: [] });
    const before = { liveness: [{ thread_id: 't-2', title: 'Other' }], runs: [] };
    qc.setQueryData(key, before);

    patchThreadTitle(qc, 't-1', 'Credit Cycle Dashboard');

    expect(qc.getQueryData(key)).toBe(before);
  });
});

describe('holdThreadTitle', () => {
  const fetchDetail = (qc: QueryClient, title: string) =>
    qc.fetchQuery({
      queryKey: queryKeys.threads.detail('t-1'),
      queryFn: async () => ({ thread_id: 't-1', title }),
      staleTime: 0,
    });

  it('lands the title being saved on a read that answers with the old one', async () => {
    const qc = new QueryClient();
    const hold = holdThreadTitle(qc, 't-1', 'New');
    await fetchDetail(qc, 'Old');
    expect(qc.getQueryData(queryKeys.threads.detail('t-1'))).toMatchObject({ title: 'New' });
    hold.release();
    await fetchDetail(qc, 'Server');
    expect(qc.getQueryData(queryKeys.threads.detail('t-1'))).toMatchObject({ title: 'Server' });
  });

  // A read with no observer, as a prefetch is, that went out before the
  // rename and answers after the write did.
  const staleRead = (qc: QueryClient) => {
    let answer: (title: string) => void = () => {};
    const read = qc.fetchQuery({
      queryKey: queryKeys.threads.detail('t-1'),
      queryFn: () => new Promise<{ thread_id: string; title: string }>((resolve) => {
        answer = (title) => resolve({ thread_id: 't-1', title });
      }),
      staleTime: 0,
    });
    return { read, answer: (title: string) => answer(title) };
  };

  it('outlasts a saved write until the reads out then have landed', async () => {
    const qc = new QueryClient();
    const hold = holdThreadTitle(qc, 't-1', 'New');
    const stale = staleRead(qc);
    hold.saved();
    stale.answer('Old');
    await stale.read;
    expect(qc.getQueryData(queryKeys.threads.detail('t-1'))).toMatchObject({ title: 'New' });
    // Drained: the next read is the server's.
    await fetchDetail(qc, 'Server');
    expect(qc.getQueryData(queryKeys.threads.detail('t-1'))).toMatchObject({ title: 'Server' });
  });

  it('leaves alone the read an invalidation starts in place of one it cancelled', async () => {
    const qc = new QueryClient();
    qc.setQueryData(queryKeys.threads.detail('t-1'), { thread_id: 't-1', title: 'Old' });
    const hold = holdThreadTitle(qc, 't-1', 'New');
    const stale = staleRead(qc);
    hold.saved();
    // With data cached, a refetch cancels the read in flight and starts its
    // own, which reads the server after the write: another tab renamed it.
    const query = qc.getQueryCache().find({ queryKey: queryKeys.threads.detail('t-1') })!;
    const fresh = query.fetch(
      { queryKey: queryKeys.threads.detail('t-1'), queryFn: async () => ({ thread_id: 't-1', title: 'Other tab' }) },
      { cancelRefetch: true },
    );
    stale.answer('Old');
    await fresh;
    await stale.read.catch(() => {});
    expect(qc.getQueryData(queryKeys.threads.detail('t-1'))).toMatchObject({ title: 'Other tab' });
  });

  it('lets a read from before a failed write land, since its title is still the saved one', async () => {
    const qc = new QueryClient();
    const hold = holdThreadTitle(qc, 't-1', 'New');
    const stale = staleRead(qc);
    hold.release();
    stale.answer('Old');
    await stale.read;
    expect(qc.getQueryData(queryKeys.threads.detail('t-1'))).toMatchObject({ title: 'Old' });
  });

  it('keeps the title on a liveness read that lands during the hold', async () => {
    const qc = new QueryClient();
    const key = queryKeys.threads.dispatchLiveness({ threads: ['t-1', 't-2'], runs: [], steers: [] });
    const hold = holdThreadTitle(qc, 't-1', 'New');
    await qc.fetchQuery({
      queryKey: key,
      queryFn: async () => ({
        liveness: [{ thread_id: 't-1', title: 'Old' }, { thread_id: 't-2', title: 'Other' }],
        runs: [],
      }),
    });
    expect(qc.getQueryData(key)).toEqual({
      liveness: [{ thread_id: 't-1', title: 'New' }, { thread_id: 't-2', title: 'Other' }],
      runs: [],
    });
    hold.release();
  });

  it('lets go at sign-out, so the next session reads the server\'s title', async () => {
    const qc = new QueryClient();
    holdThreadTitle(qc, 't-1', 'Unsaved');
    runAuthResets();
    await fetchDetail(qc, 'Server');
    expect(qc.getQueryData(queryKeys.threads.detail('t-1'))).toMatchObject({ title: 'Server' });
  });
});

describe('dropThreadFromViews', () => {
  const W = 'ws-1';
  const rows = (...ids: string[]) => ({ threads: ids.map((thread_id) => ({ thread_id })), total: ids.length });
  const ids = (qc: QueryClient, key: readonly unknown[]) =>
    (qc.getQueryData(key) as { threads: { thread_id: string }[] }).threads.map((t) => t.thread_id);

  it('takes the row out of every list and reads the comment destinations again', () => {
    const qc = new QueryClient();
    const page = queryKeys.threads.page(W, 20);
    const archived = queryKeys.threads.gallery(W, true);
    const destinations = queryKeys.artifacts.destinationsOf('a-1');
    qc.setQueryData(page, rows('t-1', 't-2'));
    qc.setQueryData(archived, rows('t-1'));
    qc.setQueryData(destinations, { threads: [] });

    dropThreadFromViews(qc, 't-1', W);

    expect(ids(qc, page)).toEqual(['t-2']);
    expect(ids(qc, archived)).toEqual([]);
    expect(qc.getQueryState(destinations)?.isInvalidated).toBe(true);
  });

  it('leaves an archived row in the archived views', () => {
    const qc = new QueryClient();
    const page = queryKeys.threads.page(W, 20);
    const archived = queryKeys.threads.gallery(W, true);
    qc.setQueryData(page, rows('t-1'));
    qc.setQueryData(archived, rows('t-1'));

    dropThreadFromViews(qc, 't-1', W, { keepArchived: true });

    expect(ids(qc, page)).toEqual([]);
    expect(ids(qc, archived)).toEqual(['t-1']);
  });
});

describe("the bots' conversations, which the bots list carries", () => {
  const key = queryKeys.threads.botConversations();
  const seeded = () => {
    const qc = new QueryClient();
    const conversation = { thread_id: 't-bot', workspace_id: 'ws-home', title: 'Ada', handle: 'ada-9976', llm_model: null, reasoning_effort: null };
    const other = { thread_id: 't-pip', workspace_id: 'ws-home', title: 'Pip', handle: 'pip-1234', llm_model: null, reasoning_effort: null };
    qc.setQueryData(key, { threads: [conversation, other] });
    return qc;
  };
  const rowsOf = (qc: QueryClient) => (qc.getQueryData(key) as { threads: Array<Record<string, unknown>> }).threads;

  it('is found by id and by handle, with its title', () => {
    const qc = seeded();
    expect(cachedThreadRow(qc, (r) => r.thread_id === 't-bot')?.handle).toBe('ada-9976');
    expect(cachedThreadRow(qc, (r) => r.handle === 'ada-9976')?.thread_id).toBe('t-bot');
    expect(cachedThreadTitle(qc, 't-bot')).toBe('Ada');
  });

  it('takes a handle and a saved tuning in place, leaving the other bots as they were', () => {
    const qc = seeded();
    const before = rowsOf(qc);
    patchThreadHandle(qc, 't-bot', 'ada-ops-2210');
    patchThreadTuning(qc, { thread_id: 't-bot', llm_model: 'deepseek-flash', reasoning_effort: 'low', fast_mode: null });
    expect(rowsOf(qc)[0]).toMatchObject({ handle: 'ada-ops-2210', llm_model: 'deepseek-flash', reasoning_effort: 'low' });
    expect(rowsOf(qc)[1]).toBe(before[1]);
  });

  it('is left alone by a patch on another thread', () => {
    const qc = seeded();
    const before = qc.getQueryData(key);
    patchThreadTitle(qc, 't-other', 'Rates');
    expect(qc.getQueryData(key)).toBe(before);
  });
});

describe('insertOptimisticThread', () => {
  const row = (id: string, groupChat: boolean) => ({ thread_id: id, workspace_id: 'ws-1', group_chat: groupChat }) as unknown as Thread;
  const seed = () => {
    const qc = new QueryClient();
    const threadsKey = queryKeys.threads.page('ws-1', 20);
    // A workspace's group chats sit in two entries: the sidebar's finite first
    // page and the workspace page's paged list.
    const chatsKey = queryKeys.threads.groupChats('ws-1', false);
    const pagesKey = queryKeys.threads.groupChatPages('ws-1', false);
    qc.setQueryData(threadsKey, { threads: [], total: 0 });
    qc.setQueryData(chatsKey, { threads: [], total: 0 });
    qc.setQueryData(pagesKey, { pages: [{ threads: [], total: 0 }], pageParams: [0] });
    const ids = (key: readonly unknown[]) => {
      const data = qc.getQueryData<{ threads?: Thread[]; pages?: { threads: Thread[] }[] }>(key);
      return (data?.pages?.map((p) => p.threads) ?? [data?.threads ?? []]).map((rows) => rows.map((t) => t.thread_id));
    };
    return { qc, ids, threadsKey, chatsKey, pagesKey };
  };

  it('keeps a regular thread out of the group chat lists', () => {
    const { qc, ids, threadsKey, chatsKey, pagesKey } = seed();
    insertOptimisticThread(qc, row('t1', false));
    expect(ids(threadsKey)).toEqual([['t1']]);
    expect(ids(chatsKey)).toEqual([[]]);
    expect(ids(pagesKey)).toEqual([[]]);
  });

  it('puts a group chat only in the group chat lists, both of them', () => {
    const { qc, ids, threadsKey, chatsKey, pagesKey } = seed();
    insertOptimisticThread(qc, row('g1', true));
    expect(ids(chatsKey)).toEqual([['g1']]);
    expect(ids(pagesKey)).toEqual([['g1']]);
    expect(ids(threadsKey)).toEqual([[]]);
  });

  it('puts a new group chat on the first page of the paged list, counted on every page, and not in the archived one', () => {
    const { qc, ids, pagesKey } = seed();
    const archivedKey = queryKeys.threads.groupChatPages('ws-1', true);
    qc.setQueryData(pagesKey, { pages: [{ threads: [row('g1', true)], total: 2 }, { threads: [row('g2', true)], total: 2 }], pageParams: [0, 1] });
    qc.setQueryData(archivedKey, { pages: [{ threads: [], total: 0 }], pageParams: [0] });
    insertOptimisticThread(qc, row('g0', true));
    expect(ids(pagesKey)).toEqual([['g0', 'g1'], ['g2']]);
    expect(qc.getQueryData<{ pages: { total: number }[] }>(pagesKey)?.pages.map((p) => p.total)).toEqual([3, 3]);
    expect(ids(archivedKey)).toEqual([[]]);
  });
});

describe('a group chat in both entries', () => {
  const row = (id: string, title = id) => ({ thread_id: id, workspace_id: 'ws-1', group_chat: true, title }) as unknown as Thread;
  type Page = { threads: Thread[]; total: number };
  const seed = () => {
    const qc = new QueryClient();
    const chatsKey = queryKeys.threads.groupChats('ws-1', false);
    const pagesKey = queryKeys.threads.groupChatPages('ws-1', false);
    // g1 and g2 on the first page, which the sidebar holds too; g3 only on the paged list's second.
    qc.setQueryData(chatsKey, { threads: [row('g1'), row('g2')], total: 3 });
    qc.setQueryData(pagesKey, { pages: [{ threads: [row('g1'), row('g2')], total: 3 }, { threads: [row('g3')], total: 3 }], pageParams: [0, 2] });
    const first = () => qc.getQueryData<Page>(chatsKey);
    const pages = () => qc.getQueryData<{ pages: Page[] }>(pagesKey)?.pages;
    return { qc, first, pages, chatsKey, pagesKey };
  };

  it('takes a rename in both, and on a later page', () => {
    const { qc, first, pages } = seed();
    patchThreadTitle(qc, 'g2', 'Renamed');
    patchThreadTitle(qc, 'g3', 'Later');
    expect(first()?.threads.map((t) => t.title)).toEqual(['g1', 'Renamed']);
    expect(pages()?.map((p) => p.threads.map((t) => t.title))).toEqual([['g1', 'Renamed'], ['Later']]);
  });

  it('leaves both when archived or deleted, the counts dropping in each', () => {
    const { qc, first, pages } = seed();
    dropThreadFromViews(qc, 'g2', 'ws-1');
    expect(first()).toMatchObject({ threads: [{ thread_id: 'g1' }], total: 2 });
    expect(pages()?.map((p) => p.threads.map((t) => t.thread_id))).toEqual([['g1'], ['g3']]);
    expect(pages()?.map((p) => p.total)).toEqual([2, 2]);
  });

  it('leaves the paged list from a later page, and leaves alone a first page that never held it', () => {
    const { qc, first, pages } = seed();
    const before = first();
    dropThreadFromViews(qc, 'g3', 'ws-1');
    expect(pages()?.map((p) => p.threads.map((t) => t.thread_id))).toEqual([['g1', 'g2'], []]);
    expect(pages()?.map((p) => p.total)).toEqual([2, 2]);
    // Its count is the server's to correct, when the lists are read again.
    expect(first()).toBe(before);
  });

  it('is read again in both when the workspace\'s group chats are', async () => {
    const { qc, chatsKey, pagesKey } = seed();
    const threadsKey = queryKeys.threads.page('ws-1', 20);
    qc.setQueryData(threadsKey, { threads: [], total: 0 });
    await qc.invalidateQueries({ queryKey: queryKeys.threads.groupChatsIn('ws-1') });
    expect(qc.getQueryState(chatsKey)?.isInvalidated).toBe(true);
    expect(qc.getQueryState(pagesKey)?.isInvalidated).toBe(true);
    expect(qc.getQueryState(threadsKey)?.isInvalidated).toBe(false);
  });
});
