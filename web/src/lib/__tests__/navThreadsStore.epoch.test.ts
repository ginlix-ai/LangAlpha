import { beforeEach, describe, expect, it } from 'vitest';
import {
  getNavThreadsSnapshot,
  patchNavThreadsRows,
  resetSharedWorkspaceThreads,
  restoreNavThreadsRows,
  setSharedWorkspaceThreads,
} from '../navThreadsStore';

const rows = (...ids: string[]) => ids.map((thread_id) => ({ thread_id }));

describe('navThreadsStore restore across a reset', () => {
  beforeEach(() => {
    resetSharedWorkspaceThreads();
    setSharedWorkspaceThreads(() => ({ 'ws-1': { threads: rows('t-1', 'bot-work'), loading: false, total: 2 } }));
  });

  it('puts back what a failed change took out', () => {
    const snapshot = patchNavThreadsRows((list) => list.filter((r) => r.thread_id !== 't-1'));
    restoreNavThreadsRows(snapshot);
    expect(getNavThreadsSnapshot()['ws-1'].threads.map((r) => r.thread_id)).toEqual(['t-1', 'bot-work']);
  });

  it('puts back nothing once the lists were reset meanwhile', () => {
    // A switch of where the bots' threads show reset the lists while the
    // change was out: its snapshot holds rows of the other filter.
    const snapshot = patchNavThreadsRows((list) => list.filter((r) => r.thread_id !== 't-1'));
    resetSharedWorkspaceThreads();
    setSharedWorkspaceThreads(() => ({ 'ws-1': { threads: rows('t-1'), loading: false, total: 1 } }));
    restoreNavThreadsRows(snapshot);
    expect(getNavThreadsSnapshot()['ws-1'].threads.map((r) => r.thread_id)).toEqual(['t-1']);
  });
});
