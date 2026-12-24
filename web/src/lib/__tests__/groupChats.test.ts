import { describe, expect, it } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { knownThreadKind } from '@/lib/groupChats';

const list = (...ids: string[]) => ({ threads: ids.map((thread_id) => ({ thread_id })), total: ids.length });

describe('knownThreadKind', () => {
  it('reads a detail that says group chat as a group chat', () => {
    const qc = new QueryClient();
    qc.setQueryData(queryKeys.threads.detail('t1'), { thread_id: 't1', group_chat: true });
    expect(knownThreadKind(qc, 't1')).toBe('group_chat');
  });

  it('reads a detail without the flag as a regular thread', () => {
    const qc = new QueryClient();
    qc.setQueryData(queryKeys.threads.detail('t1'), { thread_id: 't1' });
    expect(knownThreadKind(qc, 't1')).toBe('thread');
  });

  it('reads a row in a group chat list as a group chat', () => {
    const qc = new QueryClient();
    qc.setQueryData(queryKeys.threads.groupChats('w1', false), list('t1'));
    expect(knownThreadKind(qc, 't1')).toBe('group_chat');
  });

  it('reads a row on any page of the paged group chat list as a group chat', () => {
    const qc = new QueryClient();
    qc.setQueryData(queryKeys.threads.groupChatPages('w1', false), { pages: [list('other'), list('t1')], pageParams: [0, 1] });
    expect(knownThreadKind(qc, 't1')).toBe('group_chat');
  });

  it('reads a row only in a regular list as a thread', () => {
    const qc = new QueryClient();
    qc.setQueryData(queryKeys.threads.page('w1', 20), list('t1'));
    expect(knownThreadKind(qc, 't1')).toBe('thread');
  });

  it('knows nothing of a thread no read holds, or no id', () => {
    const qc = new QueryClient();
    qc.setQueryData(queryKeys.threads.page('w1', 20), list('other'));
    expect(knownThreadKind(qc, 't1')).toBeNull();
    expect(knownThreadKind(qc, null)).toBeNull();
  });
});
