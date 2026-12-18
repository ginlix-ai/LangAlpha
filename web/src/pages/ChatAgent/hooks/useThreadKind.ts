/**
 * Which kind of thread a route opens: a group chat, another thread, or not yet
 * known. The kind comes from what the cache already holds (the row it was
 * opened from, or its record); a thread opened cold has its record read only
 * while no list says which it is. Without shared workspaces every thread is a
 * thread, as group chats live in them only, but for a record read that says
 * otherwise: the flags may not have come yet when a link opens one.
 */
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useSharedWorkspaces } from '@/hooks/useSharedWorkspaces';
import { knownThreadKind } from '@/lib/groupChats';
import { queryKeys } from '@/lib/queryKeys';
import type { Thread } from '@/types/api';
import { threadDetailQuery } from '../utils/threadQueries';

export type ThreadKind = 'group_chat' | 'thread';

export function useThreadKind(threadId: string | null | undefined): { kind: ThreadKind | null } {
  const queryClient = useQueryClient();
  const realThread = !!threadId && threadId !== '__default__';
  const { enabled: sharedOn } = useSharedWorkspaces();
  const record = realThread && !sharedOn ? queryClient.getQueryData<Thread>(queryKeys.threads.detail(threadId)) : undefined;
  const known = !realThread ? null : sharedOn ? knownThreadKind(queryClient, threadId) : record?.group_chat ? 'group_chat' : 'thread';
  // The record the route reads too (`useThreadRoute`), asked here only while
  // nothing cached says the kind, so the read is under way as this draws.
  const { data } = useQuery({ ...threadDetailQuery(threadId ?? ''), enabled: realThread && known === null });
  return { kind: data ? (data.group_chat ? 'group_chat' : 'thread') : known };
}
