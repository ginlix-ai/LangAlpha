/**
 * A shared workspace's group chats: who may read and make them, the list, and
 * making one. Nothing is asked of the server outside a shared workspace, or
 * while the deployment has `bots_in_shared_workspaces` off.
 */
import { useSyncExternalStore } from 'react';
import { queryOptions, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { createGroupChat, listGroupChats } from '@/api/groupChats';
import { retryUnlessClientError } from '@/api/errors';
import { useBotsInSharedAccess } from '@/hooks/useBotSeats';
import { useSharedEntry } from '@/hooks/useSharedWorkspaces';
import { queryKeys } from '@/lib/queryKeys';
import { insertOptimisticThread } from '@/lib/threadListCache';
import { getActiveThreadId, subscribeThreadLifecycle } from '@/lib/threadLifecycle/store';
import type { Thread } from '@/types/api';
import type { GroupChat } from '@/types/groupChats';

/** Rows the first page reads: the sidebar's few. The workspace page reads on
 *  through the paged list (`useGroupChatPages`), at the same page size. */
export const GROUP_CHATS_LIMIT = 50;

function groupChatsQuery(workspaceId: string, archived = false) {
  return queryOptions({
    queryKey: queryKeys.threads.groupChats(workspaceId, archived),
    queryFn: ({ signal }) => listGroupChats(workspaceId, { limit: GROUP_CHATS_LIMIT, archived, signal }),
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** What the person may do with a workspace's group chats. `read`: it is a
 *  shared workspace and the deployment has them. `create`: they may use bots
 *  there and its managers let members bring them, which making one needs. */
interface GroupChatAccess {
  read: boolean;
  create: boolean;
}

export function useGroupChatAccess(workspaceId: string | null | undefined): GroupChatAccess {
  const access = useBotsInSharedAccess();
  const entry = useSharedEntry(workspaceId);
  const read = access.read && !!entry;
  return { read, create: read && access.act && !!entry?.shared.member_bots };
}

const NO_CHATS: GroupChat[] = [];

/** The workspace's first page of group chats, newest activity first; the
 *  archived ones with `archived`. */
export function useGroupChats(workspaceId: string | null | undefined, { archived = false, enabled = true } = {}) {
  const { read } = useGroupChatAccess(workspaceId);
  const query = useQuery({ ...groupChatsQuery(workspaceId ?? '', archived), enabled: read && enabled && !!workspaceId });
  return {
    chats: query.data?.threads ?? NO_CHATS,
    total: query.data?.total ?? query.data?.threads.length ?? 0,
    isPending: read && enabled && query.isPending,
    isError: query.isError,
    refetch: query.refetch,
  };
}

/** Makes a group chat; its row joins the workspace's lists at once. */
export function useCreateGroupChat(workspaceId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (title: string) => createGroupChat(workspaceId, title),
    onSuccess: (thread: Thread) => {
      const row: GroupChat = { bot_count: 0, last_post: null, ...thread, workspace_id: thread.workspace_id ?? workspaceId, group_chat: true };
      insertOptimisticThread(queryClient, row);
      queryClient.setQueryData(queryKeys.threads.detail(row.thread_id), row);
      void queryClient.invalidateQueries({ queryKey: queryKeys.threads.groupChatsIn(workspaceId) });
    },
  });
}

/** Whether the row has a message the reader has not read: its newest
 *  message is past their cursor. The cursors are what a read moves in the
 *  cache, so they win over the server's `unseen` once both are there. */
export function groupChatUnread(chat: Pick<GroupChat, 'unseen' | 'latest_run_seq' | 'last_seen_run_seq'>): boolean {
  if (typeof chat.latest_run_seq === 'number') return chat.latest_run_seq > (chat.last_seen_run_seq ?? 0);
  return !!chat.unseen;
}

/** The row's unread mark, which the chat open on screen never shows. */
export function useGroupChatUnread(chat: Pick<GroupChat, 'thread_id' | 'unseen' | 'latest_run_seq' | 'last_seen_run_seq'>): boolean {
  const open = useSyncExternalStore(subscribeThreadLifecycle, () => getActiveThreadId() === chat.thread_id);
  return !open && groupChatUnread(chat);
}
