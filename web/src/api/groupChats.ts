/**
 * Group chats of a shared workspace: made with a title, listed apart from the
 * workspace's other threads (which never carry them), read up to a message.
 */
import { api } from '@/api/client';
import type { Thread } from '@/types/api';
import type { GroupChatsResponse } from '@/types/groupChats';

/** Makes a group chat. 403 `member_bots_off` while the workspace keeps
 *  members' bots out, 403 `bots_off` for someone who may not use bots there. */
export async function createGroupChat(workspaceId: string, title: string): Promise<Thread> {
  const { data } = await api.post<Thread>('/api/v1/threads', { workspace_id: workspaceId, title, group_chat: true });
  return data;
}

/** A workspace's group chats, newest activity first. */
export async function listGroupChats(
  workspaceId: string,
  { limit, offset = 0, archived = false, signal }: { limit: number; offset?: number; archived?: boolean; signal?: AbortSignal },
): Promise<GroupChatsResponse> {
  const params: Record<string, string | number | boolean> = { workspace_id: workspaceId, group_chats: true, limit, offset };
  if (archived) params.archived = true;
  const { data } = await api.get<GroupChatsResponse>('/api/v1/threads', { params, signal });
  return { threads: data.threads ?? [], total: data.total };
}

/** The reader has read the chat up to `postId`, its newest message they saw.
 *  Answers the cursors, as a thread's read does. */
export async function markGroupChatRead(threadId: string, postId: string): Promise<{ last_seen_run_seq: number; latest_run_seq: number }> {
  const { data } = await api.post<{ last_seen_run_seq: number; latest_run_seq: number }>(
    `/api/v1/threads/${encodeURIComponent(threadId)}/seen`,
    { post_id: postId },
  );
  return data;
}
