/**
 * What the cache already knows of a thread's kind: a group chat, when its
 * detail says so or a group chat list holds it; another thread, when its
 * detail or any other thread list holds it; null when nothing read says.
 */
import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { threadRowsOf } from '@/lib/threadListCache';
import { isGroupChatsKey } from '@/lib/threadRowActions';
import type { Thread } from '@/types/api';

export function knownThreadKind(qc: QueryClient, threadId: string | null | undefined): 'group_chat' | 'thread' | null {
  if (!threadId) return null;
  const detail = qc.getQueryData<Thread>(queryKeys.threads.detail(threadId));
  if (detail) return detail.group_chat ? 'group_chat' : 'thread';
  let kind: 'group_chat' | 'thread' | null = null;
  for (const query of qc.getQueryCache().findAll({ queryKey: queryKeys.threads.all })) {
    if (!threadRowsOf(query.state.data).some((row) => row.thread_id === threadId)) continue;
    if (isGroupChatsKey(query.queryKey)) return 'group_chat';
    kind = 'thread';
  }
  return kind;
}

export function knownGroupChat(qc: QueryClient, threadId: string | null | undefined): boolean {
  return knownThreadKind(qc, threadId) === 'group_chat';
}
