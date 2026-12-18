/**
 * Reading a group chat: its newest message on screen marks it read for the
 * reader. The rows' cursor moves at once, so the mark goes now, and the
 * server's answer settles it; a read that was lost is made again the next
 * time the chat shows a message, since its cursor is still behind.
 */
import type { QueryClient } from '@tanstack/react-query';
import { markGroupChatRead } from '@/api/groupChats';
import { refreshSharedUnreadAfterSeen } from '@/lib/sharedWorkspaceFeed';
import { patchThreadSeen } from '@/lib/threadListCache';
import type { ThreadPost } from '@/types/bots';

const inflight = new Set<string>();

export function readGroupChat(qc: QueryClient, threadId: string, post: Pick<ThreadPost, 'post_id' | 'seq'>): void {
  const key = `${threadId}:${post.post_id}`;
  if (inflight.has(key)) return;
  inflight.add(key);
  if (typeof post.seq === 'number') patchThreadSeen(qc, threadId, post.seq);
  void markGroupChatRead(threadId, post.post_id)
    .then((cursors) => {
      if (typeof cursors?.last_seen_run_seq === 'number') patchThreadSeen(qc, threadId, cursors.last_seen_run_seq);
      refreshSharedUnreadAfterSeen(qc, threadId);
    })
    .catch(() => {
      // Nothing to show: the row's mark is back on its next read, and the
      // next message shown reads the chat again.
    })
    .finally(() => inflight.delete(key));
}
