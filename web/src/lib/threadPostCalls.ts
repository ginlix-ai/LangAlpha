/**
 * The bots at work in a group chat, as the cache keeps them: the calls whose
 * bots have yet to finish, whoever made them. The server's list is read again
 * every few seconds while there is one, so a turn that fails or is stopped
 * leaves it too. What the feed and a send bring is put in at once: a call as
 * its message lands, and its end as the bot's answer does.
 */
import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import type { ThreadPost, ThreadPostCall } from '@/types/bots';

export interface OpenCalls {
  calls: ThreadPostCall[];
  /** A bot just answered: its turn may go on past that, so the server is
   *  asked once more. */
  askAgain?: boolean;
}

/** The message whose comments a call made in `post` is answered in. */
const answeredIn = (post: ThreadPost): string | null =>
  post.parent_id ?? (post.spot?.root_post_id === post.post_id ? post.post_id : null);

/** A post that landed: a member's call opens, a bot's words close that bot's there. */
export function noteCall(qc: QueryClient, threadId: string, post: ThreadPost): void {
  const { author, to_bot: called } = post;
  if (author.kind === 'member' && !called) return;
  const filters = { queryKey: queryKeys.threadPosts.calls(threadId), exact: true };
  const was = qc.getQueryData<OpenCalls>(filters.queryKey);
  if (!was) {
    // A first read on its way may have been answered before this post.
    void qc.invalidateQueries(filters);
    return;
  }
  // A read on its way says what was true before this post.
  void qc.cancelQueries(filters);
  const place = answeredIn(post);
  if (author.kind === 'bot') {
    const calls = was.calls.filter((c) => c.bot.bot_id !== author.bot_id || c.answered_in !== place);
    qc.setQueryData<OpenCalls>(filters.queryKey, { calls, askAgain: true });
  } else if (called && !was.calls.some((c) => c.post_id === post.post_id)) {
    const call: ThreadPostCall = { post_id: post.post_id, answered_in: place, bot: called, state: 'working', since: post.created_at };
    qc.setQueryData<OpenCalls>(filters.queryKey, { calls: [...was.calls, call] });
  }
}

/** One per bot, its earliest call's time, waiting where any of them is. */
export function botsAtWork(calls: readonly ThreadPostCall[]): ThreadPostCall[] {
  const byBot = new Map<string, ThreadPostCall>();
  for (const call of calls) {
    const first = byBot.get(call.bot.bot_id);
    if (!first) byBot.set(call.bot.bot_id, call);
    else if (call.state === 'waiting' && first.state !== 'waiting') byBot.set(call.bot.bot_id, { ...first, state: 'waiting' });
  }
  return [...byBot.values()];
}
