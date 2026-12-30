/**
 * The bots at work in a group chat, as the cache keeps them: the calls whose
 * bots have yet to finish, whoever made them. The server's list is read again
 * every few seconds while there is one, so a turn that fails or is stopped
 * leaves it too. What the feed and a send bring is put in at once: a call as
 * its message lands, and its end as the bot's answer does. A message that
 * calls several bots opens a call for each, so a call is one bot on one
 * message (`callKey`). A call its turn was refused for (`refused`) is over:
 * the list carries it to its caller alone, for the note under their message,
 * and no read is asked again for it.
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

/** The call is still open: its bot is at work or waits. A refused one is over. */
export const isOpenCall = (call: ThreadPostCall): boolean => call.state !== 'refused';

/** One bot's call on one message, as sets of calls hold it. */
export const callKey = (postId: string, botId: string): string => `${postId}\u0000${botId}`;

/** The message whose comments a call made in `post` is answered in. */
const answeredIn = (post: ThreadPost): string | null =>
  post.parent_id ?? (post.spot?.root_post_id === post.post_id ? post.post_id : null);

/** A post that landed: a member's calls open, one per bot, and a bot's words
 *  close that bot's there. */
export function noteCall(qc: QueryClient, threadId: string, post: ThreadPost): void {
  const { author, to_bots: called } = post;
  if (author.kind === 'member' && !called.length) return;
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
    // A refusal stays: it is the caller's note, whatever the bot said to others since.
    const calls = was.calls.filter((c) => !isOpenCall(c) || c.bot.bot_id !== author.bot_id || c.answered_in !== place);
    qc.setQueryData<OpenCalls>(filters.queryKey, { calls, askAgain: true });
  } else {
    const known = new Set(was.calls.map((c) => callKey(c.post_id, c.bot.bot_id)));
    const opened = called
      .filter((bot) => !known.has(callKey(post.post_id, bot.bot_id)))
      .map((bot): ThreadPostCall => ({ post_id: post.post_id, answered_in: place, bot, state: 'working', since: post.created_at }));
    if (opened.length) qc.setQueryData<OpenCalls>(filters.queryKey, { calls: [...was.calls, ...opened] });
  }
}

/** One per bot, however many messages called it: its earliest call's time,
 *  waiting where any of them is. Bots called by one message each get theirs. */
export function botsAtWork(calls: readonly ThreadPostCall[]): ThreadPostCall[] {
  const byBot = new Map<string, ThreadPostCall>();
  for (const call of calls) {
    const first = byBot.get(call.bot.bot_id);
    if (!first) byBot.set(call.bot.bot_id, call);
    else if (call.state === 'waiting' && first.state !== 'waiting') byBot.set(call.bot.bot_id, { ...first, state: 'waiting' });
  }
  return [...byBot.values()];
}
