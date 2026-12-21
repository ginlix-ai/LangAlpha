/**
 * Which bot a comment goes to when its words call none. The app decides and
 * the send names the bot, so the server never guesses:
 *
 * 1. Under a message the writer's own bot wrote: that bot.
 * 2. Else, among a message's comments: back past the writer's own, a comment
 *    by the writer's own bot answers to that bot. A teammate's in between
 *    ends it, so talk between people calls nobody.
 * 3. A new message always needs an `@`, one about a place in the writer's
 *    own bot's file too.
 */
import { useState } from 'react';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { ThreadPost } from '@/types/bots';

type Authored = Pick<ThreadPost, 'author'>;

const ownBot = (post: Authored, userId: string): string | null =>
  (post.author.kind === 'bot' && post.author.user_id === userId ? post.author.bot_id ?? null : null);

/** The bot `userId`'s next comment on `message` goes to with no `@`, after
 *  `comments` (oldest first); null for nobody. */
export function chainBotId(message: Authored | null, comments: readonly Authored[], userId: string): string | null {
  const answered = message ? ownBot(message, userId) : null;
  if (answered) return answered;
  for (let at = comments.length - 1; at >= 0; at--) {
    const post = comments[at];
    if (post.author.kind === 'member' && post.author.user_id === userId) continue;
    return ownBot(post, userId);
  }
  return null;
}

/** The bot of `bots` `userId`'s next comment goes to with no `@`, by the
 *  rule. A bot since taken out of the chat, or that would join it, is not
 *  brought by the rule; calling it by name still does. */
export function answeringBot(
  message: Authored | null,
  comments: readonly Authored[],
  bots: readonly MentionBot[],
  userId: string | null,
): MentionBot | null {
  const id = userId ? chainBotId(message, comments, userId) : null;
  return id ? bots.find((b) => b.bot_id === id && b.mine && !b.joins) ?? null : null;
}

const NOBODY: readonly MentionBot[] = [];

/** Where a comment goes now: the bots its words call, else `answersTo` unless
 *  the writer turned it off (`quiet`) for a comment meant for people, which
 *  lasts while the box is up. */
export function useGoesTo(called: readonly MentionBot[], answersTo: MentionBot | null) {
  const [quiet, setQuiet] = useState(false);
  const toBots = called.length ? called : quiet || !answersTo ? NOBODY : [answersTo];
  return { toBots, toggle: () => setQuiet((was) => !was) };
}

/**
 * The comments that went to a bot the rules above gave them, by id, with that
 * bot: they read as written, with no `@handle` before them, as they were typed.
 * The rules give one bot, so a comment that called several named them.
 */
export function impliedBots(message: Authored | null, comments: readonly (Authored & Pick<ThreadPost, 'post_id' | 'to_bots'>)[]): Map<string, string> {
  const implied = new Map<string, string>();
  comments.forEach((post, at) => {
    const to = post.to_bots.length === 1 ? post.to_bots[0].bot_id : null;
    if (!to || post.author.kind !== 'member') return;
    if (chainBotId(message, comments.slice(0, at), post.author.user_id) === to) implied.set(post.post_id, to);
  });
  return implied;
}
