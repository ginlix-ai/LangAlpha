/**
 * How a group chat lays its messages out, as a bot's chat groups its own: a
 * time over the first message and after each pause of a few minutes or change
 * of local day, and a run of one sender's messages between them under one
 * picture and name.
 */
import { localDayStart } from '@/lib/format';
import type { ThreadPost } from '@/types/bots';
import { BOT_TIME_GAP_MS } from '../messageList/botTurnWork';

interface GroupRow<P extends ThreadPost = ThreadPost> {
  post: P;
  /** A time drawn over it, where a pause or a new day starts here. */
  dividerAt: number | null;
  /** Follows another message of its sender's with no time between: their
   *  picture and name over the first stand for it. Never one about a place in
   *  a file, whose name line says so. */
  continues: boolean;
}

/** Who wrote it: a person, or one bot. */
function senderOf(post: ThreadPost): string {
  const { author } = post;
  return author.kind === 'bot' ? `bot:${author.bot_id ?? author.bot_handle ?? author.bot_name ?? ''}:${author.user_id}` : `member:${author.user_id}`;
}

export function groupRows<P extends ThreadPost>(posts: readonly P[]): GroupRow<P>[] {
  const rows: GroupRow<P>[] = [];
  let previousAt: number | undefined;
  let previousSender: string | null = null;
  for (const post of posts) {
    const parsed = Date.parse(post.created_at);
    const at = Number.isFinite(parsed) ? parsed : undefined;
    let dividerAt: number | null = null;
    if (at !== undefined && (previousAt === undefined || at - previousAt >= BOT_TIME_GAP_MS || localDayStart(at) !== localDayStart(previousAt))) {
      dividerAt = at;
    }
    const sender = senderOf(post);
    rows.push({ post, dividerAt, continues: dividerAt === null && sender === previousSender && !post.spot });
    if (at !== undefined && (previousAt === undefined || at > previousAt)) previousAt = at;
    previousSender = sender;
  }
  return rows;
}
