/**
 * A file's spots in a group chat as the comment layer draws them. Each spot
 * is a chain of posts: the message about the place, carrying the anchor, then
 * the comments on it. The layer pins and lists comment records, so each
 * chain is read as one: numbered by the order the spots were opened, its
 * messages the chain's posts, a bot's as an answer, each with the files it
 * carries.
 */
import { comparePosts, listedFiles, standInId } from '@/lib/threadPosts';
import type { ArtifactComment, ArtifactCommentMessage } from '@/types/api';
import type { ThreadPost, ThreadPostFile } from '@/types/bots';
import { impliedBots } from './chainBot';
import type { SentPost } from './postSend';

/** One spot: the message that opened it, then its comments. */
interface SpotChain {
  root: ThreadPost;
  posts: ThreadPost[];
}

/** A post as a spot's message: a bot's names its bot and owner, for its name
 *  and picture; its files are drawn under its words, as in the chat. */
export interface SpotMessage extends ArtifactCommentMessage {
  bot: { bot_id: string; owner_id: string; name: string } | null;
  /** The post, which its files are read and opened through. */
  post: ThreadPost;
  /** Its files as the chat lists them, the file the spot is on left out. */
  files: readonly ThreadPostFile[];
}

/** A spot as a comment record, with the words the server read at it, for when the file no longer shows them. */
export interface SpotComment extends ArtifactComment {
  messages: SpotMessage[];
  spot_quote: string | null;
}

export const isSpotComment = (comment: ArtifactComment): comment is SpotComment => 'spot_quote' in comment;
export const isSpotMessage = (message: ArtifactCommentMessage): message is SpotMessage => 'bot' in message;

/** The spots in `posts` (any order), oldest opened first. A comment whose
 *  message is not read yet waits for it; a message with no anchor cannot be
 *  placed and is left out. */
export function spotChains(posts: readonly ThreadPost[]): SpotChain[] {
  const byRoot = new Map<string, ThreadPost[]>();
  for (const post of posts) {
    const root = post.spot?.root_post_id;
    if (!root) continue;
    const chain = byRoot.get(root);
    if (chain) chain.push(post);
    else byRoot.set(root, [post]);
  }
  const chains: SpotChain[] = [];
  for (const [rootId, chain] of byRoot) {
    const root = chain.find((p) => p.post_id === rootId);
    if (!root?.spot?.anchor) continue;
    const replies = chain.filter((p) => p !== root).sort(comparePosts);
    chains.push({ root, posts: [root, ...replies] });
  }
  return chains.sort((a, b) => comparePosts(a.root, b.root));
}

/** A post's words as its chain shows them: one that called bots by name says so. */
function shownText(post: ThreadPost, implied: boolean): string {
  const to = post.to_bots;
  // Words sent by a client that kept the handle in them carry it already.
  if (!to.length || implied || post.author.kind !== 'member' || post.text.startsWith(`@${to[0].handle}`)) return post.text;
  const handles = to.map((bot) => `@${bot.handle}`).join(' ');
  return post.text ? `${handles} ${post.text}` : handles;
}

/** The posts sent from here, whose rows keep their stand-ins' keys. */
type Sent = ReadonlyMap<string, Pick<SentPost, 'key'>>;

function spotMessage(post: ThreadPost, at: number, implied: boolean, sent: Sent | undefined): SpotMessage {
  const { author } = post;
  const bot = author.kind === 'bot'
    ? { bot_id: author.bot_id ?? '', owner_id: author.user_id, name: author.bot_name || author.bot_handle || '' }
    : null;
  return {
    message_id: sent?.get(post.post_id)?.key ?? post.post_id,
    seq: post.seq ?? at,
    author: bot ? 'agent' : 'user',
    body: shownText(post, implied),
    sent_at: post.created_at,
    request_key: null,
    thread_id: null,
    created_at: post.created_at,
    written_by: author.user_id,
    written_by_name: bot ? bot.name : author.name,
    bot,
    post,
    files: listedFiles(post) ?? [],
  };
}

/** One spot as a comment record, numbered `number` on its file, kept at `path` in the layer. */
export function spotComment({ root, posts }: SpotChain, number: number, path: string, sent?: Sent): SpotComment {
  const implied = impliedBots(null, posts);
  const last = posts[posts.length - 1];
  return {
    comment_id: root.post_id,
    artifact_id: '',
    number,
    kind: 'file',
    path,
    file_sha256: null,
    title: null,
    // Opening comments without one were left out (`spotChains`).
    anchor: root.spot!.anchor!,
    status: 'open',
    delivery: 'sent',
    thread_id: null,
    thread_title: null,
    thread_archived: false,
    created_at: root.created_at,
    updated_at: last.created_at,
    resolved_at: null,
    messages: posts.map((post, at) => spotMessage(post, at, implied.has(post.post_id), sent)),
    read_through: 0,
    // What is new is counted on the message, as in the chat.
    unread: 0,
    spot_quote: root.spot?.quote || root.spot?.label || null,
  };
}

/** Every spot on the file as comment records. A post sent from here keeps
 *  its stand-in's key, from the send's answer or, when the feed brought it
 *  first, its request key; the stand-in it replaces is left out. */
export function spotComments(posts: readonly ThreadPost[], path: string, sent?: Sent): SpotComment[] {
  const ids = new Set(posts.map((p) => p.post_id));
  let keys: Map<string, Pick<SentPost, 'key'>> | undefined;
  for (const post of posts) {
    if (sent?.has(post.post_id) || !post.request_key) continue;
    const key = standInId(post.request_key);
    if (ids.has(key)) (keys ??= new Map(sent)).set(post.post_id, { key });
  }
  const byKey = keys ?? sent;
  const claimed = new Set(posts.flatMap((p) => {
    const key = byKey?.get(p.post_id)?.key;
    return key && key !== p.post_id ? [key] : [];
  }));
  const kept = claimed.size ? posts.filter((p) => !claimed.has(p.post_id)) : posts;
  return spotChains(kept).map((chain, at) => spotComment(chain, at + 1, path, byKey));
}

/** Who wrote each post of a spot's chain, oldest first, as the bot rule reads them (`chainBotId`). */
export function spotAuthors(comment: SpotComment): Pick<ThreadPost, 'author'>[] {
  return comment.messages.map((m) => ({
    author: m.bot
      ? { kind: 'bot', user_id: m.bot.owner_id, name: null, bot_id: m.bot.bot_id }
      : { kind: 'member', user_id: m.written_by ?? '', name: m.written_by_name ?? null },
  }));
}
