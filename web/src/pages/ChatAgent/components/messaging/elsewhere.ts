/**
 * What a bot said somewhere other than its own chat: a message it posted in a
 * group chat, or sent to a chat app. Its chat is the whole record of the bot,
 * so it draws these in full there (`SentElsewhere`). The result's artifact
 * says it went and where; the words are the call's own.
 */
import { readThreadPostArtifact, type ThreadPostNote } from '../threadPosts/botMentionWire';
import { readMessageDelivery, type MessageDelivery } from './messageDelivery';

export type ElsewhereMessage =
  /** `fileNames` are the files the call named, for a post whose artifact lists none. */
  | { to: 'group'; text: string; post: ThreadPostNote; fileNames: string[] }
  | { to: 'app'; text: string; delivery: MessageDelivery };

/** The message a call sent elsewhere, or null for any other call, one that
 *  never went (a failed send) and one whose words are not at hand. */
export function readSentElsewhere(
  artifact: Record<string, unknown> | null | undefined,
  args: Record<string, unknown> | null | undefined,
): ElsewhereMessage | null {
  const text = typeof args?.text === 'string' ? args.text : '';
  const post = readThreadPostArtifact(artifact);
  if (post) {
    const fileNames = post.files.length ? [] : namedFiles(args?.files);
    return text.trim() || post.files.length || fileNames.length ? { to: 'group', text, post, fileNames } : null;
  }
  if (!text.trim()) return null;
  const delivery = readMessageDelivery(artifact, args);
  return delivery && delivery.status !== 'failed' ? { to: 'app', text, delivery } : null;
}

/** The names of the files a call attached, by the last part of each path. */
function namedFiles(raw: unknown): string[] {
  if (!Array.isArray(raw)) return [];
  return raw.flatMap((path: unknown) => {
    if (typeof path !== 'string') return [];
    const name = path.trim().replace(/\/+$/, '').split('/').pop();
    return name ? [name] : [];
  });
}
