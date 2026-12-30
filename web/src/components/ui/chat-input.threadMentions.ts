/**
 * A thread the person named with `@`. The draft holds a token that reads as
 * its title, and the message carries the link an agent writes for a thread
 * itself, `[Launch plan](/chat/t/launch-plan-4821)`: the agent reads the title
 * beside the reference its tools take, and the sent message draws the same chip.
 */
import { mapOutsideCode } from '@/pages/ChatAgent/utils/markdownSegments';
import { isThreadHandle } from '@/pages/ChatAgent/utils/threadHandleShape';
import { FILL_TAIL, mintToken } from './chat-input.tokens';
import type { ThreadMention } from './chat-input.types';

/** What a link shows of a title at most; an untitled thread's is its first message. */
const TITLE_MAX = 80;

/** A thread's id, for one with no handle. */
const UUID = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

/** The whole of a link to a thread and nothing after its reference, which is all
 *  the composer writes. An escaped bracket opens none, and a title is bounded
 *  well past `TITLE_MAX`, so a run of brackets is not read again from each. */
const LINK = /(?<!\\)\[((?:\\.|[^\\[\]\n]){1,300})\]\(\/chat\/t\/([A-Za-z0-9]+(?:-[A-Za-z0-9]+)*)\)/g;

/** What names a thread in a message. */
type NamedThread = Pick<ThreadMention, 'ref' | 'title'>;

/** The mention of a thread, its token none of `taken` or `left` (`mintToken`). */
export function threadMention({ ref, title, workspaceId }: NamedThread & { workspaceId?: string }, taken: readonly string[] = [], left: readonly string[] = []): ThreadMention {
  const line = Array.from(title.replace(/\s+/g, ' ').trim());
  const shown = line.length > TITLE_MAX ? `${line.slice(0, TITLE_MAX - 1).join('')}…` : line.join('') || ref;
  return {
    kind: 'thread',
    ref,
    title: shown,
    token: mintToken(shown, taken, left, FILL_TAIL),
    ...(workspaceId ? { workspaceId } : {}),
  };
}

export const formatThreadLink = ({ ref, title }: NamedThread): string => `[${title.replace(/[\\[\]]/g, '\\$&')}](/chat/t/${ref})`;

/** `text` with each thread link in it rewritten, code left as it was typed.
 *  `at` is where in `text` the link stands. */
export function rewriteThreadLinks(text: string, rewrite: (thread: NamedThread, link: string, at: number) => string): string {
  if (!text.includes('](/chat/t/')) return text;
  return mapOutsideCode(text, (prose, from) => prose.replace(LINK, (link, title: string, ref: string, at: number) => (
    isThreadHandle(ref) || UUID.test(ref) ? rewrite({ ref, title: title.replace(/\\([\\[\]])/g, '$1') }, link, from + at) : link
  )));
}
