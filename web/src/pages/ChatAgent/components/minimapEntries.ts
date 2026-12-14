import { registerAuthReset } from '@/lib/authResets';
import { clip, flattenMarkdown } from '@/lib/plainLine';
import type { Attachment } from '@/types/sse';
import type { MessageRecord } from './messageList/types';
import { replyText, userMessageText } from './messageList/messageText';
import { ownSaid, type ReplySaid } from './messageList/conversationMessage';
import { isReportRow } from './messageList/messagePredicates';
import { sentMessageWords } from './messageList/sentMessage';

export interface TurnEntry {
  id: string;
  /** Empty when the send carried no text and no attachment names. */
  prompt: string;
  reply: string;
  /** The newest turn is in flight and has produced no reply text yet. */
  pending: boolean;
}

export const PROMPT_MAX = 140;
export const REPLY_MAX = 280;
// Raw markdown read per message before flattening. The card only ever shows
// the head, so the tail never earns its regex passes; the slack covers markup
// (fences, link targets) that is longer than the text it wraps.
const RAW_SLACK = 4;

// Flattened text per settled message. Settled messages keep their object
// identity across streamed chunks (the store maps untouched entries through),
// so a thread's history is flattened once, not once per token.
const flatCache = new WeakMap<object, string>();
// The same for a reply read by what it posted (`ReplySaid`), which a bot's
// conversation can read off a message the cache above holds as prose.
const postsFlatCache = new WeakMap<object, string>();

// The last flattening, keyed by its input. A streaming reply is a new object
// on every chunk, so the per-message cache below cannot hold it; but the
// preview reads only its head, which stops changing once it is longer than
// the preview, so the same input arrives chunk after chunk. It is a reply's
// text, so a sign-out or account switch empties it.
let lastMarkdown: string | null = null;
let lastPlain = '';
registerAuthReset(() => {
  lastMarkdown = null;
  lastPlain = '';
});

/** One line of prose for the hover card. Fenced code is dropped in favour of the prose around it, unless the message is nothing but code, in which case the code text is the preview. */
export function plainText(markdown: unknown): string {
  if (typeof markdown !== 'string') return '';
  if (markdown === lastMarkdown) return lastPlain;
  const prose = flattenMarkdown(markdown.replace(/```[\s\S]*?(```|$)/g, ' '));
  lastPlain = prose || flattenMarkdown(markdown.replace(/```[^\n]*/g, ' '));
  lastMarkdown = markdown;
  return lastPlain;
}

// `raw` is a producer, not a string: a settled message must cost nothing on a
// cache hit, and building the raw text at the call site would sort and join
// every prior message's segments once per streamed chunk. It takes the length
// the preview reads, so a streaming reply is read to its head, not in full.
function flatOf(message: MessageRecord, raw: (limit: number) => string, max: number, cache = flatCache): string {
  const settled = !message.isStreaming;
  if (settled) {
    const hit = cache.get(message);
    if (hit !== undefined) return hit;
  }
  const flat = plainText(raw(max * RAW_SLACK).slice(0, max * RAW_SLACK));
  if (settled) cache.set(message, flat);
  return flat;
}

function promptOf(message: MessageRecord): string {
  const text = flatOf(message, () => sentMessageWords(userMessageText(message)), PROMPT_MAX);
  if (text) return clip(text, PROMPT_MAX);
  const attachments = message.attachments as Attachment[] | undefined;
  const names = (attachments ?? []).map((a) => a.name).filter(Boolean);
  return clip(names.join(', '), PROMPT_MAX);
}

export function entriesEqual(prev: TurnEntry[], next: TurnEntry[]): boolean {
  return (
    next.length === prev.length &&
    next.every((e, i) => {
      const p = prev[i];
      return e.id === p.id && e.prompt === p.prompt && e.reply === p.reply && e.pending === p.pending;
    })
  );
}

/**
 * One entry per prompt-and-reply pair. Consecutive user bubbles with no
 * assistant between them are one entry: steering drains as a batch, so
 * everything queued during a single tool call is delivered together and
 * answered by one continuation. Splitting them would leave every prompt but
 * the last showing a card with nothing under it, permanently.
 *
 * A send that failed is the exception at every step. It gets its own tick in
 * transcript order, joins no batch and takes no follower, and never claims the
 * continuation that lands under it: the agent was never given it, so a reply
 * below it answers the last message that was actually delivered. It is never
 * pending either, since the turn still running is the one above it.
 */
const failedSend = (m: MessageRecord): boolean => !!(m as { queueError?: unknown }).queueError;

type Draft = { id: string; prompts: string[]; reply: string; answered: boolean; failed: boolean };

/** A reply's preview is what it said (`said`): in a bot's conversation, often
 *  what it posted alone. */
export function buildEntries(messages: MessageRecord[], turnInFlight: boolean, said: ReplySaid = ownSaid): TurnEntry[] {
  const drafts: Draft[] = [];
  // The delivered entry replies attach to, which a failed send in between does
  // not displace.
  let open: Draft | null = null;

  for (const m of messages) {
    // A report-back's row has no prompt to show, so its reply joins the entry
    // above, as it did while the row was hidden.
    if (isReportRow(m)) continue;
    if (m.role === 'user') {
      if (failedSend(m)) {
        drafts.push({ id: String(m.id), prompts: [promptOf(m)], reply: '', answered: false, failed: true });
        continue;
      }
      // The batch keeps the first bubble's id, so its tick lands the reader at
      // the top of what they said rather than in the middle of it.
      if (open && !open.answered) {
        open.prompts.push(promptOf(m));
        continue;
      }
      open = { id: String(m.id), prompts: [promptOf(m)], reply: '', answered: false, failed: false };
      drafts.push(open);
    } else if (m.role === 'assistant' && open) {
      open.answered = true;
      const cache = said(m) ? postsFlatCache : flatCache;
      open.reply += flatOf(m, (limit) => replyText(m, said, limit), REPLY_MAX, cache) + ' ';
    }
  }

  const entries = drafts.map((d) => ({
    id: d.id,
    prompt: clip(d.prompts.filter(Boolean).join(' · '), PROMPT_MAX),
    reply: clip(d.reply.trim(), REPLY_MAX),
    pending: false,
  }));
  for (let i = drafts.length - 1; turnInFlight && i >= 0; i--) {
    if (drafts[i].failed) continue;
    if (entries[i].reply === '') entries[i].pending = true;
    break;
  }
  return entries;
}
