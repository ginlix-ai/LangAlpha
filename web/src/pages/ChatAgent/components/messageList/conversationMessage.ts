/**
 * A bot's message in its own conversation: a `send_message` call with no
 * target, whose text argument is the message. The call is the record, so the
 * transcript draws it from the call wherever the call is (live, replayed, in
 * a fork), and the server's `conversation_message` artifact on its result
 * says it was posted. Before the result lands only a bot's conversation reads
 * an untargeted call as a message, since elsewhere the same call is a send to
 * the chat app the turn came from.
 *
 * A message may quote an earlier one of the conversation: the artifact names
 * it, and `quotedOriginal` finds it among the messages loaded.
 */
import type { CallDraft, ConversationQuote } from '@/types/chat';
import type { AnchorPart } from '../../utils/scrollDom';
import { readSentElsewhere } from '../messaging/elsewhere';
import { MESSAGE_TOOL } from '../../session/stream/toolCallChunks';
import type { ToolCallData } from './activityTypes';
import { isReportRow, isSteeringUserMessage, opensTurn, personOpens, type MessageLike } from './messagePredicates';
import { turnSpans, type ProjectedMessage } from './turnProjection';
import type { ToolCallProcessRecord } from './types';

/** The artifact type of a message posted in the conversation. */
const CONVERSATION_MESSAGE = 'conversation_message';

/** The parts of a reply what it posted is read from. */
export interface ReplyRecord {
  contentSegments?: unknown;
  toolCallProcesses?: unknown;
  callDrafts?: unknown;
  content?: unknown;
}

/**
 * A send toward the reply's conversation. `confirmed`: the server answered it
 * as posted. `provisional`: a call still waiting on that answer. `writing`: a
 * call still being written. Only a bot's conversation draws the last two as
 * messages. A send to a chat app (one with a target), one the server refused
 * (empty, too long) or one a stop or failure cut off before its answer is
 * none: it keeps its tool row.
 */
export interface ReplyPost {
  /** The call's id, which a call being written already has. */
  key: string;
  text: string;
  state: 'confirmed' | 'provisional' | 'writing';
  /** What a confirmed message quotes, as the server's answer names it. */
  quote?: ConversationQuote;
}

/** What a reply posted in its conversation. */
export interface ReplyPosts {
  /** Every send, in call order, those still being written last. */
  sends: readonly ReplyPost[];
  /** The messages the server confirmed, in call order. */
  said: readonly string[];
}

const targeted = (target: unknown): boolean => typeof target === 'string' && target.trim() !== '';

/** A conversation message's block key, by its call (or its draft's key). The
 *  block's element carries it as `data-said`, where a quote's jump lands. */
export function conversationMessageKey(callKey: string): string {
  return `said-${callKey}`;
}

const index = (value: unknown): number | null => (typeof value === 'number' && Number.isInteger(value) && value >= 0 ? value : null);

/** The quote a `conversation_message` artifact carries, or null for none or
 *  one that names no author or number. The call's own `quote` argument is an
 *  address no person reads, so the drawing comes from the artifact alone. */
export function readConversationQuote(artifact: unknown): ConversationQuote | null {
  const raw = (artifact as { quote?: unknown } | null | undefined)?.quote;
  if (!raw || typeof raw !== 'object') return null;
  const { number, author, text, turn_index: turn, request_key: requestKey } = raw as Record<string, unknown>;
  const n = index(number);
  if ((author !== 'user' && author !== 'bot') || n === null) return null;
  return {
    number: n,
    author,
    text: typeof text === 'string' ? text : '',
    turn_index: index(turn),
    request_key: typeof requestKey === 'string' && requestKey ? requestKey : null,
  };
}

/** What `quotedOriginal` reads of a message. */
export interface QuotableMessage extends MessageLike {
  id?: unknown;
  turnIndex?: unknown;
  requestKey?: unknown;
  toolCallProcesses?: unknown;
}

/**
 * Where a quote's original is among `messages`: the message, and for a bot's
 * the send in it (`part`). A bot's message is the send whose own artifact
 * has the quote's number; a call id is no identity, since providers reuse
 * them across turns. A person's is the one with the quote's request key, or
 * else the one that opens its turn. Null when it is not loaded.
 */
export function quotedOriginal(
  messages: readonly QuotableMessage[],
  quote: ConversationQuote,
): { id: string; part?: AnchorPart } | null {
  for (const m of messages) {
    if (typeof m.id !== 'string') continue;
    if (quote.author === 'bot') {
      if (m.role !== 'assistant') continue;
      for (const [call, proc] of Object.entries((m.toolCallProcesses ?? {}) as Record<string, ToolCallProcessRecord | undefined>)) {
        const artifact = proc?.toolName === MESSAGE_TOOL ? proc.toolCallResult?.artifact as { type?: unknown; number?: unknown } | undefined : undefined;
        if (artifact?.type === CONVERSATION_MESSAGE && artifact.number === quote.number) {
          return { id: m.id, part: { said: conversationMessageKey(call) } };
        }
      }
    } else if (quote.request_key !== null ? m.role === 'user' && m.requestKey === quote.request_key
      : quote.turn_index !== null && m.turnIndex === quote.turn_index && opensTurn(m)) {
      return { id: m.id };
    }
  }
  return null;
}

function sendOf(key: string, proc: ToolCallProcessRecord | undefined): ReplyPost | null {
  if (!proc || proc.toolName !== MESSAGE_TOOL) return null;
  const args = (proc.toolCall as ToolCallData | undefined)?.args as Record<string, unknown> | undefined;
  const text = typeof args?.text === 'string' ? args.text : '';
  if (!text.trim() || targeted(args?.target)) return null;
  const artifact = proc.toolCallResult?.artifact as { type?: unknown } | undefined;
  if (artifact?.type === CONVERSATION_MESSAGE) return { key, text, state: 'confirmed', quote: readConversationQuote(artifact) ?? undefined };
  // Waiting only while the call runs: a turn's end closes its open rows, and a
  // replay never opens one, so a call settled unanswered never posted.
  return !proc.toolCallResult && proc.isInProgress === true ? { key, text, state: 'provisional' } : null;
}

/** `replyPosts` over a reply's parts, for a caller holding them rather than
 *  its record (the block builder). */
export function readPosts(
  segments: readonly { type?: string; toolCallId?: string; order?: number }[] | undefined,
  procs: Record<string, ToolCallProcessRecord> | undefined,
  drafts: Record<string, CallDraft> | undefined,
): ReplyPosts {
  const sends: Array<ReplyPost & { order: number }> = [];
  for (const s of segments ?? []) {
    const send = s.type === 'tool_call' && s.toolCallId ? sendOf(s.toolCallId, procs?.[s.toolCallId]) : null;
    if (send) sends.push({ ...send, order: s.order ?? 0 });
  }
  sends.sort((a, b) => a.order - b.order);
  const all: ReplyPost[] = sends.map(({ key, text, state, quote }) => ({ key, text, state, quote }));
  // A call being written has no record yet. Once a target opens in it, it
  // goes to a chat app and is no message, though its text may have drawn as
  // one already; landed, it draws as its tool row.
  for (const [key, draft] of Object.entries(drafts ?? {})) {
    if (draft.tool !== MESSAGE_TOOL || procs?.[key] || draft.target !== null || !draft.text?.trim()) continue;
    all.push({ key, text: draft.text, state: 'writing' });
  }
  return { sends: all, said: all.flatMap((s) => (s.state === 'confirmed' ? [s.text] : [])) };
}

/** Kept per record and checked against the parts it was read from, since a
 *  subagent's handlers assign new parts onto the record they have. */
const postsByReply = new WeakMap<object, { segments: unknown; procs: unknown; drafts: unknown; posts: ReplyPosts }>();

/** What a reply posted in its conversation. The same object for as long as
 *  the reply's parts are, so a cache can key on `said`. */
export function replyPosts(reply: ReplyRecord): ReplyPosts {
  const hit = postsByReply.get(reply);
  if (hit && hit.segments === reply.contentSegments && hit.procs === reply.toolCallProcesses && hit.drafts === reply.callDrafts) {
    return hit.posts;
  }
  const posts = readPosts(
    reply.contentSegments as Array<{ type?: string; toolCallId?: string; order?: number }> | undefined,
    reply.toolCallProcesses as Record<string, ToolCallProcessRecord> | undefined,
    reply.callDrafts as Record<string, CallDraft> | undefined,
  );
  postsByReply.set(reply, { segments: reply.contentSegments, procs: reply.toolCallProcesses, drafts: reply.callDrafts, posts });
  return posts;
}

/** What a reply said to the person: the messages it posted, in order, or null
 *  where its own prose is what it said. Copy, the minimap and the file deck
 *  read a reply through one. */
export type ReplySaid = (reply: ReplyRecord) => readonly string[] | null;

/** A reply anywhere but a bot's conversation: what it posted, if it posted
 *  (a fork of one), else its prose. */
export const ownSaid: ReplySaid = (reply) => {
  const { said } = replyPosts(reply);
  return said.length ? said : null;
};

/** Who speaks in a bot's conversation, read off its transcript. */
export interface ConversationVoice {
  /** The replies whose prose is work, kept shut with it and never a bubble. */
  workProse: ReadonlySet<object>;
  /** The turns that draw nothing of their own: they posted no message, and
   *  their prose is work. */
  silentTurns: ReadonlySet<number>;
  /** The turns that draw nothing: settled ones the server said so of
   *  (`postedNothing`), and a running one the server started that has
   *  posted nothing so far. The chat leaves them out (`planBotRows`), but
   *  for the rows that stand in them (`standsInQuietTurn`): another agent's
   *  message that began or reached one still shows. One
   *  that sent a message elsewhere is none of them in a bot's chat, which
   *  draws that message and the way to its work. */
  unposted: ReadonlySet<number>;
  /** What a reply said: what it posted alone where its prose is work, which
   *  may then be nothing. */
  said: ReplySaid;
  /** What a turn whose prose is work said, across every reply a steer split
   *  it into: its messages in order, one paragraph apart. Undefined for any
   *  other turn, whose replies each say their own. */
  turnSaid: (turn: number) => string | undefined;
}

const NO_VOICE: ConversationVoice = {
  workProse: new Set(), silentTurns: new Set(), unposted: new Set(), said: ownSaid, turnSaid: () => undefined,
};

/** A reply posting, or about to: a send the server confirmed or has yet to
 *  answer. One still being written does not count yet. */
const postsHere = (reply: ReplyRecord): boolean => replyPosts(reply).sends.some((s) => s.state !== 'writing');

/** A reply that said something elsewhere, which a bot's chat draws in full. */
function sentElsewhere(reply: ReplyRecord): boolean {
  const procs = reply.toolCallProcesses as Record<string, ToolCallProcessRecord> | undefined;
  return Object.values(procs ?? {}).some((proc) => proc.toolName === MESSAGE_TOOL && readSentElsewhere(
    proc.toolCallResult?.artifact as Record<string, unknown> | undefined,
    (proc.toolCall as ToolCallData | undefined)?.args as Record<string, unknown> | undefined,
  ) !== null);
}

/** Any view but a bot's own chat (a share, a bot's former conversation): each
 *  reply speaks in its own words, and the only turns that draw nothing are
 *  the settled ones the server stamped (`postedNothing`), since that verdict
 *  is the turn's and not the view's. An ordinary thread carries no stamp. */
export function threadVoice(projected: readonly ProjectedMessage[]): ConversationVoice {
  const unposted = new Set<number>();
  for (const [turn, { replies }] of turnSpans(projected)) {
    const bubbles = replies.map((at) => projected[at].message);
    if (verdictOf(bubbles) === true && !bubbles.some(postsHere)) unposted.add(turn);
  }
  return unposted.size ? { ...NO_VOICE, unposted } : NO_VOICE;
}

/** The turns holding a message the server confirmed posted, and in a bot's
 *  chat (`elsewhere`) one sent elsewhere, which it draws as a message too.
 *  Nothing folds one away: not a quiet ending, not a silent turn. */
export function postedTurns(projected: readonly ProjectedMessage[], elsewhere = false): ReadonlySet<number> {
  const turns = new Set<number>();
  for (const { message, turnIndex } of projected) {
    if (turnIndex !== null && message.role === 'assistant'
      && (replyPosts(message).said.length || (elsewhere && sentElsewhere(message)))) turns.add(turnIndex);
  }
  return turns;
}

/** The turns a message of the person's reached while they ran: a steer, sent
 *  or taken in. Such a turn answers the person, whoever started it. */
function personSteered(projected: readonly ProjectedMessage[]): Set<number> {
  const turns = new Set<number>();
  for (const { message, turnIndex } of projected) {
    if (turnIndex !== null && isSteeringUserMessage(message) && !isReportRow(message)) turns.add(turnIndex);
  }
  return turns;
}

/** What the server said of a settled turn, on its replay or its run's
 *  `run_end`: true when the chat draws nothing of it. Undefined for a turn
 *  still running, or one the server has not said that of. */
function verdictOf(bubbles: readonly ReplyRecord[]): boolean | undefined {
  for (const bubble of bubbles) {
    const said = (bubble as { postedNothing?: unknown }).postedNothing;
    if (typeof said === 'boolean') return said;
  }
  return undefined;
}

/**
 * In a bot's conversation the person reads what the bot posts. A reply's own
 * prose stands as a bubble only in the fallback: on a turn the person is in
 * that posted nothing. A turn that has ended draws by what the server said of
 * it (`postedNothing`, from its replay or its run's `run_end`): one it stamped
 * draws nothing, any other is the person's. The server decides this once, so
 * the turn draws the same the moment it ends, after a reload, and as the
 * unseen mark and push announced it.
 *
 * Only a turn still running is read off the transcript: one the person sent
 * (`personOpens`) or steered is theirs, as is a resume after they answered a
 * pause (`resumesPause`), which the server never keeps quiet; one the server
 * posted (a wake, a report-back, another agent's message, a restart's resume)
 * has no one to answer, so its prose is work until its end says otherwise.
 * Only that reading follows the bot's current setting: one that answers in
 * one message (`sendsMessages` false) speaks in its prose. It is read from the
 * turn's opener, which is there before its reply streams, so a reply is never
 * drawn as a bubble and then taken back while it runs.
 *
 * Whether a turn posted is read over all its replies, since a steer or a
 * reconnect splits one. A resume carries on the turn before it, so what that
 * turn posted counts as posted.
 */
export function conversationVoice(
  projected: readonly ProjectedMessage[],
  { sendsMessages = true }: { sendsMessages?: boolean } = {},
): ConversationVoice {
  const spans = turnSpans(projected);
  const steered = personSteered(projected);
  const postedBy = new Map<number, boolean>();
  const workProse = new Set<object>();
  const workTurns = new Map<number, readonly ReplyRecord[]>();
  const silentTurns = new Set<number>();
  const unposted = new Set<number>();
  for (const turn of [...spans.keys()].sort((a, b) => a - b)) {
    const { opener, replies } = spans.get(turn)!;
    const bubbles = replies.map((at) => projected[at].message);
    const verdict = verdictOf(bubbles);
    const resumes = opener === null && bubbles.some((m) => m.resumesPause === true);
    const person = verdict !== undefined ? !verdict
      : !sendsMessages || steered.has(turn) || (opener !== null ? personOpens(projected[opener].message)
        // A resume, or a send that drew no message of its own (the welcome's kickoff).
        : resumes || bubbles.some((m) => m.hiddenOpener === true));
    const ownPosts = bubbles.some(postsHere);
    const posted = ownPosts || (sendsMessages && resumes && !!postedBy.get(turn - 1));
    postedBy.set(turn, posted);
    if (!person && !ownPosts && !bubbles.some(sentElsewhere)) unposted.add(turn);
    if (person && !posted) continue;
    for (const bubble of bubbles) workProse.add(bubble);
    workTurns.set(turn, bubbles);
    if (!ownPosts) silentTurns.add(turn);
  }
  return {
    workProse,
    silentTurns,
    unposted,
    said: (reply) => (workProse.has(reply) ? replyPosts(reply).said : ownSaid(reply)),
    turnSaid: (turn) => workTurns.get(turn)?.flatMap((reply) => replyPosts(reply).said).join('\n\n'),
  };
}
