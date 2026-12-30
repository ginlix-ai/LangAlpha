import { readTurnModel } from '../../utils/runModel';
import { readSender } from '../turnSender';
import { opensTurn } from '../../components/messageList/messagePredicates';
import { reportRow, senderProvenance } from '../provenance';
import { readWaited } from '../computerWait';
import { readHomeFallback } from '../stream/turnPlacement';
import type { NotificationMessage } from '@/types/chat';
import { wakeTurnOpener, type WakeQuery } from '../wakeupEvents';
import { historyQueryKind } from './queryTypes';
import { openerMatchText, readArtifactCommentsShown } from '../../components/artifactComments/artifactCommentSend';
import type { MessageRecord, SetMessages } from '../../hooks/utils/types';
import type { PairState } from '../types';
import { historyTime, type HistoryEvent } from './historyEvent';

/** Refs passed to history user message handler. */
interface HistoryUserMessageRefs {
  recentlySentTracker: { isRecentlySent: (content: string) => boolean };
  currentMessageRef: { current: string | null };
  currentRunId?: string | null;
  newMessagesStartIndexRef: { current: number };
  [key: string]: unknown;
}

/**
 * Takes out the copy of a replayed turn that a stream left on screen without
 * marking it the replay's to replace: the reconnect was refused outright, or a
 * newer turn took the session first. With no stream writing the turn, the
 * replay's copy is the one to keep, and a run still going is streamed again
 * from its start onto the replay's empty bubble, which is then the tail.
 *
 * The copy is the turn's opener with the replayed text and turn, and the
 * replies and delivered steers under it, all of which the replay redraws. A
 * send refused before admission is no copy: it keeps the count the next send
 * takes too, so the turn's own opener is the later one, and the refused
 * question and its error stay where they are. Nor is a steer refused or not
 * yet delivered: the server never stored the one, and may have handed the
 * other back unread.
 */
function dropLiveCopy(
  prev: MessageRecord[],
  content: string,
  pairIndex: number,
  insertIndex: number,
): { rest: MessageRecord[]; removedAbove: number } {
  let opener = -1;
  for (let i = prev.length - 1; i >= 0; i--) {
    const m = prev[i];
    if (
      m.role === 'user' && !m.isHistory && !m.queued && opensTurn(m)
      && m.turnIndex === pairIndex && String(m.content ?? '').trim() === content
    ) {
      opener = i;
      break;
    }
  }
  return dropTurnFrom(prev, opener, pairIndex, insertIndex);
}

/**
 * The same for a turn that opened with no message of its own (a hidden
 * opener), whose replayed query is empty and draws no row: its copy starts at
 * the reply its send flagged. A reply the server refused before admission is
 * no copy, for the reason a refused send is none.
 */
function dropHiddenOpenerCopy(
  prev: MessageRecord[],
  pairIndex: number,
  insertIndex: number,
): { rest: MessageRecord[]; removedAbove: number } {
  const opener = prev.findLastIndex((m) => (
    m.role === 'assistant' && m.hiddenOpener === true && !m.isHistory && !m.unadmitted && m.turnIndex === pairIndex
  ));
  return dropTurnFrom(prev, opener, pairIndex, insertIndex);
}

/** Drops the live copy of turn `pairIndex` that opens at `opener` (-1 for
 *  none): the opener, and the replies and delivered steers under it. */
function dropTurnFrom(
  prev: MessageRecord[],
  opener: number,
  pairIndex: number,
  insertIndex: number,
): { rest: MessageRecord[]; removedAbove: number } {
  if (opener === -1) return { rest: prev, removedAbove: 0 };
  const drop = new Set<number>([opener]);
  for (let i = opener + 1; i < prev.length; i++) {
    const m = prev[i];
    if (m.role === 'user' && opensTurn(m)) break;
    if ((m.role === 'assistant' || m.steeringDelivered) && !m.isHistory && m.turnIndex === pairIndex) drop.add(i);
  }
  let removedAbove = 0;
  for (const i of drop) if (i < insertIndex) removedAbove++;
  return { rest: prev.filter((_, i) => !drop.has(i)), removedAbove };
}

/** A steer refused inside a turn before this one, which the reload kept. */
function refusedBefore(m: MessageRecord, turn: number): boolean {
  return m.role === 'user' && !m.isHistory && !!m.queueError && typeof m.turnIndex === 'number' && m.turnIndex < turn;
}

/**
 * The row a replayed turn opens with, or null for a HITL resume pair and a
 * message with no words and no card (`carries`). A system query, a
 * report-back's invocation, is written for the model: it shows only as the
 * label naming what it reports, and stays hidden when the row names nothing
 * (an older row, or a share's replay). A price alert or a wakeup that woke
 * the agent is written for the model too, and heads its turn as its row,
 * which still draws when it names nothing.
 * A type this build does not know is written for the model as well, so its
 * row is a fixed label with the text behind the expander.
 */
function turnOpenerRow(event: HistoryEvent, pairIndex: number, text: string, carries: boolean, timestamp: Date): MessageRecord | null {
  // Deterministic id keyed only on pairIndex (the server-side turn_index,
  // unique per turn). Earlier code suffixed `Date.now()` here as
  // speculative collision defense, but that made the same logical bubble
  // look new on every replay: with a non-deduping setMessages reducer, a
  // second replay would silently double the visible history.
  const id = `history-user-${pairIndex}`;
  const kind = historyQueryKind(event.query_type);
  const wake = kind === 'wake'
    ? wakeTurnOpener(pairIndex, event.metadata, timestamp, event.query_type as WakeQuery)
    : null;
  if (wake) return { ...wake, isHistory: true };
  if (kind === 'notice') {
    const notice: NotificationMessage = {
      id: `history-notice-${pairIndex}`, role: 'notification', variant: 'info',
      content: '', labelKey: 'chatView:chat.automatedNotice', timestamp, isHistory: true,
    };
    return text ? { ...notice, detail: text, detailKind: 'message' } : notice;
  }
  // In a shared workspace the replay names who each turn is for. A row that
  // draws its own label (a report, another agent's message) keeps that as
  // data, not a caption: it is what says whose turns a rewrite would replace.
  const sender = readSender(event.sender);
  if (kind === 'report') {
    const source = event.metadata?.report_source;
    return source ? reportRow(source, {
      id, timestamp, isHistory: true, turnIndex: pairIndex,
      ...(event.report_run_id ? { runId: event.report_run_id } : {}),
      ...(sender ? { sender } : {}),
    }) : null;
  }
  if (!text && !carries) return null;
  const row: MessageRecord = {
    id, role: 'user', content: event.content ?? '', contentType: 'text', timestamp,
    isStreaming: false, isHistory: true, turnIndex: pairIndex,
  };
  const provenance = senderProvenance(event.metadata);
  if (provenance) row.provenance = provenance;
  if (sender) row.sender = sender;
  return row;
}

/** Handles user_message events from history replay. */
export function handleHistoryUserMessage({
  event,
  pairIndex,
  assistantMessagesByPair,
  pairStateByPair,
  refs,
  setMessages,
}: {
  event: HistoryEvent;
  pairIndex: number;
  assistantMessagesByPair: Map<number, string>;
  pairStateByPair: Map<number, PairState>;
  refs: HistoryUserMessageRefs;
  setMessages: SetMessages;
}): boolean {
  const { recentlySentTracker, currentMessageRef, newMessagesStartIndexRef } = refs;

  // Check if this is a new pair (not already processed)
  if (assistantMessagesByPair.has(pairIndex)) {
    return false;
  }

  // A steer sent before its run named the turn was stamped from this view's
  // count, which may have been behind. The replay names the run's turn here,
  // ahead of the delivery that finds the steer by it.
  const runId = typeof event.run_id === 'string' ? event.run_id : null;
  const replayRunId = typeof event.open_run_id === 'string' ? event.open_run_id : runId;
  if (runId) {
    setMessages((prev: MessageRecord[]) => (
      prev.some((m) => !m.isHistory && m.steeredRunId === runId && m.turnIndex !== pairIndex)
        ? prev.map((m) => (!m.isHistory && m.steeredRunId === runId ? { ...m, turnIndex: pairIndex } : m))
        : prev
    ));
  }

  // The replay draws every turn ahead of the bubbles it kept, so a steer
  // refused in an earlier turn, which only this view holds, would sink below
  // the newest. Stepping past it leaves it under the turn it was sent in.
  setMessages((prev: MessageRecord[]) => {
    let at = newMessagesStartIndexRef.current;
    while (at < prev.length && refusedBefore(prev[at], pairIndex)) at++;
    newMessagesStartIndexRef.current = at;
    return prev;
  });

  if (!pairStateByPair.has(pairIndex)) {
    pairStateByPair.set(pairIndex, { contentOrderCounter: 0, reasoningId: null, toolCallId: null, steeringBatches: 0 });
  }

  const time = historyTime(event.timestamp);
  // Null means the writer was unknown. Older servers omit the field.
  const turnModel = event.reply_model === null
    ? undefined
    : readTurnModel(event.reply_model?.id, event.reply_model?.effort)
      ?? readTurnModel(event.metadata?.llm_model, event.metadata?.reasoning_effort);
  const messageContent = (event.content || '').trim();
  // A user's turn with no words whose stored context names the `onboarding`
  // skill opened hidden: the welcome flow's kickoff, the one send of that
  // hidden skill. Its words were the skill's instruction, which no row keeps,
  // so its reply carries the flag the live one did and the turn still offers
  // no Regenerate. Other skills ride turns the user sent: attachments alone
  // with Watch on name `market-watch`, and keep their Regenerate, since their
  // input checkpoint holds the files.
  const storedContext = event.metadata?.additional_context;
  const opensHidden = !messageContent && !event.query_type && Array.isArray(storedContext)
    && storedContext.some((ctx) => {
      const entry = ctx as { type?: unknown; name?: unknown } | null;
      return entry?.type === 'skills' && entry.name === 'onboarding';
    });

  const { attachments, widget_contexts, chart_selections } = event.metadata ?? {};
  // A card can be the whole message.
  const carries = Array.isArray(widget_contexts) && widget_contexts.length > 0;

  // An answer to a pause (an approval, a question) runs as a turn with no
  // words of its own, which names the pauses it answered.
  // A rejection's reason is stored as its words, so that turn draws a message.
  const answersPause = !event.query_type && Array.isArray(event.metadata?.hitl_interrupt_ids);
  const resumesPause = !messageContent && answersPause;

  // Whether a bot's chat draws nothing of the settled turn, as the server
  // decided it (`conversationVoice`); absent from a server before the key.
  const postedNothing = typeof event.posted_nothing === 'boolean' ? event.posted_nothing : undefined;

  // A send of file comments stores the block the agent read as its query,
  // and the note and comments the chat shows beside it. Its row shows the
  // note, and the tracker knows a view's own copy by its comments and note.
  const artifactComments = readArtifactCommentsShown(event.metadata?.artifact_comments);
  const matchText = openerMatchText(messageContent, artifactComments);

  // Check if this message was recently sent (to avoid duplicates)
  const isDuplicate = (messageContent || carries) && recentlySentTracker.isRecentlySent(matchText);

  // A turn a stream is still writing keeps its live bubbles, and the replay
  // maps onto them. Any other copy on screen gives way to the replay's below.
  // A repeat of the same words can be a separate request. Keep distinct
  // runs apart and never infer a live row's identity from the text match.
  const canReuse = !replayRunId || replayRunId === refs.currentRunId;
  if (isDuplicate && currentMessageRef.current && canReuse) {
    // Map turn_index to the streaming assistant message ID
    const liveId = currentMessageRef.current;
    assistantMessagesByPair.set(pairIndex, liveId);
    // The live turn was counted on the client; the replay names it. Every
    // live bubble that count stamped moves with it: the reply, its user
    // bubble (the turn's only one, as the replay's is dropped) and any
    // steering stamped from the reply. The user bubble also takes where a
    // Home turn ran, which a stream joined past its first frame never said.
    const homeFallback = readHomeFallback(event.metadata?.home_fallback);
    const waited = readWaited(event.metadata);
    setMessages((prev: MessageRecord[]) => {
      const counted = prev.find((m) => m.id === liveId)?.turnIndex;
      return prev.map((m) => {
        if (!(m.id === liveId || (!m.isHistory && counted !== undefined && m.turnIndex === counted))) return m;
        const placed = m.role === 'user' ? { ...(homeFallback && { homeFallback }), ...(waited && { waited }) } : null;
        const model = m.id === liveId && !m.turnModel && turnModel ? { turnModel } : null;
        return { ...m, turnIndex: pairIndex, ...placed, ...model };
      });
    });
    return true;
  }

  const userMessage = turnOpenerRow(event, pairIndex, messageContent, carries, time.timestamp);
  if (userMessage) {
    if (replayRunId) userMessage.replayRunId = replayRunId;
    if (answersPause) userMessage.resumesPause = true;
    if (time.timestampEstimated) userMessage.timestampEstimated = true;
    if (Array.isArray(attachments) && attachments.length) userMessage.attachments = attachments;
    if (Array.isArray(widget_contexts) && widget_contexts.length) userMessage.widgetSnapshots = widget_contexts;
    if (Array.isArray(chart_selections) && chart_selections.length) userMessage.chartSelections = chart_selections;

    // A Home turn that ran on the cloud stand-in, as the live frame says it.
    const homeFallback = readHomeFallback(event.metadata?.home_fallback);
    if (homeFallback) userMessage.homeFallback = homeFallback;
    const waited = readWaited(event.metadata);
    if (waited) userMessage.waited = waited;

    if (artifactComments) {
      userMessage.content = artifactComments.note;
      userMessage.artifactComments = artifactComments;
    }

    // A live attach that drew this turn's row before a reload keeps it
    // through the reload, which keeps live rows; this row, which knows its
    // turn, replaces it. A report's row is found by its run, and a wake's
    // alert row by its id, which the live one shares. Live rows sit past the
    // insert point, so it holds.
    const reportRunId = userMessage.runId;
    const rowId = userMessage.id;
    // A stream writing now may be writing this turn, with the tracker past
    // its window: its bubbles are not the replay's to take.
    const streaming = !!currentMessageRef.current;
    setMessages((prev: MessageRecord[]) => {
      const kept = prev.filter((m) => m.isHistory || (m.id !== rowId && !(reportRunId && m.runId === reportRunId)));
      const { rest, removedAbove } = streaming
        ? { rest: kept, removedAbove: 0 }
        : dropLiveCopy(kept, String(userMessage.content ?? '').trim(), pairIndex, newMessagesStartIndexRef.current);
      const insertIndex = newMessagesStartIndexRef.current - removedAbove;
      const newMessages = [
        ...rest.slice(0, insertIndex),
        userMessage,
        ...rest.slice(insertIndex),
      ];
      newMessagesStartIndexRef.current = insertIndex + 1;
      return newMessages;
    });
  } else if (!messageContent && event.query_type !== 'system' && !currentMessageRef.current) {
    // No row, so nothing above took the turn's live copy away, and the
    // placeholder below would draw the reply a second time beside it.
    setMessages((prev: MessageRecord[]) => {
      const { rest, removedAbove } = dropHiddenOpenerCopy(prev, pairIndex, newMessagesStartIndexRef.current);
      newMessagesStartIndexRef.current -= removedAbove;
      return rest;
    });
  }

  // Create assistant message placeholder. Deterministic id keyed only on
  // pairIndex — see the matching note at history-user-${pairIndex} above.
  const currentAssistantMessageId = `history-assistant-${pairIndex}`;
  assistantMessagesByPair.set(pairIndex, currentAssistantMessageId);

  const assistantMessage: MessageRecord = {
    id: currentAssistantMessageId,
    role: 'assistant',
    content: '',
    contentType: 'text',
    ...time,
    isStreaming: false,
    isHistory: true,
    turnIndex: pairIndex,
    ...(replayRunId && { replayRunId }),
    contentSegments: [],
    reasoningProcesses: {},
    toolCallProcesses: {},
    ...(turnModel && { turnModel }),
    ...(opensHidden ? { hiddenOpener: true } : {}),
    ...(resumesPause ? { resumesPause: true } : {}),
    ...(postedNothing !== undefined ? { postedNothing } : {}),
  };

  setMessages((prev: MessageRecord[]) => {
    const insertIndex = newMessagesStartIndexRef.current;
    const newMessages = [
      ...prev.slice(0, insertIndex),
      assistantMessage,
      ...prev.slice(insertIndex),
    ];
    newMessagesStartIndexRef.current = insertIndex + 1;
    return newMessages;
  });

  return true;
}
