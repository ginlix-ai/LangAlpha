/**
 * History replay event handlers
 * Handles events from history replay (SSE stream of past conversations)
 */

import { isToolResultFailure, toolNameOf } from '../subagents/subagentStatus';
import { ownerOfToolCall } from '../toolCallOwner';
import { isTaskAgentId } from '../../utils/agentId';
import { deriveTaskSegment, applyTaskSegment, applyLaunchReply } from '../subagents/taskSegmentBuilder';
import { deliveredEntryRow, steeringDeliveredEntries } from '../stream/steeringDelivery';
import { isDeliveredNotice, isDeliveredSteer, type DeliveredSteer } from '@/types/sse';
import type { SubagentTaskRecord, TextSegment, TurnStop } from '@/types/chat';
import type { MessageRecord, SetMessages, ToolCallRecord, ToolCallResultRecord, HtmlWidgetData } from '../../hooks/utils/types';
import type { PairState } from '../types';
import type { StructuredError } from '@/utils/rateLimitError';
import { withCallEnd } from '../stream/stopBubble';
import { widgetSegmentId } from '../stream/widgetIds';
import { historyTime, type HistoryEvent } from './historyEvent';

export { handleHistoryUserMessage } from './turnOpening';

/** Refs passed to history steering delivered handler. */
interface HistorySteeringRefs {
  newMessagesStartIndexRef: { current: number };
  [key: string]: unknown;
}

/**
 * Returns true if the event is from a subagent (agent field starts with "task:").
 */
export function isSubagentHistoryEvent(event: HistoryEvent | null | undefined): boolean {
  return isTaskAgentId(event?.agent);
}

/** Handles reasoning signal events ('start' | 'complete') in history replay. */
export function handleHistoryReasoningSignal({ assistantMessageId, signalContent, pairIndex, pairState, setMessages, eventId, elapsedMs }: {
  assistantMessageId: string;
  signalContent: string;
  pairIndex: number;
  pairState: PairState;
  setMessages: SetMessages;
  eventId?: number | null;
  elapsedMs?: number;
}): boolean {
  if (signalContent === 'start') {
    const reasoningId = `history-reasoning-${pairIndex}-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
    pairState.reasoningId = reasoningId;
    const currentOrder = eventId != null ? eventId : ++pairState.contentOrderCounter;

    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) => {
        if (msg.id !== assistantMessageId) return msg;

        const newSegments = [
          ...((msg.contentSegments as unknown[]) || []),
          {
            type: 'reasoning',
            reasoningId,
            order: currentOrder,
          },
        ];

        const newReasoningProcesses = {
          ...((msg.reasoningProcesses as Record<string, unknown>) || {}),
          [reasoningId]: {
            content: '',
            isReasoning: false, // History: already complete
            reasoningComplete: true,
            order: currentOrder,
            _completedAt: 1,
          },
        };

        return {
          ...msg,
          contentSegments: newSegments,
          reasoningProcesses: newReasoningProcesses,
        };
      })
    );
    return true;
  } else if (signalContent === 'complete') {
    if (pairState.reasoningId) {
      const reasoningId = pairState.reasoningId;
      setMessages((prev: MessageRecord[]) =>
        prev.map((msg: MessageRecord) => {
          if (msg.id !== assistantMessageId) return msg;

          const reasoningProcesses = { ...((msg.reasoningProcesses as Record<string, Record<string, unknown>>) || {}) };
          if (reasoningProcesses[reasoningId]) {
            reasoningProcesses[reasoningId] = {
              ...reasoningProcesses[reasoningId],
              isReasoning: false,
              reasoningComplete: true,
              _completedAt: 1,
              elapsedMs,
            };
          }

          return {
            ...msg,
            reasoningProcesses,
          };
        })
      );
      pairState.reasoningId = null;
    }
    return true;
  }
  return false;
}

/** Handles reasoning content chunks in history replay. */
export function handleHistoryReasoningContent({ assistantMessageId, content, pairState, setMessages }: {
  assistantMessageId: string;
  content: string;
  pairState: PairState;
  setMessages: SetMessages;
}): boolean {
  if (content && pairState.reasoningId) {
    const reasoningId = pairState.reasoningId;
    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) => {
        if (msg.id !== assistantMessageId) return msg;

        const reasoningProcesses = { ...((msg.reasoningProcesses as Record<string, Record<string, unknown>>) || {}) };
        if (reasoningProcesses[reasoningId]) {
          reasoningProcesses[reasoningId] = {
            ...reasoningProcesses[reasoningId],
            content: ((reasoningProcesses[reasoningId].content as string) || '') + content,
            isReasoning: false,
            reasoningComplete: true,
            _completedAt: 1,
          };
        }

        return {
          ...msg,
          reasoningProcesses,
        };
      })
    );
    return true;
  }
  return false;
}

/** Handles text content chunks and finish_reason in history replay. */
export function handleHistoryTextContent({ assistantMessageId, content, finishReason, stop = true, pairState, setMessages, eventId, phase }: {
  assistantMessageId: string;
  content: string;
  finishReason: string | undefined;
  /** How a stopped turn was stopped. */
  stop?: TurnStop;
  pairState: PairState;
  setMessages: SetMessages;
  eventId?: number | null;
  phase?: TextSegment['phase'];
}): boolean {
  if (content) {
    const currentOrder = eventId != null ? eventId : ++pairState.contentOrderCounter;

    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) => {
        if (msg.id !== assistantMessageId) return msg;

        const newSegments = [
          ...((msg.contentSegments as unknown[]) || []),
          {
            type: 'text',
            content,
            order: currentOrder,
            ...(phase ? { phase } : {}),
          },
        ];

        const accumulatedText = ((msg.content as string) || '') + content;

        return {
          // A replayed text carries its call's finish; one ahead of a call
          // carries none, and the call says how it ended.
          ...(finishReason ? withCallEnd(msg, finishReason) : msg),
          contentSegments: newSegments,
          content: accumulatedText,
          contentType: 'text',
        };
      })
    );
    return true;
  } else if (finishReason) {
    // A stopped turn persists a synthetic finish_reason:"stopped" — stamp the
    // message so the per-message "⏹ Stopped" chip renders on reload, matching
    // the live finalize. Any other finish_reason just closes the message.
    const isStopped = finishReason === 'stopped';
    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) =>
        msg.id === assistantMessageId
          ? { ...withCallEnd(msg, finishReason), isStreaming: false, ...(isStopped ? { stopped: stop } : {}) }
          : msg
      )
    );
    return true;
  }
  return false;
}

/**
 * A failed turn replays its error the way the live failure left the reply:
 * marked failed, with what it streamed still its reply and the failure kept
 * apart for the bubble's one card. Without the mark a reload shows an empty
 * reply with no Retry, though the turn's status says it failed.
 */
export function handleHistoryError({ assistantMessageId, failure, unloaded = false, setMessages }: {
  assistantMessageId: string;
  failure: StructuredError;
  unloaded?: boolean;
  setMessages: SetMessages;
}): void {
  setMessages((prev: MessageRecord[]) =>
    prev.map((msg: MessageRecord) =>
      msg.id === assistantMessageId
        ? { ...msg, isStreaming: false, error: true, structuredError: failure, ...(unloaded ? { unloaded } : {}) }
        : msg
    )
  );
}

/** Handles tool_calls events in history replay. */
export function handleHistoryToolCalls({ assistantMessageId, toolCalls, earlyEnd, pairState, setMessages, eventId }: {
  assistantMessageId: string;
  toolCalls: ToolCallRecord[];
  /** How the reply that made these calls stopped short, if it did. */
  earlyEnd?: string;
  pairState: PairState;
  setMessages: SetMessages;
  eventId?: number | null;
}): boolean {
  if (!toolCalls || !Array.isArray(toolCalls)) {
    return false;
  }

  toolCalls.forEach((toolCall: ToolCallRecord, toolIndex: number) => {
    const toolCallId = toolCall.id;

    if (toolCallId) {
      const currentOrder = eventId != null ? eventId + toolIndex * 0.01 : ++pairState.contentOrderCounter;

      setMessages((prev: MessageRecord[]) =>
        prev.map((msg: MessageRecord) => {
          if (msg.id !== assistantMessageId) return msg;

          const toolCallProcesses = { ...((msg.toolCallProcesses as Record<string, Record<string, unknown>>) || {}) };
          const contentSegments = [...((msg.contentSegments as Record<string, unknown>[]) || [])];
          const subagentTasks = { ...((msg.subagentTasks as Record<string, SubagentTaskRecord>) || {}) };

          // Standard tool_call segment/process
          if (!toolCallProcesses[toolCallId]) {
            contentSegments.push({
              type: 'tool_call',
              toolCallId,
              order: currentOrder,
            });

            toolCallProcesses[toolCallId] = {
              toolName: toolCall.name,
              toolCall: toolCall,
              toolCallResult: null,
              isInProgress: false, // History: already complete
              isComplete: false,
              order: currentOrder,
            };
          } else {
            toolCallProcesses[toolCallId] = {
              ...toolCallProcesses[toolCallId],
              toolName: toolCall.name,
              toolCall: toolCall,
            };
          }

          // Task spawns / resumes and RunWorkflow launches also render an
          // inline card — same derivation the live stream uses.
          const derived = deriveTaskSegment(toolCall, toolCallId, currentOrder);
          if (derived) {
            applyTaskSegment(derived, toolCallId, contentSegments, subagentTasks);
          }

          return {
            ...withCallEnd(msg, earlyEnd),
            contentSegments,
            toolCallProcesses,
            subagentTasks,
          };
        })
      );
    }
  });

  return true;
}

/** Handles tool_call_result events in history replay. */
export function handleHistoryToolCallResult({ assistantMessageId, toolCallId, result, pairState: _pairState, setMessages }: {
  assistantMessageId: string;
  toolCallId: string;
  result: ToolCallResultRecord;
  pairState: PairState;
  setMessages: SetMessages;
}): boolean {
  if (!toolCallId) {
    return false;
  }

  setMessages((prev: MessageRecord[]) => {
    // The message that made the call, which is an earlier one whenever a gate
    // stopped it: the resume answers it in the next turn.
    const targetId = ownerOfToolCall(prev, toolCallId) ?? assistantMessageId;
    return prev.map((msg: MessageRecord) => {
      if (msg.id !== targetId) return msg;

      const toolCallProcesses = { ...((msg.toolCallProcesses as Record<string, Record<string, unknown>>) || {}) };
      const subagentTasks = { ...((msg.subagentTasks as Record<string, SubagentTaskRecord>) || {}) };

      const isFailed = isToolResultFailure({ ...result, toolName: toolNameOf(toolCallProcesses, toolCallId) });

      if (toolCallProcesses[toolCallId]) {
        toolCallProcesses[toolCallId] = {
          ...toolCallProcesses[toolCallId],
          toolCallResult: {
            content: result.content,
            content_type: result.content_type,
            tool_call_id: result.tool_call_id,
            artifact: result.artifact,
          },
          isInProgress: false,
          isComplete: true,
          isFailed: isFailed, // Track if tool call failed
        };
      } else {
        // Orphaned tool_call_result without matching tool_calls (e.g., the result
        // of a tool that interrupted, replayed in the HITL resume pair while its
        // call sits on the bubble before). Skip silently.
        return msg;
      }

      if (subagentTasks[toolCallId]) {
        subagentTasks[toolCallId] = applyLaunchReply(subagentTasks[toolCallId], result);
      }

      return {
        ...msg,
        toolCallProcesses,
        subagentTasks,
      };
    });
  });

  return true;
}

/**
 * The copies on screen of a steer a replayed delivery names: one still
 * pending when its stream died, else one shown as failed because its POST
 * lost its answer after the server took it, as on the live stream. An entry
 * with its request key names every copy sent under it, in whatever turn it
 * waits: a failed steer sent again with its text reuses its key, and the
 * replay's row stands for that one send. One without (an older checkpoint)
 * matches by text within the turn, except for a side-chat share whose
 * receipt needs the exact key. The run's queue delivers steers in
 * the order it took them, so of two copies this is the older, and a refused
 * copy never counts, the server refusing a steer before it queues it.
 */
function lostSteerCopies(prev: MessageRecord[], entry: DeliveredSteer, pairIndex: number, isSharing?: (key: string) => boolean): number[] {
  const key = entry.request_key;
  if (key) {
    return prev.flatMap((m, i) => (m.role === 'user' && !m.isHistory && !m.steeringDelivered
      && (m as { requestKey?: string }).requestKey === key ? [i] : []));
  }
  const text = entry.content.trim();
  const copy = (m: MessageRecord) => m.role === 'user' && !m.isHistory
    && !(typeof m.requestKey === 'string' && isSharing?.(m.requestKey))
    && m.turnIndex === pairIndex && String(m.content ?? '').trim() === text;
  const pending = prev.findIndex((m) => copy(m) && !!m.steering);
  const at = pending !== -1 ? pending : prev.findIndex((m) => copy(m) && !!m.queueError && !m.queueRefused);
  return at === -1 ? [] : [at];
}

/**
 * Handles steering_delivered events in history replay. Creates user bubble(s)
 * for each steering message, a report's caption row for each report and a
 * row for each price alert or wakeup the turn took in. Mid-turn deliveries
 * split the reply into a fresh assistant bubble.
 */
export function handleHistorySteeringDelivered({
  event,
  pairIndex,
  assistantMessagesByPair,
  pairStateByPair,
  refs,
  setMessages,
  onCopyDelivered,
  isSharing,
}: {
  event: HistoryEvent;
  pairIndex: number;
  assistantMessagesByPair: Map<number, string>;
  pairStateByPair: Map<number, PairState>;
  refs: HistorySteeringRefs;
  setMessages: SetMessages;
  /** Told the request key of each copy of this view's that the replay
   *  delivers, read off the copy still on screen. */
  onCopyDelivered?: (requestKey: string) => void;
  isSharing?: (key: string) => boolean;
}): void {
  const { newMessagesStartIndexRef } = refs;
  const entries = steeringDeliveredEntries(event);

  // Create user message bubble(s) for each steering message. The batch is
  // numbered within its pair, never from a process-wide counter: ids that
  // change on every replay make the same bubbles look new to every id-keyed
  // consumer (scroll observers, the minimap) each time history reattaches.
  const batchId = (pairStateByPair.get(pairIndex)?.steeringBatches ?? 0) + 1;
  for (let sIdx = 0; sIdx < entries.length; sIdx++) {
    const entry = entries[sIdx];
    const row = deliveredEntryRow(entry, (kind) => `history-steering-${kind}-${pairIndex}-${batchId}-${sIdx}`, pairIndex);
    if (!row) continue;
    const seconds = entry.timestamp ?? (typeof event.timestamp === 'number' ? event.timestamp : undefined);
    const userMessage: MessageRecord = {
      ...row, isHistory: true, ...historyTime(seconds == null ? null : seconds * 1000),
    };
    let delivered: string | null = null;
    setMessages((prev: MessageRecord[]) => {
      // An alert's or a wakeup's row has its notice's id live too, so a copy
      // a stream left on screen gives way to this one, in its place in the turn.
      const lost = isDeliveredSteer(entry) ? lostSteerCopies(prev, entry, pairIndex, isSharing)
        : isDeliveredNotice(entry)
          ? prev.flatMap((m, i) => (m.id === row.id ? [i] : []))
          : [];
      if (lost.length > 0) delivered = (prev[lost[0]] as { requestKey?: string }).requestKey ?? null;
      const rest = lost.length === 0 ? prev : prev.filter((_, i) => !lost.includes(i));
      const idx = newMessagesStartIndexRef.current - lost.filter((i) => i < newMessagesStartIndexRef.current).length;
      const next = [...rest.slice(0, idx), userMessage, ...rest.slice(idx)];
      newMessagesStartIndexRef.current = idx + 1;
      return next;
    });
    if (delivered !== null) onCopyDelivered?.(delivered);
  }

  // Count every batch, including steers the run read before its own input.
  pairStateByPair.set(pairIndex, {
    contentOrderCounter: 0,
    reasoningId: null,
    toolCallId: null,
    steeringBatches: batchId,
  });

  // Only split an existing reply. The user_message still has to open the
  // turn if this delivery preceded it.
  if (!assistantMessagesByPair.has(pairIndex)) return;
  const newAssistantId = `history-assistant-steering-${pairIndex}-${batchId}`;
  assistantMessagesByPair.set(pairIndex, newAssistantId);

  // The reply after a steer or an alert starts when the run took it in
  // (epoch seconds), not when this replay ran: the tray ages a hand-off made
  // here by it.
  const deliveredAt = typeof event.timestamp === 'number'
    ? event.timestamp
    : entries.reduce<number | null>((at, m) => (typeof m.timestamp === 'number' ? m.timestamp : at), null);
  const assistantMessage: MessageRecord = {
    id: newAssistantId,
    role: 'assistant',
    content: '',
    contentType: 'text',
    ...historyTime(deliveredAt == null ? null : deliveredAt * 1000),
    isStreaming: false,
    isHistory: true,
    isSteering: true,
    turnIndex: pairIndex,
    contentSegments: [],
    reasoningProcesses: {},
    toolCallProcesses: {},
  };
  setMessages((prev: MessageRecord[]) => {
    const idx = newMessagesStartIndexRef.current;
    const next = [...prev.slice(0, idx), assistantMessage, ...prev.slice(idx)];
    newMessagesStartIndexRef.current = idx + 1;
    return next;
  });
}

/** Task-artifact statuses the backend stamps onto replayed events. */
const REPLAY_TASK_STATUSES = new Set(['running', 'completed', 'cancelled', 'error']);

/**
 * Patches an inline subagent card's status from a replayed task-artifact's
 * stamped `payload.status`. The backend re-derives each task's real status at
 * replay time (init cards are otherwise reborn as "running"); this stamps that
 * truth onto the matching card.
 *
 * Cards live in the message's `subagentTasks` map keyed by the spawning Task
 * tool call id, so we match on `toolCallId` — one card per turn, so a resumed
 * task's per-turn cards are each patched by their own artifact. `taskId` is only
 * a fallback for the (contract-wise absent) case of a missing tool_call_id, and
 * then only patches resume cards whose `resumeTargetId` names the task.
 *
 * Ignores absent/unknown statuses. tool_calls is always replayed before its
 * task artifact, so the card already exists when this runs.
 */
export function handleHistoryTaskArtifactStatus({ toolCallId, taskId, status, setMessages }: {
  toolCallId: string | undefined;
  taskId: string | undefined;
  status: unknown;
  setMessages: SetMessages;
}): boolean {
  if (typeof status !== 'string' || !REPLAY_TASK_STATUSES.has(status)) {
    return false;
  }

  setMessages((prev: MessageRecord[]) =>
    prev.map((msg: MessageRecord) => {
      const subagentTasks = msg.subagentTasks as Record<string, SubagentTaskRecord> | undefined;
      if (!subagentTasks) return msg;

      // Primary: exact match on the card's own Task tool_call_id.
      if (toolCallId && subagentTasks[toolCallId]) {
        if (subagentTasks[toolCallId].status === status) return msg;
        return {
          ...msg,
          subagentTasks: {
            ...subagentTasks,
            [toolCallId]: { ...subagentTasks[toolCallId], status },
          },
        };
      }

      // Fallback: no tool_call_id — patch resume cards targeting this task.
      if (!toolCallId && taskId) {
        const agentId = `task:${taskId}`;
        let changed = false;
        const next = { ...subagentTasks };
        for (const [key, task] of Object.entries(subagentTasks)) {
          if (task.resumeTargetId === agentId && task.status !== status) {
            next[key] = { ...task, status };
            changed = true;
          }
        }
        return changed ? { ...msg, subagentTasks: next } : msg;
      }

      return msg;
    })
  );

  return true;
}

/**
 * Handles artifact events with artifact_type: "html_widget" in history replay.
 * Creates a content segment for inline rendering of interactive HTML widgets.
 */
export function handleHistoryHtmlWidget({ assistantMessageId, artifactType, artifactId, payload, pairState, setMessages, eventId }: {
  assistantMessageId: string;
  artifactType: string;
  artifactId: string;
  payload: HtmlWidgetData | null;
  pairState: PairState;
  setMessages: SetMessages;
  eventId?: number | null;
}): boolean {
  if (artifactType !== 'html_widget' || !payload) {
    return false;
  }

  const { html, title } = payload;
  const segmentId = widgetSegmentId(artifactId);
  const currentOrder = eventId != null ? eventId : ++pairState.contentOrderCounter;

  setMessages((prev: MessageRecord[]) => {
    const updated = prev.map((msg: MessageRecord) => {
      if (msg.id !== assistantMessageId) return msg;

      const htmlWidgetProcesses = { ...((msg.htmlWidgetProcesses as Record<string, HtmlWidgetData>) || {}) };
      const contentSegments = [...((msg.contentSegments as Record<string, unknown>[]) || [])];

      // Prevent duplicates
      const segmentExists = contentSegments.some((s: Record<string, unknown>) => s.widgetId === segmentId);
      if (segmentExists) return msg;

      contentSegments.push({
        type: 'html_widget',
        widgetId: segmentId,
        order: currentOrder,
      });

      const widgetEntry: HtmlWidgetData = {
        html: html || '',
        title: title || '',
      };
      if (payload.data) {
        widgetEntry.data = payload.data;
      }
      htmlWidgetProcesses[segmentId] = widgetEntry;

      return {
        ...msg,
        contentSegments,
        htmlWidgetProcesses,
      };
    });

    return updated;
  });

  return true;
}
