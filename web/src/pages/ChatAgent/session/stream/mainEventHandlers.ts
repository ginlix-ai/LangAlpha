/**
 * Main-stream live event handlers — the half of the old streamEventHandlers
 * that drives the primary transcript. Every handler here writes through
 * `setMessages`; subagent (task-namespace) events never enter this module.
 */

import { isToolResultFailure, toolNameOf } from '../subagents/subagentStatus';
import { ownerOfToolCall } from '../toolCallOwner';
import { deriveTaskSegment, applyTaskSegment, applyLaunchReply } from '../subagents/taskSegmentBuilder';
import type { MessageRecord, SetMessages, ToolCallRecord, ToolCallResultRecord, HtmlWidgetData } from '../../hooks/utils/types';
import type { ProvenanceEvent } from '@/types/sse';
import type { AssistantMessage, CallDraft, ContentSegment, PendingToolCallChunk, ProvenanceRecord, SubagentTaskRecord, TurnStop, TextSegment } from '@/types/chat';
import { readPlanBilled } from '@/lib/claudeCodePlan';
import { readCliQueue, type CliQueueFrame, type CliQueueSignal } from '@/lib/claudeCodeQueue';
import { appendNotificationSegmentOnce } from '../../hooks/utils/messageFinalizers';
import { provenanceEventToRecord, provenanceRecordKey } from './provenance';
import { markCallEnd, withCallEnd, withThoughtTokens } from './stopBubble';
import { appendTextChunk } from './textChunks';
import { addToolCallChunk, feedCallDraft, hasPreparing, landCallDraft, removeLandedToolCall, withoutCallDraft, withoutPending, withoutStreamDrafts } from './toolCallChunks';
import { widgetSegmentId } from './widgetIds';
import type { StreamRefs, ToolCallChunkRecord } from '../streamRefs';

/** Whether `msg` holds the open thought. After a drop that is the bubble the
 *  dropped stream left, not the one the resumed stream writes to. */
const holdsThought = (msg: MessageRecord, reasoningId: string): boolean =>
  !!(msg.reasoningProcesses as Record<string, unknown> | undefined)?.[reasoningId];

/**
 * Handles reasoning signal events during streaming
 * @param {Object} params - Handler parameters
 * @param {string} params.assistantMessageId - ID of the assistant message being updated
 * @param {string} params.signalContent - Signal content ('start', 'progress' or 'complete')
 * @param {Object} params.refs - Refs object with contentOrderCounterRef, currentReasoningIdRef
 * @param {Function} params.setMessages - State setter for messages
 * @returns {boolean} True if event was handled
 */
export function handleReasoningSignal({ assistantMessageId, signalContent, refs, setMessages, eventId, elapsedMs, tokens }: {
  assistantMessageId: string;
  signalContent: string;
  refs: StreamRefs;
  setMessages: SetMessages;
  eventId?: number | null;
  /** The server's measured duration on a complete signal. */
  elapsedMs?: number;
  /** The estimate for the thought so far, on a progress signal. */
  tokens?: number;
}): boolean {
  const { contentOrderCounterRef, currentReasoningIdRef } = refs;
  // Read on arrival, not inside the updater. React defers the updater to the
  // render phase, and by then the flush that carried this event has already
  // flipped the bag live, so a closure over `refs` reads the live value: a
  // completion the backlog carried would take a live turn rather than fold,
  // and a replayed thought would start its clock at the reconnect instant.
  const fromBacklog = refs.isReconnect;
  const now = Date.now();
  const completedAt = fromBacklog ? 1 : now;

  if (signalContent === 'start') {
    // Reasoning process has started - create new reasoning process
    const reasoningId = `reasoning-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
    currentReasoningIdRef.current = reasoningId;
    const currentOrder = eventId != null ? eventId : ++contentOrderCounterRef.current;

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
            isReasoning: true,
            reasoningComplete: false,
            order: currentOrder,
            _startedAt: fromBacklog ? undefined : now,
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
  } else if (signalContent === 'progress') {
    const reasoningId = currentReasoningIdRef.current;
    setMessages((prev: MessageRecord[]) =>
      prev.map((msg) => withThoughtTokens(msg, reasoningId, tokens))
    );
    return true;
  } else if (signalContent === 'complete') {
    // Reasoning process has completed - clear title so icon shows "Reasoning"
    if (currentReasoningIdRef.current) {
      const reasoningId = currentReasoningIdRef.current;
      setMessages((prev: MessageRecord[]) =>
        prev.map((msg: MessageRecord) => {
          if (!holdsThought(msg, reasoningId)) return msg;

          const reasoningProcesses = { ...(msg.reasoningProcesses as Record<string, Record<string, unknown>>) };
          const startedAt = reasoningProcesses[reasoningId]._startedAt as number | undefined;
          reasoningProcesses[reasoningId] = {
            ...reasoningProcesses[reasoningId],
            isReasoning: false,
            reasoningComplete: true,
            _completedAt: completedAt,
            elapsedMs: elapsedMs ?? (startedAt && !fromBacklog ? completedAt - startedAt : undefined),
          };

          return {
            ...msg,
            reasoningProcesses,
          };
        })
      );
      currentReasoningIdRef.current = null;
    }
    return true;
  }
  return false;
}

/**
 * Handles reasoning content chunks during streaming
 * @param {Object} params - Handler parameters
 * @param {string} params.content - Reasoning content chunk
 * @param {Object} params.refs - Refs object with currentReasoningIdRef
 * @param {Function} params.setMessages - State setter for messages
 * @returns {boolean} True if event was handled
 */
export function handleReasoningContent({ content, refs, setMessages }: {
  content: string;
  refs: StreamRefs;
  setMessages: SetMessages;
}): boolean {
  const { currentReasoningIdRef } = refs;

  if (currentReasoningIdRef.current && content) {
    const reasoningId = currentReasoningIdRef.current;
    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) => {
        if (!holdsThought(msg, reasoningId)) return msg;

        const reasoningProcesses = { ...(msg.reasoningProcesses as Record<string, Record<string, unknown>>) };
        reasoningProcesses[reasoningId] = {
          ...reasoningProcesses[reasoningId],
          content: ((reasoningProcesses[reasoningId].content as string) || '') + content,
          isReasoning: true,
        };

        return { ...msg, reasoningProcesses };
      })
    );
    return true;
  }
  return false;
}

/**
 * Handles text content chunks during streaming
 * @param {Object} params - Handler parameters
 * @param {string} params.assistantMessageId - ID of the assistant message being updated
 * @param {string} params.content - Text content chunk
 * @param {string} params.finishReason - Optional finish reason
 * @param {Object} params.refs - Refs object with contentOrderCounterRef
 * @param {Function} params.setMessages - State setter for messages
 * @returns {boolean} True if event was handled
 */
export function handleTextContent({ assistantMessageId, content, finishReason, stop = true, refs, setMessages, eventId, phase }: {
  assistantMessageId: string;
  content: string;
  finishReason: string | undefined;
  /** How a stopped turn was stopped. */
  stop?: TurnStop;
  refs: StreamRefs;
  setMessages: SetMessages;
  eventId?: number | null;
  phase?: TextSegment['phase'];
}): boolean {
  const { contentOrderCounterRef } = refs;

  // Handle finish_reason
  if (finishReason) {
    if (finishReason === 'tool_calls' && !content) {
      // Message is requesting tool calls, don't mark as complete yet. Its
      // calls have all landed by now.
      setMessages((prev: MessageRecord[]) =>
        prev.some((msg) => msg.id === assistantMessageId && hasPreparing(msg))
          ? prev.map((msg) => (msg.id === assistantMessageId ? withoutPending(msg) : msg))
          : prev
      );
      return false; // Let tool_calls handler process this
    } else if (!content) {
      // Metadata chunk with finish_reason but no content. A "stopped" reason
      // (synthetic from a user stop, live or replayed) also stamps the message
      // so the per-message "⏹ Stopped" chip renders. Either way the model call
      // is over, so any in-flight tool-call chunks go and the preparing row
      // stops shimmering (the partial tool call never completed), as does a
      // widget still waiting on its artifact.
      const isStopped = finishReason === 'stopped';
      setMessages((prev: MessageRecord[]) =>
        markCallEnd(prev, assistantMessageId, finishReason).map((msg: MessageRecord) =>
          msg.id === assistantMessageId
            ? { ...withoutStreamDrafts(msg), isStreaming: false, ...(isStopped ? { stopped: stop } : {}) }
            : msg
        )
      );
      return true;
    }
    // If finish_reason exists but content also exists, continue to process content
  }

  // Process text content chunks
  if (content) {
    const currentOrder = eventId != null ? eventId : ++contentOrderCounterRef.current;

    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) => {
        if (msg.id !== assistantMessageId) return msg;

        const newSegments = appendTextChunk((msg.contentSegments as ContentSegment[]) || [], content, currentOrder, phase);

        const accumulatedText = ((msg.content as string) || '') + content;

        return {
          // Some providers put the finish on the last piece of text.
          ...(finishReason ? withCallEnd(msg, finishReason) : msg),
          contentSegments: newSegments,
          content: accumulatedText,
          contentType: 'text',
          isStreaming: true,
        };
      })
    );
    return true;
  } else if (finishReason) {
    // Message is complete (finish_reason present with no content means end of stream)
    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) =>
        msg.id === assistantMessageId
          ? { ...msg, isStreaming: false }
          : msg
      )
    );
    return true;
  }
  return false;
}

/**
 * Handles tool_calls events during streaming
 * @param {Object} params - Handler parameters
 * @param {string} params.assistantMessageId - ID of the assistant message being updated
 * @param {Array} params.toolCalls - Array of tool call objects
 * @param {string} params.finishReason - Optional finish reason
 * @param {string} params.earlyEnd - How the reply that made these calls stopped short, if it did
 * @param {Object} params.refs - Refs object with contentOrderCounterRef
 * @param {Function} params.setMessages - State setter for messages
 * @returns {boolean} True if event was handled
 */
export function handleToolCalls({ assistantMessageId, toolCalls, finishReason: _finishReason, earlyEnd, refs, setMessages, eventId }: {
  assistantMessageId: string;
  toolCalls: ToolCallRecord[];
  finishReason: string | undefined;
  earlyEnd?: string;
  refs: StreamRefs;
  setMessages: SetMessages;
  eventId?: number | null;
}): boolean {
  const { contentOrderCounterRef } = refs;
  // Same arrival-time rule as the reasoning stamp: read before the updater.
  const createdAt = refs.isReconnect ? 1 : Date.now();

  if (!toolCalls || !Array.isArray(toolCalls)) {
    return false;
  }

  toolCalls.forEach((toolCall: ToolCallRecord, toolIndex: number) => {
    const toolCallId = toolCall.id;

    if (toolCallId) {
      // Taken on arrival like `createdAt`, even for a call already recorded
      // (a skipped counter value orders nothing): run from the updater, it
      // would count after chunks that arrived later.
      const arrivalOrder = eventId != null
        ? eventId + toolIndex * 0.01
        : ++contentOrderCounterRef.current;
      setMessages((prev: MessageRecord[]) =>
        prev.map((msg: MessageRecord) => {
          if (msg.id !== assistantMessageId) return msg;

          const toolCallProcesses = { ...((msg.toolCallProcesses as Record<string, Record<string, unknown>>) || {}) };
          const contentSegments = [...((msg.contentSegments as Record<string, unknown>[]) || [])];
          const firstLanding = !toolCallProcesses[toolCallId];

          let currentOrder: number;

          if (!toolCallProcesses[toolCallId]) {
            currentOrder = arrivalOrder;

            contentSegments.push({
              type: 'tool_call',
              toolCallId,
              order: currentOrder,
            });

            toolCallProcesses[toolCallId] = {
              toolName: toolCall.name,
              toolCall: toolCall,
              toolCallResult: null,
              isInProgress: true,
              isComplete: false,
              _createdAt: createdAt,
              order: currentOrder,
            };
          } else {
            currentOrder = toolCallProcesses[toolCallId].order as number;
            toolCallProcesses[toolCallId] = {
              ...toolCallProcesses[toolCallId],
              toolName: toolCall.name,
              toolCall: toolCall,
              isInProgress: true,
            };
          }

          // Task spawns / resumes and RunWorkflow launches also render an
          // inline card — same derivation history replay uses.
          const subagentTasks = { ...((msg.subagentTasks as Record<string, SubagentTaskRecord>) || {}) };
          const derived = deriveTaskSegment(toolCall, toolCallId, currentOrder);
          if (derived) {
            applyTaskSegment(derived, toolCallId, contentSegments, subagentTasks);
          }

          const pendingToolCallChunks = removeLandedToolCall(
            (msg.pendingToolCallChunks as Record<string, PendingToolCallChunk> | undefined) ?? {}, toolCallId, firstLanding);
          // A landed ShowWidget call keeps drawing its widget, now from its
          // complete arguments, until the artifact takes its place
          // (`handleHtmlWidget`) or the call ends without one. A landed
          // send_message draws from its own arguments.
          const drafts = (msg.callDrafts as Record<string, CallDraft> | undefined) ?? {};
          const drawn = !!(msg.htmlWidgetProcesses as Record<string, unknown> | undefined)?.[widgetSegmentId(toolCallId)];
          const callDrafts = landCallDraft(drafts, pendingToolCallChunks, { ...toolCall, id: toolCallId }, drawn);
          return {
            ...withCallEnd(msg, earlyEnd),
            contentSegments,
            toolCallProcesses,
            subagentTasks,
            pendingToolCallChunks,
            ...(callDrafts !== drafts ? { callDrafts } : {}),
          };
        })
      );
    }
  });

  return true;
}

/** `msg` without the widget draft of `toolCallId`, and itself when it has none. */
function withoutDraftOf(msg: MessageRecord, toolCallId: string): MessageRecord {
  const drafts = msg.callDrafts as Record<string, CallDraft> | undefined;
  const next = drafts && withoutCallDraft(drafts, toolCallId);
  return next === drafts ? msg : { ...msg, callDrafts: next };
}

/**
 * Handles tool_call_result events during streaming
 * @param {Object} params - Handler parameters
 * @param {string} params.assistantMessageId - ID of the assistant message being updated
 * @param {string} params.toolCallId - ID of the tool call
 * @param {Object} params.result - Tool call result object
 * @param {Object} params.refs - Refs object with currentToolCallIdRef
 * @param {Function} params.setMessages - State setter for messages
 * @returns {boolean} True if event was handled
 */
export function handleToolCallResult({ assistantMessageId, toolCallId, result, refs, setMessages }: {
  assistantMessageId: string;
  toolCallId: string;
  result: ToolCallResultRecord;
  refs: StreamRefs;
  setMessages: SetMessages;
}): boolean {
  const { currentToolCallIdRef } = refs;

  if (!toolCallId) {
    return false;
  }

  // Read on arrival, not inside the updater, for the reason `_startedAt` is:
  // React defers the updater to the render phase, by which point a backlog
  // flush has already cleared the flag, so a closure over `refs` would date a
  // replayed result to the reconnect. A replayed turn is settled anyway and
  // carries the server's own stamp, so no local one is wanted there.
  const settledAt = refs.isReconnect ? undefined : Date.now();

  setMessages((prev: MessageRecord[]) => {
    // The message that made the call, which is an earlier one whenever a gate
    // stopped it: the resume answers it in the next turn, under a new message.
    const targetId = ownerOfToolCall(prev, toolCallId) ?? assistantMessageId;
    return prev.map((msg: MessageRecord) => {
      if (msg.id !== targetId) return msg;

      const toolCallProcesses = { ...((msg.toolCallProcesses as Record<string, Record<string, unknown>>) || {}) };

      const isFailed = isToolResultFailure({ ...result, toolName: toolNameOf(toolCallProcesses, toolCallId) });

      // Track subagent task status updates
      const subagentTasks = { ...((msg.subagentTasks as Record<string, SubagentTaskRecord>) || {}) };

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
          isFailed,
          // When this call is one of `ALWAYS_LIVE_TOOLS`, it is what kept the
          // turn live past the end of the stream, so it is also what ends it.
          _settledAt: settledAt,
        };
      } else {
        // Orphaned tool_call_result without matching tool_calls (e.g., the result
        // of a tool that interrupted, arriving in the HITL resume stream while its
        // call sits on the bubble before). Skip silently.
        return msg;
      }

      if (subagentTasks[toolCallId]) {
        subagentTasks[toolCallId] = applyLaunchReply(subagentTasks[toolCallId], result);
      }

      // A widget's artifact comes ahead of its result, so a draft still here
      // is a widget that was not shown ("Widget not shown: ..."): it goes.
      return withoutDraftOf({ ...msg, toolCallProcesses, subagentTasks }, toolCallId);
    });
  });

  // Reset current tool call ID after result is received
  if (currentToolCallIdRef.current === toolCallId) {
    currentToolCallIdRef.current = null;
  }

  return true;
}

/**
 * Handles provenance events on both the live-stream and history-replay paths
 * (replay callers resolve `assistantMessageId` from the event's `turn_index`).
 *
 * Accumulates the accessed-data record onto the assistant message's
 * `provenanceRecords` map. The provenance event is flat (fields top-level on
 * the event), mirroring the live `tool_call_result` reader. Records are keyed
 * by `provenanceRecordKey` so multiple web_search URLs sharing one
 * `tool_call_id` never collide.
 *
 * @param {Object} params - Handler parameters
 * @param {string} params.assistantMessageId - ID of the assistant message being updated
 * @param {Object} params.event - The flat provenance event
 * @param {Function} params.setMessages - State setter for messages
 * @returns {boolean} True if event was handled
 */
export function handleProvenance({ assistantMessageId, event, setMessages }: {
  assistantMessageId: string;
  event: ProvenanceEvent;
  setMessages: SetMessages;
}): boolean {
  if (!event || !event.record_id) {
    return false;
  }

  const record = provenanceEventToRecord(event);
  const key = provenanceRecordKey(record);

  setMessages((prev: MessageRecord[]) =>
    prev.map((msg: MessageRecord) => {
      if (msg.id !== assistantMessageId) return msg;

      const records = (msg.provenanceRecords as Record<string, ProvenanceRecord>) || {};
      const provenanceRecords = { ...records, [key]: withPriorCost(records[key], record) };

      return { ...msg, provenanceRecords };
    })
  );

  return true;
}

/**
 * `record` over the one already listed under its key, carrying the costs of
 * both: one code run can make the same paid call twice, each charged, and the
 * list shows them as one access. A redelivered event is not another call.
 */
function withPriorCost(prior: ProvenanceRecord | undefined, record: ProvenanceRecord): ProvenanceRecord {
  if (!prior) return { ...record, cost_record_ids: [record.record_id] };
  const counted = prior.cost_record_ids ?? [prior.record_id];
  if (counted.includes(record.record_id)) {
    return { ...record, cost_credits: prior.cost_credits, cost_record_ids: counted };
  }
  const cost = record.cost_credits == null
    ? prior.cost_credits
    : (prior.cost_credits ?? 0) + record.cost_credits;
  return { ...record, cost_credits: cost, cost_record_ids: [...counted, record.record_id] };
}

/**
 * Handles a `claude_code_plan` event on both the live-stream and
 * history-replay paths: a reply whose last request was billed to usage
 * credits gets its notice under it, once on a reply however often the event
 * is delivered. Callers keep it to the main agent's reply.
 */
export function handlePlanBilled({ assistantMessageId, event, order, setMessages }: {
  assistantMessageId: string;
  event: Record<string, unknown>;
  order: number;
  setMessages: SetMessages;
}): boolean {
  const planBilled = readPlanBilled(event);
  if (!planBilled) return false;
  setMessages((prev: MessageRecord[]) => prev.map((msg: MessageRecord) => {
    if (msg.id !== assistantMessageId || msg.role !== 'assistant') return msg;
    return appendNotificationSegmentOnce(
      msg as AssistantMessage, { type: 'notification', notice: { kind: 'planBilled', ...planBilled }, order },
      (s) => s.notice?.kind === 'planBilled',
    );
  }));
  return true;
}

/**
 * Handles a `claude_code_queue` frame on both the live-stream and
 * history-replay paths: a wait long enough to note (`admitted`) gets its
 * notice where in the reply it happened, once on a reply however often the
 * frame is delivered. Returns the frame read, null for one this client
 * cannot read, so the live path can show or clear the wait's line. Callers
 * keep it to the main agent's reply.
 */
export function handleCliQueue({ assistantMessageId, event, order, setMessages }: {
  assistantMessageId: string;
  event: CliQueueFrame;
  order: number;
  setMessages: SetMessages;
}): CliQueueSignal | null {
  const queue = readCliQueue(event);
  if (queue?.signal !== 'admitted') return queue;
  const { wait } = queue;
  setMessages((prev: MessageRecord[]) => prev.map((msg: MessageRecord) => {
    if (msg.id !== assistantMessageId || msg.role !== 'assistant') return msg;
    return appendNotificationSegmentOnce(
      msg as AssistantMessage, { type: 'notification', notice: { kind: 'cliWait', ...wait }, order },
      (s) => s.notice?.kind === 'cliWait' && s.notice.waitId === wait.waitId,
    );
  }));
  return queue;
}

/**
 * Handles artifact events with artifact_type: "html_widget" during streaming.
 * Creates a content segment for inline rendering of interactive HTML widgets.
 */
export function handleHtmlWidget({ assistantMessageId, artifactType, artifactId, payload, refs, setMessages, eventId }: {
  assistantMessageId: string;
  artifactType: string;
  artifactId: string;
  payload: HtmlWidgetData | null;
  refs: StreamRefs;
  setMessages: SetMessages;
  eventId?: number | null;
}): boolean {
  const { contentOrderCounterRef } = refs;

  if (artifactType !== 'html_widget' || !payload) {
    return false;
  }

  const { html, title } = payload;
  const segmentId = widgetSegmentId(artifactId);
  const currentOrder = eventId != null ? eventId : ++contentOrderCounterRef.current;

  setMessages((prev: MessageRecord[]) => {
    const updated = prev.map((msg: MessageRecord) => {
      if (msg.id !== assistantMessageId) return msg;

      const htmlWidgetProcesses = { ...((msg.htmlWidgetProcesses as Record<string, HtmlWidgetData>) || {}) };
      const contentSegments = [...((msg.contentSegments as Record<string, unknown>[]) || [])];

      // Prevent duplicates (e.g. on SSE reconnect replay)
      const segmentExists = contentSegments.some((s: Record<string, unknown>) => s.widgetId === segmentId);
      if (segmentExists) return withoutDraftOf(msg, artifactId);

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

      // The artifact's id is its call's, so it takes the place of the
      // preview drawn from that call's arguments.
      return withoutDraftOf({
        ...msg,
        contentSegments,
        htmlWidgetProcesses,
      }, artifactId);
    });
    return updated;
  });

  return true;
}

/**
 * Handles tool_call_chunks events during streaming.
 * Tracks pending tool call chunks so the UI can show a "preparing" indicator
 * while the LLM is still generating tool call arguments.
 * @param {Object} params - Handler parameters
 * @param {string} params.assistantMessageId - ID of the assistant message being updated
 * @param {Array} params.chunks - Array of tool_call_chunk objects
 * @param {Function} params.setMessages - State setter for messages
 */
export function handleToolCallChunks({ assistantMessageId, chunks, setMessages }: {
  assistantMessageId: string;
  chunks: ToolCallChunkRecord[];
  setMessages: SetMessages;
}): void {
  if (!chunks || !Array.isArray(chunks)) return;
  const seenAt = Date.now();

  chunks.forEach((chunk: ToolCallChunkRecord) => {
    setMessages((prev: MessageRecord[]) =>
      prev.map((msg: MessageRecord) => {
        if (msg.id !== assistantMessageId) return msg;
        const pending = addToolCallChunk(
          (msg.pendingToolCallChunks as Record<string, PendingToolCallChunk> | undefined) ?? {}, chunk, seenAt);
        const drafts = (msg.callDrafts as Record<string, CallDraft> | undefined) ?? {};
        const callDrafts = feedCallDraft(drafts, pending, chunk);
        return { ...msg, pendingToolCallChunks: pending, ...(callDrafts !== drafts ? { callDrafts } : {}) };
      })
    );
  });
}

/**
 * Checks if an event is from a subagent.
 * Backend convention:
 * - Main agent: agent.startsWith("model:")
 * - Tool node: agent === "tools"
 * - Subagent: agent contains ":" but does NOT start with "model:" and is NOT "tools"
 * Subagent format: agent_id = "{subagent_type}:{uuid4}" (e.g., "research:550e8400-...")
 * @param {Object} event - Event object
 * @returns {boolean} True if event is from subagent
 */
