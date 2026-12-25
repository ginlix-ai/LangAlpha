import { useCallback, useMemo } from 'react';
import type { UseCardStateResult } from '../../hooks/useCardState';
import type { SubagentHistorySnapshot } from '../../session/subagents/historyStore';
import { shouldReadTaskReplay } from '../../session/subagents/subagentStatus';
import type { MessageProvenance, ProvenanceRecord, SubagentTaskRecord } from '@/types/chat';
import type { ToolCallLike } from '../../utils/fileRefResolver';
import type { ToolCallProcessRecord } from '../ToolCallDetailView';

/**
 * A message as the transcript's readers read it, and no more: this lookup,
 * the file panel's transcript store, and the write log the store collects. A
 * tool call is typed as the write log reads it; the detail view reads the
 * rest, so the lookup hands the record on as that view's type.
 */
export interface TranscriptMessage {
  id?: string;
  toolCallProcesses?: Record<string, ToolCallLike>;
  subagentTasks?: Record<string, Pick<SubagentTaskRecord, 'status'>>;
  provenanceRecords?: Record<string, ProvenanceRecord>;
  /** What a report-back row is of (a received agent message, among others). */
  provenance?: MessageProvenance | null;
}

/** A subagent's own messages, and the lane its calls run on (`task:<id>`). */
export interface LaneTranscript {
  agent: string;
  messages: readonly TranscriptMessage[];
}

/** A tool in a replayed conversation stays clickable after reconnect clears
 * its card. Search the live lanes first and never mix two versions of a task. */
export function useTaskTranscripts(
  cards: UseCardStateResult['cards'],
  history: SubagentHistorySnapshot['entries'],
): LaneTranscript[] {
  const replay = useMemo(() => Object.entries(history ?? {}).map(([agent, entry]) => ({
    agent, messages: entry.messages,
  })), [history]);
  return useMemo(() => {
    const read = replay.filter((lane) => shouldReadTaskReplay(cards[`subagent-${lane.agent}`]?.subagentData, lane));
    const replayed = new Set(read.map((lane) => lane.agent));
    const live: LaneTranscript[] = [];
    for (const [id, card] of Object.entries(cards)) {
      const agent = id.slice('subagent-'.length);
      const messages = card.subagentData?.messages;
      if (messages?.length && !replayed.has(agent)) live.push({ agent, messages });
    }
    return [...live, ...read];
  }, [cards, replay]);
}

// A spawn's record with its task's outcome on it, and a subagent's with its
// lane, one copy per record and status or lane: a reader comparing reads then
// sees a change only when there is one.
const withTaskStatus = new WeakMap<ToolCallProcessRecord, { status: string | null; proc: ToolCallProcessRecord }>();
const withLane = new WeakMap<ToolCallProcessRecord, ToolCallProcessRecord>();

/**
 * A tool call's record as a transcript holds it now, so a surface that shows
 * one reads the live record rather than a copy taken at click time. Newest
 * first, so a regenerated turn's copy of a call wins over the one it replaced.
 *
 * A spawn's record settles as soon as the task is dispatched, long before the
 * task it started does; the outcome the detail view reports lives on the
 * message's task record and rides along as `_subagentStatus`.
 */
function findToolCallProcess(messages: readonly TranscriptMessage[], toolCallId: string): ToolCallProcessRecord | undefined {
  for (let i = messages.length - 1; i >= 0; i--) {
    const msg = messages[i];
    const proc = msg.toolCallProcesses?.[toolCallId] as ToolCallProcessRecord | undefined;
    if (!proc) continue;
    const task = msg.subagentTasks?.[toolCallId];
    if (!task) return proc;
    const status = task.status || null;
    const kept = withTaskStatus.get(proc);
    if (kept && kept.status === status) return kept.proc;
    const next = { ...proc, _subagentStatus: status };
    withTaskStatus.set(proc, { status, proc: next });
    return next;
  }
  return undefined;
}

// Provider call ids repeat across tasks. If the originating transcript goes
// away, the detail view must show a missing record, never another task's call.
export function findInTranscripts(
  messages: readonly TranscriptMessage[],
  subagentTranscripts: readonly LaneTranscript[],
  toolCallId: string,
  agentId?: string,
): ToolCallProcessRecord | undefined {
  if (!agentId) return findToolCallProcess(messages, toolCallId);
  const lane = subagentTranscripts.find(({ agent }) => agent === agentId);
  const proc = lane && findToolCallProcess(lane.messages, toolCallId);
  if (!proc) return undefined;
  const kept = withLane.get(proc);
  if (kept?._agent === agentId) return kept;
  const next = { ...proc, _agent: agentId };
  withLane.set(proc, next);
  return next;
}

export const NO_TRANSCRIPTS: readonly LaneTranscript[] = [];

/**
 * The accessor a detail surface reads a tool call through. It is remade per
 * transcript change and read at render, so the surface shows a call's result
 * as it lands without holding a copy; a copy taken at click time would show a
 * running call forever, because the stream handlers replace a record rather
 * than mutate it.
 */
export function useToolCallLookup(
  messages: readonly TranscriptMessage[],
  subagentTranscripts: readonly LaneTranscript[] = NO_TRANSCRIPTS,
) {
  return useCallback(
    (toolCallId: string, agentId?: string) => findInTranscripts(messages, subagentTranscripts, toolCallId, agentId),
    [messages, subagentTranscripts],
  );
}
