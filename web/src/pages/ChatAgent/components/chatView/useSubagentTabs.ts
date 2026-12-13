import { useCallback, useEffect, useRef } from 'react';
import type { Dispatch, SetStateAction } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { useStableHandler } from '@/hooks/useStableHandler';
import { useAgentReader } from './useAgentReader';
import {
  deriveSubagentStatus,
  isTerminalStatus,
  normalizeWireStatus,
} from '../../session/subagents/subagentStatus';
import { type SubagentTokenUsage, ZERO_USAGE } from '../../utils/tokenUsage';
import {
  resolveSubagentTelemetry as resolveSubagentTelemetryPure,
  type SubagentDataLike,
  type SubagentHistoryLike,
} from '../../session/subagents/resolveSubagentTelemetry';
import { taskRunFromWire } from '../../session/subagents/taskRuns';
import {
  WORKFLOW_TASK_TYPE,
  resolveWorkflowRun as resolveWorkflowRunPure,
  type WorkflowRunState,
} from '../../session/subagents/workflowRunState';
import { getSubagentTaskStatus } from '../../utils/api';
import { taskIdFromAgentId } from '../../utils/agentId';
import type { useCardState } from '../../hooks/useCardState';
import type { useChatMessages } from '../../hooks/useChatMessages';
import type { ChatTabSpec } from '../filePanel/types';
import type { SubagentInfo, SubagentMessage, SubagentUpdateData } from './types';

type CardStateAPI = ReturnType<typeof useCardState>;
type ChatMessagesAPI = ReturnType<typeof useChatMessages>;
type HistoryView = NonNullable<ReturnType<ChatMessagesAPI['getSubagentHistory']>>;

export function useSubagentTabs({
  threadId,
  workspaceId,
  initialTaskId,
  isLoadingHistory,
  activeAgentId,
  setActiveAgentId,
  cards,
  historyEntries,
  updateSubagentCard,
  sendSubagentInstruction,
  getSubagentHistory,
  getTaskRuns,
  putTaskRun,
  resolveSubagentIdToAgentId,
  hydrateTaskTranscript,
  saveScrollPosition,
  activeAgentIdRef,
  resolvedThreadIdRef,
  openChat,
}: {
  threadId: string;
  workspaceId: string;
  initialTaskId: string | undefined;
  isLoadingHistory: boolean;
  activeAgentId: string;
  setActiveAgentId: Dispatch<SetStateAction<string>>;
  cards: CardStateAPI['cards'];
  historyEntries: ChatMessagesAPI['subagentHistoryEntries'];
  updateSubagentCard: CardStateAPI['updateSubagentCard'];
  sendSubagentInstruction: ChatMessagesAPI['sendSubagentInstruction'];
  getSubagentHistory: ChatMessagesAPI['getSubagentHistory'];
  getTaskRuns: ChatMessagesAPI['getTaskRuns'];
  putTaskRun: ChatMessagesAPI['putTaskRun'];
  resolveSubagentIdToAgentId: ChatMessagesAPI['resolveSubagentIdToAgentId'];
  hydrateTaskTranscript: ChatMessagesAPI['hydrateTaskTranscript'];
  saveScrollPosition: () => void;
  activeAgentIdRef: { current: string };
  resolvedThreadIdRef: { current: string };
  /** From the main chat on desktop, keep the thread in view beside its tasks. */
  openChat?: (chat: ChatTabSpec) => void;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();

  // Switch agent tab with scroll position preservation
  const switchAgent = useCallback((newAgentId: string, opts?: { push?: boolean }) => {
    if (newAgentId === activeAgentIdRef.current) return;
    const wasMain = activeAgentIdRef.current === 'main';
    saveScrollPosition();
    setActiveAgentId(newAgentId);

    // Sync URL with active agent
    const tid = resolvedThreadIdRef.current || threadId;
    if (newAgentId === 'main') {
      // Replace: removes the subagent entry so browser back goes to thread gallery
      navigate(`/chat/t/${tid}`, { replace: true, state: { workspaceId } });
    } else {
      const taskSlug = taskIdFromAgentId(newAgentId) ?? newAgentId;
      // Push from main → subagent (back returns to main)
      // Replace from subagent → subagent (back still returns to main),
      // EXCEPT drill-downs (opts.push — e.g. workflow → its child), where
      // browser back should return to the parent view just left.
      navigate(`/chat/t/${tid}/${taskSlug}`, { replace: !wasMain && !opts?.push, state: { workspaceId } });
    }
  }, [saveScrollPosition, threadId, workspaceId, navigate, activeAgentIdRef, resolvedThreadIdRef, setActiveAgentId]);

  const getAgent = useAgentReader(cards, historyEntries, getTaskRuns);

  // Per-subagent telemetry resolver consumed by MessageList. Maps a message
  // segment's `subagentId` (a toolCallId) through `resolveSubagentIdToAgentId`
  // and reads tool count + token usage off the matching card. Falls back to
  // the history entry on a fresh load — cards are created lazily on click,
  // so without this fallback the inline row would stay hidden after refresh
  // until the user clicks into the subagent. Keeping the resolution in this
  // closure means MessageList never touches the cards or the toolCallId map
  // directly.
  const resolveSubagentTelemetry = useCallback((subagentId: string) => {
    const agentId = resolveSubagentIdToAgentId(subagentId);
    const card = cards[`subagent-${agentId}`];
    const sd = card?.subagentData as SubagentDataLike | undefined;
    const history = getSubagentHistory?.(subagentId) as SubagentHistoryLike | undefined;
    // The segment's id is the Task call it stands for, which names the run
    // its row draws when the task was resumed. The card's lane is where its
    // current call runs.
    return resolveSubagentTelemetryPure(sd, history, getTaskRuns?.(subagentId) ?? [], subagentId, card ? agentId : undefined);
  }, [cards, resolveSubagentIdToAgentId, getSubagentHistory, getTaskRuns]);

  // Same closure shape for workflow-run progress: the inline WorkflowRunCard
  // subscribes at the leaf and reads the live card's reduced state, falling
  // back to the history projection after a refresh.
  const resolveWorkflowRun = useCallback((subagentId: string) => {
    const card = cards[`subagent-${resolveSubagentIdToAgentId(subagentId)}`];
    const history = getSubagentHistory?.(subagentId) as { workflowRun?: WorkflowRunState } | null;
    return resolveWorkflowRunPure(card?.subagentData?.workflowRun, history?.workflowRun);
  }, [cards, resolveSubagentIdToAgentId, getSubagentHistory]);

  const activeAgent = activeAgentId === 'main' ? null : getAgent(activeAgentId) ?? null;
  const showMainTranscript = useCallback(() => switchAgent('main'), [switchAgent]);

  // A panel names its task explicitly. A full-screen task is the active agent.
  // Capture both ids before the request, even if the reader switches tabs.
  const handleSubagentInstruction = useStableHandler(async (content: string, agentId: string | undefined = activeAgent?.id) => {
    const tid = resolvedThreadIdRef.current || threadId;
    if (!agentId || !tid || tid === '__default__') return;
    await sendSubagentInstruction(tid, agentId, content);
  });

  // Refresh subagent card with latest data from history or inline status.
  // Ensures status/currentTool are accurate regardless of stale streaming data.
  // agentId: stable agent_id (already resolved from toolCallId if needed)
  // overrides: optional { description, type, status } from inline card click
  // landedHistory: an entry that landed after this render's history snapshot
  const refreshSubagentCard = useStableHandler((
    agentId: string,
    overrides: Partial<SubagentInfo> = {},
    landedHistory?: HistoryView,
  ) => {
    const history = landedHistory ?? getSubagentHistory(agentId);
    // Preserve existing card description/type. Priority:
    // 1. History description (most authoritative — from replay)
    // 2. Existing card description (set during spawn — must not be overwritten
    //    by follow-up/resume inline cards whose description is the instruction)
    // 3. Override description (from inline card click — only used when card has
    //    no description yet, e.g., first open of a newly spawned task)
    const cardId = `subagent-${agentId}`;
    const existingCard = cards[cardId]?.subagentData;
    const existingStatus = existingCard?.status;
    const finalDescription = history?.description || existingCard?.description || overrides.description || '';
    const finalPrompt = history?.prompt || existingCard?.prompt || overrides.prompt || '';
    const finalType = history?.type || existingCard?.type || overrides.type || 'general-purpose';
    // Workflow ownership: history is authoritative, but the drill-in click
    // (overrides) covers replayed threads whose child lanes have no history
    // entry — the owner drives back-navigation.
    const finalOwner = history?.ownerTaskId || existingCard?.ownerTaskId || overrides.ownerTaskId;
    // A card that already settled terminal is authoritative: never downgrade it to
    // a stale non-terminal history value (a history entry can still read 'running'
    // when the ledger hasn't refreshed locally yet). A genuine resume — a separate
    // code path — is the only thing that reactivates a settled task.
    const finalStatus = isTerminalStatus(existingStatus)
      ? existingStatus
      : (history?.status || overrides.status || 'completed');
    const finalError = history?.error || overrides.error;
    const finalErrorType = history?.errorType || overrides.errorType;

    // Check if card is currently live (active with an open stream). A card
    // whose own status already settled is not live however its flag reads.
    const isLive =
      existingCard?.isActive === true && !history && !isTerminalStatus(existingStatus);

    const updateData: SubagentUpdateData = {
      agentId,
      taskId: agentId,
      description: finalDescription,
      prompt: finalPrompt,
      type: finalType,
      isHistory: !!history,
      // Liveness is a fact here, never a write-permission flag: a settled task
      // whose card claims isActive makes updateSubagentCard reject the NEXT
      // write from this very function — the lazily hydrated transcript, which
      // carries isHistory — as "stale history over a live card". Clearing stale
      // fields on a settled card rides the terminal-write exemption instead.
      isActive: !history && (isLive || !isTerminalStatus(finalStatus)),
    };
    if (finalOwner) updateData.ownerTaskId = finalOwner;
    // Preserve the live status and tool while the task is streaming.
    if (!isLive) {
      updateData.status = finalStatus;
      updateData.currentTool = '';
      if (finalError) updateData.error = finalError;
      if (finalErrorType) updateData.errorType = finalErrorType;
    }
    if (history) {
      updateData.messages = (history.messages || []) as SubagentMessage[];
      // Also seed tokenUsage from history. Without this, clicking a replayed
      // subagent card creates the live card with tokenUsage=ZERO_USAGE, and
      // the telemetry resolver's "card path" wins on return (messages.length > 0)
      // and reports zero tokens — even though history still has the real total.
      updateData.tokenUsage = (history.tokenUsage as SubagentTokenUsage) ?? ZERO_USAGE;
    }

    updateSubagentCard(agentId, updateData);
    return { type: finalType, description: finalDescription };
  });

  // Durable hydration for a clicked task whose local card is ambiguous:
  // non-terminal (a settled task whose live stream drained while the tab was
  // backgrounded — the "Initializing" spinner that never resolves), or errored
  // without a reason (a live transport-loss whose failure text only lives in
  // the ledger). Resolves the ledger's real terminal state and lands it on the
  // card. The existing messages ride along so the inactive-card guard treats
  // this as a content update — authoritative terminal truth must not be dropped
  // just because the card already settled non-terminally.
  const hydrateTaskStatusIfStale = useCallback(async (agentId: string) => {
    const tid = resolvedThreadIdRef.current || threadId;
    if (!tid || tid === '__default__') return;
    const shortId = taskIdFromAgentId(agentId) ?? agentId;
    if (!shortId) return;
    const history = getSubagentHistory(agentId);
    const card = cards[`subagent-${agentId}`]?.subagentData;
    const knownStatus = deriveSubagentStatus({
      status: history?.status ?? card?.status,
      messages: history?.messages ?? card?.messages,
    });
    const hasReason = !!(history?.error || card?.error);
    const isTerminal = isTerminalStatus(knownStatus);
    // Already have the full terminal picture (incl. a reason for errors) — no fetch.
    if (isTerminal && (knownStatus !== 'error' || hasReason)) return knownStatus;
    try {
      const res = await getSubagentTaskStatus(tid, shortId);
      // Normalize at the boundary: the ledger endpoint speaks client vocabulary
      // today, but raw run statuses ('failed'/'interrupted') must land as
      // 'error' here rather than silently skipping the hydration.
      const s = normalizeWireStatus(res?.status);
      if (!isTerminalStatus(s)) return;
      // The task's latest run, which the stream may never have opened here.
      if (res.run_id) putTaskRun?.(res.run_id, { taskId: agentId, ...taskRunFromWire(res) });
      updateSubagentCard(agentId, {
        agentId,
        taskId: agentId,
        status: s,
        ...(res.error ? { error: res.error } : {}),
        // It settled unseen: age it from the ledger's time, not this click.
        ...(typeof res.last_activity_ms === 'number' ? { lastActivityMs: res.last_activity_ms } : {}),
        // Ride along the existing content so the inactive-card guard admits
        // this authoritative terminal update.
        messages: card?.messages ?? [],
        isActive: false,
      });
      return s;
    } catch {
      // Best-effort: a failed hydration leaves the card as-is (a full thread
      // reload still corrects it via replay stamping).
    }
  }, [threadId, resolvedThreadIdRef, getSubagentHistory, cards, updateSubagentCard, putTaskRun]);

  // A stream close or failed load can leave a status-only card. Reopening
  // retries its transcript. A known outcome lets the fetch start immediately,
  // otherwise reuse the status probe instead of asking the ledger twice.
  const prepareTask = useStableHandler((agentId: string, info: Partial<SubagentInfo> = {}) => {
    const task = refreshSubagentCard(agentId, info);
    const statusRead = hydrateTaskStatusIfStale(agentId);
    const card = cards[`subagent-${agentId}`]?.subagentData;
    const history = historyEntries?.[agentId];
    if (!card?.messages?.length && !history?.messages?.length && hydrateTaskTranscript) {
      const known = [card?.status, history?.status, info.status].find(isTerminalStatus);
      const load = async () => {
        const status = known ?? await statusRead;
        if (!status) return;
        const landed = await hydrateTaskTranscript(agentId, { ...task, status });
        if (landed) refreshSubagentCard(agentId, info, landed);
      };
      void load();
    }
    return task;
  });

  const handleOpenSubagentTask = useStableHandler((info: SubagentInfo) => {
    const agentId = resolveSubagentIdToAgentId(info.subagentId);
    const task = prepareTask(agentId, info);
    // Workflows keep their progress console and drill-down history.
    if (openChat && task.type !== WORKFLOW_TASK_TYPE && activeAgentIdRef.current === 'main') {
      const title = task.description.trim() || getAgent(agentId)?.name || t('chat.worker');
      openChat({ chatId: agentId, title });
      return;
    }
    switchAgent(agentId, { push: info.ownerTaskId === activeAgentIdRef.current });
  });

  // Sync activeAgentId with URL-derived initialTaskId (browser back/forward)
  useEffect(() => {
    const urlAgentId = initialTaskId ? `task:${initialTaskId}` : 'main';
    if (urlAgentId !== activeAgentIdRef.current) {
      saveScrollPosition();
      setActiveAgentId(urlAgentId);
    }
  }, [initialTaskId, saveScrollPosition, activeAgentIdRef, setActiveAgentId]);

  // Refresh subagent card data on deep link / browser forward (guarded to run once per taskId)
  const lastRefreshedTaskRef = useRef<string | undefined>(undefined);
  useEffect(() => {
    if (!initialTaskId || isLoadingHistory) {
      lastRefreshedTaskRef.current = undefined;
      return;
    }
    if (lastRefreshedTaskRef.current === initialTaskId) return;
    lastRefreshedTaskRef.current = initialTaskId;
    prepareTask(`task:${initialTaskId}`);
  }, [initialTaskId, isLoadingHistory, prepareTask]);

  return {
    getAgent,
    activeAgent,
    showMainTranscript,
    handleOpenSubagentTask,
    handleSubagentInstruction,
    resolveSubagentTelemetry,
    resolveWorkflowRun,
  };
}
