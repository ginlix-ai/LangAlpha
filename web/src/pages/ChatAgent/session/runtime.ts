/**
 * ChatSessionRuntime — the dependency contract between useChatMessages (the
 * permanent composition root) and the session/ lane modules carved from it.
 *
 * Composition rules:
 * - The runtime is never built once and frozen: `workspaceId`, `t`, and the
 *   card-updater callbacks change across renders. The composition root
 *   rebuilds it per render (a cheap object literal) or keeps dynamic values
 *   behind latest-refs; a memoized-empty-deps runtime is a stale-closure bug.
 * - Lane modules accept their narrow lane port (SubagentRuntime,
 *   HistoryRuntime, StreamRuntime) — a full-ChatSessionRuntime parameter is
 *   allowed only in composition code. Hiding the hook's whole dependency
 *   graph behind one parameter is not decoupling.
 * - session/* never imports hooks/useChatMessages, and never imports back
 *   through the hooks/utils compatibility barrels.
 * - Ports carry the data plane (state, setters, refs, render-current props).
 *   Cross-lane orchestration callbacks (insertNotification, attachSubagentMux,
 *   releaseStreamOwnership, …) join a port only when the carve that settles
 *   their post-move signature lands; RecoveryRuntime joins with the
 *   recovery/ownership seam.
 *
 * Freshness classes (every field is exactly one; keep the labels current):
 * - stable:         identity fixed for the hook's lifetime — setState setters
 *                   and the ref containers themselves.
 * - render-current: captured from the render that built the runtime; stale
 *                   inside long-lived async closures — reread via a ref after
 *                   any await when the current value matters.
 * - ref-current:    read `.current` at use time; always fresh, never renders.
 */

import type React from 'react';
import type { QueryClient } from '@tanstack/react-query';
import type { BrowserUse } from './stream/browserUse';
import type {
  SetMessages, TokenUsage, OffloadBatch, SSEEvent,
  TaskRefs, HistoryInterruptInfo, FallbackSuggestion, TurnStatus,
} from './types';
import type { CardUpdater } from './streamRefs';
import type { PauseSlot } from './interrupts/pauseSlot';
import type { SubagentHistoryStore } from './subagents/historyStore';
import type { ThreadMuxSlot } from './stream/threadStreamMux';
import type { SubagentTokenUsage } from '../utils/tokenUsage';
import type { NextSummary } from '../utils/api/messages';
import type { ComputerWait } from './computerWait';
import type { RecentlySentTracker } from '../hooks/utils/recentlySentTracker';
import type { RequestKeyTracker } from '../hooks/utils/requestKey';
import type { PreviewData } from '../hooks/utils/types';
import type { StructuredError } from '@/utils/rateLimitError';
import type { ChatMessage } from '@/types/chat';
import type { ForkDividerEvent } from '@/types/api';

/** Mutable ref container (matches both useRef cells and hand-built refs). */
type Ref<T> = { current: T };

type Translate = (key: string, opts?: Record<string, unknown>) => string;

/**
 * Subagent lane (carve A): history projection, mux sink/settlement, terminal
 * task outcomes. Owns the subagent-keyed ref containers; consumes the
 * thread/stream identity refs read-only.
 */
export interface SubagentRuntime {
  // render-current
  workspaceId: string;
  t: Translate;
  updateSubagentCard: CardUpdater | null;
  // stable (setters)
  setMessages: SetMessages;
  setHasActiveSubagents: React.Dispatch<React.SetStateAction<boolean>>;
  setReloadTrigger: React.Dispatch<React.SetStateAction<number>>;
  // stable containers, ref-current reads — owned by this lane
  subagentStateRefsRef: Ref<Record<string, TaskRefs>>;
  subagentHistory: SubagentHistoryStore;
  muxSlot: ThreadMuxSlot;
  subagentProcessEventRef: Ref<((event: SSEEvent) => void) | null>;
  subagentTokenUsageRef: Ref<Record<string, SubagentTokenUsage>>;
  terminalTaskOutcomesRef: Ref<Map<string, 'completed' | 'cancelled' | 'error'>>;
  historyPendingTaskToolCallIdsRef: Ref<string[]>;
  pendingMuxResyncRef: Ref<boolean>;
  // stable containers, ref-current reads — consumed read-only
  threadIdRef: Ref<string>;
  isStreamingRef: Ref<boolean>;
}

/**
 * History lane (carve B): loadConversationHistory replay. Owns the replay
 * guards (historyLoadingRef / historyLoadedKeyRef move together with the
 * StrictMode guard) and the replay-scoped cursors.
 */
export interface HistoryRuntime {
  // render-current
  workspaceId: string;
  threadId: string;
  t: Translate;
  // stable (setters)
  setMessages: SetMessages;
  setIsLoadingHistory: React.Dispatch<React.SetStateAction<boolean>>;
  setHistoryLoadFailed: React.Dispatch<React.SetStateAction<boolean>>;
  setIsCompacting: (value: string | false) => void;
  setMessageError: React.Dispatch<React.SetStateAction<string | StructuredError | null>>;
  setFallbackSuggestion: React.Dispatch<React.SetStateAction<FallbackSuggestion | null>>;
  setThreadModels: React.Dispatch<React.SetStateAction<string[]>>;
  setTokenUsage: React.Dispatch<React.SetStateAction<TokenUsage | null>>;
  /** Where a fork's borrowed turns end, as the replay of the page holding
   *  the line said; null on a page without it. */
  setForkDivider: React.Dispatch<React.SetStateAction<ForkDividerEvent | null>>;
  setReloadTrigger: React.Dispatch<React.SetStateAction<number>>;
  setThreadId: React.Dispatch<React.SetStateAction<string>>;
  // stable containers, ref-current reads — owned by this lane
  historyLoadingRef: Ref<boolean>;
  replayedRunIdsRef: Ref<string[]>;
  historyLoadedKeyRef: Ref<string | null>;
  historyHasUnresolvedInterruptRef: Ref<boolean>;
  unresolvedHistoryInterruptRef: Ref<HistoryInterruptInfo[]>;
  lastRenderedTurnIndexRef: Ref<number | null>;
  newMessagesStartIndexRef: Ref<number>;
  historyPendingTaskToolCallIdsRef: Ref<string[]>;
  // stable containers, ref-current reads — shared with other lanes
  currentMessageRef: Ref<string | null>;
  currentRunIdRef: Ref<string | null>;
  /** The thread's newest run as this view has seen it: the replay names it,
   *  and every run the view latches afterwards is newer. A fork sends it. */
  latestRunIdRef: Ref<string | null>;
  /** Counts the live writes of that run (session/latestRun.ts): a replay
   *  that ran across one keeps the live run over its own. */
  latestRunEpochRef: Ref<number>;
  lastEventIdRef: Ref<number | string | null>;
  renderedInterruptIdsRef: Ref<Set<string>>;
  subagentHistory: SubagentHistoryStore;
  recentlySentTrackerRef: Ref<RecentlySentTracker>;
  /** A replay that delivers a steer this view sent settles its key. */
  requestKeyRef: Ref<RequestKeyTracker>;
  offloadBatchRef: Ref<OffloadBatch>;
}

/**
 * Stream lane (carve C): the live event router (processStreamEvent). Owns the
 * per-turn stream cursors; consumes interrupt bookkeeping and subagent
 * outcome refs shared with the other lanes.
 */
export interface StreamRuntime {
  // render-current
  workspaceId: string;
  threadId: string;
  t: Translate;
  updateSubagentCard: CardUpdater | null;
  onWorkspaceCreated: ((info: { workspaceId: string; question: string }) => void) | null;
  onFileArtifact: ((event: SSEEvent) => void) | null;
  onPreviewUrl: ((data: PreviewData) => void) | null;
  /** A shell command drove the computer's browser. */
  onBrowserUse: ((use: BrowserUse) => void) | null;
  // stable
  /** The app's query cache, which a stored chart layer is written to. */
  queryClient: QueryClient;
  // stable (setters)
  setMessages: SetMessages;
  /** Per-token writes, applied on the next frame (`frameQueue.ts`). */
  queueMessages: (update: (prev: ChatMessage[]) => ChatMessage[]) => void;
  /** Apply the queued per-token writes now. */
  flushMessages: () => void;
  setIsLoading: React.Dispatch<React.SetStateAction<boolean>>;
  /** The pause the view shows (`pauseSlot.ts`). */
  pause: PauseSlot;
  setTokenUsage: React.Dispatch<React.SetStateAction<TokenUsage | null>>;
  setNextSummary: React.Dispatch<React.SetStateAction<NextSummary | null>>;
  setMessageError: React.Dispatch<React.SetStateAction<string | StructuredError | null>>;
  setIsCompacting: (value: string | false) => void;
  setCompactionTokens: (tokens: number | null) => void;
  setFallbackSuggestion: React.Dispatch<React.SetStateAction<FallbackSuggestion | null>>;
  setThreadId: React.Dispatch<React.SetStateAction<string>>;
  /** Sets the fields of the turn's status it names and keeps the rest. */
  setTurnStatus: (patch: Partial<TurnStatus>) => void;
  /** The thread's wait for its computer, which outlives the stream that parked it. */
  setComputerWait: (wait: ComputerWait | null) => void;
  /** Clears the turn's status, every field at once. */
  clearTurnStatus: () => void;
  // stable containers, ref-current reads — owned by this lane (per-turn cursors)
  contentOrderCounterRef: Ref<number>;
  currentReasoningIdRef: Ref<string | null>;
  currentToolCallIdRef: Ref<string | null>;
  currentMessageRef: Ref<string | null>;
  currentRunIdRef: Ref<string | null>;
  latestRunIdRef: Ref<string | null>;
  latestRunEpochRef: Ref<number>;
  steeringAtOrderRef: Ref<number | null>;
  pendingAnalystBackfillRef: Ref<Map<string, string>>;
  // stable containers, ref-current reads — shared with other lanes
  threadIdRef: Ref<string>;
  lastEventIdRef: Ref<number | string | null>;
  renderedInterruptIdsRef: Ref<Set<string>>;
  unresolvedHistoryInterruptRef: Ref<HistoryInterruptInfo[]>;
  terminalTaskOutcomesRef: Ref<Map<string, 'completed' | 'cancelled' | 'error'>>;
  subagentHistory: SubagentHistoryStore;
  subagentTokenUsageRef: Ref<Record<string, SubagentTokenUsage>>;
  /** A delivery of a steer this view sent settles its key. */
  requestKeyRef: Ref<RequestKeyTracker>;
  /** A delivery names a message the tray still lists, sent into the turn from
   *  another tab or before this one heard back. */
  leaveQueue: (requestKey: string) => void;
  offloadBatchRef: Ref<OffloadBatch>;
  /** The reader the view follows, owned by the recovery lane; absent where no
   *  stream of the view's own feeds the processor. */
  mainStreamAbortRef?: Ref<AbortController | null>;
  /** The stream left the next send's summary unsaid: a run started (which
   *  clears it) and no closing frame has told it since. */
  nextSummaryOwedRef: Ref<boolean>;
}

/**
 * Recovery/ownership lane (the last carve): stream-ownership contract
 * (isStreamingRef + streamingThreadIdRef mutate only together), reconnect
 * machinery, and shared stream-end cleanup. Owns the ownership and
 * reconnect-bookkeeping refs; consumes the stream cursors and subagent
 * projection refs shared with the other lanes.
 */
export interface RecoveryRuntime {
  // render-current
  t: Translate;
  updateSubagentCard: CardUpdater | null;
  // stable (setters)
  setMessages: SetMessages;
  setIsLoading: React.Dispatch<React.SetStateAction<boolean>>;
  setIsReconnecting: React.Dispatch<React.SetStateAction<boolean>>;
  setMessageError: React.Dispatch<React.SetStateAction<string | StructuredError | null>>;
  /** Sets the fields of the turn's status it names and keeps the rest. */
  setTurnStatus: (patch: Partial<TurnStatus>) => void;
  /** The thread's wait for its computer, which outlives the stream that parked it. */
  setComputerWait: (wait: ComputerWait | null) => void;
  /** Clears the turn's status, every field at once. */
  clearTurnStatus: () => void;
  setIsCompacting: (value: string | false) => void;
  setHasActiveSubagents: React.Dispatch<React.SetStateAction<boolean>>;
  setReloadTrigger: React.Dispatch<React.SetStateAction<number>>;
  setNextSummary: React.Dispatch<React.SetStateAction<NextSummary | null>>;
  pause: PauseSlot;
  // stable containers, ref-current reads — owned by this lane
  isStreamingRef: Ref<boolean>;
  streamingThreadIdRef: Ref<string | null>;
  mainStreamAbortRef: Ref<AbortController | null>;
  isReconnectingOwnerRef: Ref<AbortController | null>;
  wasStoppedRef: Ref<boolean>;
  sessionEpochRef: Ref<number>;
  backgroundReconnectRef: Ref<boolean>;
  pendingMuxResyncRef: Ref<boolean>;
  // stable containers, ref-current reads — shared with other lanes
  threadIdRef: Ref<string>;
  currentRunIdRef: Ref<string | null>;
  latestRunIdRef: Ref<string | null>;
  latestRunEpochRef: Ref<number>;
  lastEventIdRef: Ref<number | string | null>;
  currentMessageRef: Ref<string | null>;
  contentOrderCounterRef: Ref<number>;
  currentReasoningIdRef: Ref<string | null>;
  currentToolCallIdRef: Ref<string | null>;
  terminalTaskOutcomesRef: Ref<Map<string, 'completed' | 'cancelled' | 'error'>>;
  unresolvedHistoryInterruptRef: Ref<HistoryInterruptInfo[]>;
  renderedInterruptIdsRef: Ref<Set<string>>;
  subagentHistory: SubagentHistoryStore;
  subagentTokenUsageRef: Ref<Record<string, SubagentTokenUsage>>;
  nextSummaryOwedRef: Ref<boolean>;
}

/**
 * The full composition-root view. Only useChatMessages builds or holds this;
 * everything under session/ takes one lane port.
 */
export type ChatSessionRuntime = SubagentRuntime & HistoryRuntime & StreamRuntime & RecoveryRuntime;
