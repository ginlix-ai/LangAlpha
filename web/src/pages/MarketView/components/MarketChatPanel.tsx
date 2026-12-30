import React, { useState, useEffect, useCallback, useMemo, useRef } from 'react';
import { useNavigate } from 'react-router';
import { useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { ArrowLeft, RefreshCw, MessageSquare } from 'lucide-react';
import { queryKeys } from '@/lib/queryKeys';
import { ErrorBanner } from '@/components/ui/error-banner';
import { Loader } from '@/components/ui/loader';
import LogoLoading from '@/components/ui/logo-loading';
import ChatInput, { type ChatInputHandle } from '@/components/ui/chat-input';
import type { ComposerScope, ComposerSend } from '@/components/ui/chat-input.types';
import { useEditSearchParams } from '@/hooks/useEditSearchParams';
import { useStableHandler } from '@/hooks/useStableHandler';
import { useWorkspace } from '@/hooks/useWorkspace';
import { usePreferences } from '@/hooks/usePreferences';
import { useLocale } from '@/hooks/useLocale';
import { compactNumber } from '@/lib/format';
import { readReplyScroll } from '@/lib/replyScroll';
import { ThreadCommandsContext } from '../../ChatAgent/components/commands/threadCommandsContext';
import { LiveMessageList } from '../../ChatAgent/components/MessageList';
import { useComputerHold } from '../../ChatAgent/components/chatView/useComputerHold';
import { MessageActionsProvider } from '../../ChatAgent/components/messageList/MessageActionsContext';
import { useMessageActionBundles } from '../../ChatAgent/components/chatView/useMessageActionBundles';
import { useWidgetPromptActions } from '../../ChatAgent/components/chatView/useWidgetPromptActions';
import { newThreadCarry } from '../../ChatAgent/components/chatView/newThreadCarry';
import { ThreadMessageContext, useThreadMessageAction } from '../../ChatAgent/contexts/ThreadMessageContext';
import { usePublishFile } from '../../ChatAgent/components/chatView/usePublishFile';
import { QueuedTray } from '../../ChatAgent/components/chatView/QueuedTray';
import { useForeignRunCatchUp } from '../../ChatAgent/hooks/useForeignRunCatchUp';
import { useComposerGiveBack } from '../../ChatAgent/components/chatView/useComposerGiveBack';
import { SubagentTelemetryContext, useHistoryTelemetry } from '../../ChatAgent/components/SubagentTelemetryContext';
import { CliQueueLine } from '../../ChatAgent/components/CliQueueNotice';
import { ChartSurfaceContext, type ChartSurface } from '@/packs/finance/chat/ChartSurfaceContext';
import { WorkspaceProvider } from '../../ChatAgent/contexts/WorkspaceContext';
import { computerFolders } from '../../ChatAgent/utils/agentPaths';
import { useChatMessages } from '../../ChatAgent/hooks/useChatMessages';
import { useSharedThreadView } from '../../ChatAgent/hooks/useSharedThreadView';
import { useComputerRoots } from '../../ChatAgent/hooks/useComputers';
import { useThreadModel } from '../../ChatAgent/hooks/useThreadModel';
import { useThreadSubagents } from '../../ChatAgent/hooks/useThreadSubagents';
import { useThreadTuning } from '../../ChatAgent/hooks/useThreadTuning';
import { RetiredModelNotice } from '../../ChatAgent/components/chatView/RetiredModelNotice';
import { useComposerNotices } from '../../ChatAgent/components/chatView/useComposerNotices';
import { useNextSummary } from '../../ChatAgent/hooks/useNextSummaryHint';
import { DispatchStatusProvider } from '../../ChatAgent/hooks/useAnalystDispatchStatus';
import { OlderHistoryRow } from '../../ChatAgent/components/chatView/OlderHistoryRow';
import { useHistoryBackfill } from '../../ChatAgent/components/chatView/useHistoryBackfill';
import { HistoryFloor } from '../../ChatAgent/components/chatView/HistoryFloor';
import { useStreamFollow } from '../../ChatAgent/components/chatView/transcriptFollow';
import { useTranscriptFollow } from '../../ChatAgent/components/chatView/useTranscriptFollow';
import { useActiveThreadPublisher } from '@/lib/threadLifecycle/useActiveThreadPublisher';
import { appendPathSuffix, getPreviewUrl, previewFailure, summarizeThread, offloadThread, type NextSummary } from '../../ChatAgent/utils/api';
import { attachmentSendParts, type AttachmentMeta } from '../../ChatAgent/utils/fileUpload';
import { snapshotSendParts, type WidgetSendParts } from '../../ChatAgent/utils/widgetPrompt';
import type { SendOptions } from '../../ChatAgent/session/types';
import type { SubagentInfo } from '../../ChatAgent/components/ToolCallDetailView';
import { useToolCallLookup } from '../../ChatAgent/components/chatView/toolCallLookup';
import type { PreviewData } from '../../ChatAgent/hooks/utils/types';
import type { Workspace } from '@/types/api';
import MarketChatHistoryButton from './MarketChatHistoryButton';
import MarketDetailDialog, { type DialogPayload } from './MarketDetailDialog';
import { setMarketThreadId } from '../utils/threadPersistence';
import { useMarketThreadRoute, type WidgetFirstSend } from '../hooks/useMarketThreadRoute';
import { buildMarketSendContexts } from '../utils/marketSend';
import { layerAskContext } from '../utils/layerAsk';
import { useChartAskHandler, useChartComposer } from '@/components/chart/chartComposer';
import { whenTaken, type ChatCommentSends } from '../../ChatAgent/components/artifactComments/useChatCommentSends';
import { QueuedCommentDeck } from '../../ChatAgent/components/artifactComments/QueuedCommentDeck';
import { useDeckComposer } from '../../ChatAgent/components/artifactComments/useDeckComposer';
import type { ArtifactCommentRef } from '../../ChatAgent/components/artifactComments/artifactCommentReply';
import { useMarketCommentSends } from '../hooks/useMarketCommentSends';
import './MarketPanel.css';
import { draftKeys } from '@/lib/composerDrafts';
import { turnModelsOf } from '@/lib/modelTuning';

/** Compact status banner shown above the input (interrupt, compaction, etc.). */
function bannerStyle(background: string): React.CSSProperties {
  return {
    display: 'flex',
    alignItems: 'center',
    gap: 8,
    padding: '6px 10px',
    borderRadius: 6,
    background,
    color: 'var(--color-text-tertiary)',
    fontSize: '0.75rem',
  };
}

interface ActionCommandLike {
  name: string;
  type?: string;
}

interface MarketChatPanelProps {
  hidden?: boolean;
  onShowChat?: () => void;
  readLayout?: () => string | null | undefined;
  symbol: string;
  /** Current chart interval — tells the agent which timeframe to annotate. */
  interval: string;
  scope: ComposerScope;
  onScopeChange: (scope: ComposerScope) => void;
  /** The workspace the chat runs in: Home under the Chief of Staff, else the
   *  selected one. Null until it resolves. */
  activeWorkspaceId: string | null;
  workspaces: Workspace[];
  selectedWorkspaceId: string | null;
  /** A workspace was restored but not yet checked against the list, so
   *  `selectedWorkspaceId` is held back as null until it is. */
  workspacePending?: boolean;
  onWorkspaceChange: (id: string) => void;
  captureStatus?: React.ReactNode;
  layoutActive?: boolean;
  chartImage: string | null;
  chartImageDesc: string | null;
  onCaptureChart: () => Promise<void> | void;
  onClearChartImage: () => void;
  prefillMessage: string;
  onClearPrefill: () => void;
  quickQueries: string[];
  onQuickQuery: (q: string) => void;
  onShuffleQueries: () => void;
  onNavigateSubagent?: (threadId: string, taskId: string) => void;
  placeholder?: string;
  /** When set (navigated from chat context), shows a "Return to Chat" chip in the header. */
  onReturnToChat?: () => void;
  /** Switch the live chart to a symbol+timeframe (so a chip can jump to it). */
  onJumpToChart?: (symbol: string, timeframe: string) => void;
  /**
   * The chat's comment sends, for the chart beside it, which sends its
   * comments here as a file panel does to the chat beside it; null once
   * this chat is gone.
   */
  onCommentSends?: (sends: Pick<ChatCommentSends, 'sender' | 'sends'> | null) => void;
  /** Brings a comment on the chart beside forward: a line in this chat named it. */
  onOpenChartComment?: (comment: ArtifactCommentRef) => void;
}

function PanelLoading(): React.ReactElement {
  return (
    <div className="market-panel" style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', flex: 1, padding: 16 }}>
      <LogoLoading size={36} color="var(--color-accent-overlay)" />
    </div>
  );
}

/**
 * Desktop chat panel for MarketView. Drives the message stream via
 * ChatAgent's `useChatMessages` so the rendering (tool calls, reasoning,
 * artifacts, widgets) stays in lockstep with the main chat page.
 *
 * The workspace scope waits out a pending workspace rather than mounting
 * without one: the scope resolves its stored thread once, at mount, so
 * mounting early would start a fresh chat where the workspace's last one
 * should have reopened.
 */
export default function MarketChatPanel(props: MarketChatPanelProps): React.ReactElement {
  if (props.scope === 'workspace' && props.workspacePending) return <PanelLoading />;
  return <MarketChatScope {...props} />;
}

function MarketChatScope(props: MarketChatPanelProps): React.ReactElement {
  const { symbol, scope, activeWorkspaceId } = props;
  const { t } = useTranslation();
  // The folder the workspace lives in on a shared computer, and any a rename
  // moved it out of, which the turn file deck needs to tell the workspace's
  // own notes file from a deliverable. Read through the detail query, which a
  // turn re-reads once the folder has settled. The page's list never does, nor
  // does Home's cached row, which can predate the turn that gave Home its folder.
  const { data: activeWorkspace } = useWorkspace(activeWorkspaceId);
  // No sibling list: this page opens no files, so a sibling's has nowhere to go.
  // The computers' roots are kept: the reply's absolute paths start with its
  // own, or with one the workspace sat under before a move.
  const computers = useComputerRoots({ enabled: !!activeWorkspace });
  const folders = useMemo(() => computerFolders(activeWorkspace, null, computers), [activeWorkspace, computers]);

  // The thread the keyed `<ChatBody>` mounts on: a change remounts it, so the
  // SSE engine re-initialises on the other thread.
  const route = useMarketThreadRoute(activeWorkspaceId, symbol);

  if (scope === 'workspace' && !activeWorkspaceId) {
    return (
      <div className="market-panel" style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', flex: 1, padding: 16 }}>
        <span style={{ color: 'var(--color-text-tertiary)', fontSize: '0.875rem' }}>
          {t('marketView:chatPanel.noWorkspacePrompt')}
        </span>
      </div>
    );
  }

  if (!activeWorkspaceId) return <PanelLoading />;

  return (
    <WorkspaceProvider workspaceId={activeWorkspaceId} downloadFile={null} folders={folders}>
      <ChatBody
        key={`${activeWorkspaceId}:${route.key}`}
        {...props}
        activeWorkspaceId={activeWorkspaceId}
        initialThreadId={route.threadId}
        onSelectThread={route.selectThread}
        onStartNewChat={route.startNewChat}
        onStartThread={route.startThread}
        firstSend={route.firstSend}
      />
    </WorkspaceProvider>
  );
}

interface ChatBodyProps extends MarketChatPanelProps {
  activeWorkspaceId: string;
  initialThreadId: string;
  onSelectThread: (threadId: string) => void;
  onStartNewChat: () => void;
  /** Opens a new chat that sends `first` as its first message. */
  onStartThread: (first: WidgetFirstSend) => void;
  /** What this chat was opened to send first. */
  firstSend?: WidgetFirstSend;
}

function ChatBody(props: ChatBodyProps): React.ReactElement {
  const {
    symbol,
    hidden,
    onShowChat,
    readLayout,
    interval,
    scope,
    onScopeChange,
    workspaces,
    selectedWorkspaceId,
    onWorkspaceChange,
    captureStatus,
    layoutActive,
    chartImage,
    chartImageDesc,
    onCaptureChart,
    onClearChartImage,
    prefillMessage,
    onClearPrefill,
    quickQueries,
    onQuickQuery,
    onShuffleQueries,
    onNavigateSubagent,
    placeholder,
    onReturnToChat,
    onJumpToChart,
    onCommentSends,
    onOpenChartComment,
    activeWorkspaceId,
    initialThreadId,
    onSelectThread,
    onStartNewChat,
    onStartThread,
    firstSend,
  } = props;

  const { t } = useTranslation();
  const locale = useLocale();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { preferences } = usePreferences();
  const editSearchParams = useEditSearchParams();
  const [dialogPayload, setDialogPayload] = useState<DialogPayload | null>(null);
  // Port of the preview currently shown — guards against a late URL resolution
  // reopening a dialog the user already closed (or switched away from).
  const previewPortRef = useRef<number | null>(null);
  // ChatInput handle — lets edit/regenerate/retry read the current model picker.
  const chatInputRef = useRef<ChatInputHandle>(null);
  // The chart's "ask about this layer" lands in this composer as a pill.
  useChartAskHandler((req) => {
    onShowChat?.();
    chatInputRef.current?.addContext(layerAskContext(req));
  });
  const { collectViews } = useChartComposer();
  // Set when the user stops a running turn, so the input placeholder reflects it.
  const [wasStopped, setWasStopped] = useState(false);

  // The transcript's scroller and its content, as elements for its follow:
  // the content mounts only once there is a transcript to show.
  const [messagesContainer, setMessagesContainer] = useState<HTMLDivElement | null>(null);
  const [transcript, setTranscript] = useState<HTMLDivElement | null>(null);

  // With no workspace to pick, the scope picker still offers the Chief of Staff
  // and says why the workspace list is empty.
  const emptyWorkspacesHint = workspaces.length === 0 ? t('agents.market.workspaceDisabledReason') : null;

  // MarketView always has the live chart beside the chat, so inline
  // chart layer cards collapse to a confirmation chip. Tell the chip
  // which instance is on screen + how to switch the chart, so a chip for a
  // different ticker/timeframe can jump the chart to it.
  const chartSurface = useMemo<ChartSurface>(
    () => ({
      chartPresent: true,
      // Layouts don't paint annotation layers. Offer a jump even on the same ticker.
      activeSymbol: layoutActive ? undefined : symbol?.toUpperCase(),
      // Raw interval, not normalized: the chip compares this against a
      // layer's timeframe to decide "shown vs jump". A view-only interval
      // like 1s (which collapses to 1day) must NOT read as active for a 1day
      // layer that the 1s chart can't actually display.
      activeTimeframe: interval,
      onJumpToChart,
    }),
    [symbol, interval, layoutActive, onJumpToChart],
  );

  // Open the served-HTML preview. The SSE artifact carries only a port, so —
  // like ChatView — open immediately in a loading state, then resolve the
  // authenticated signed URL and swap it in (otherwise the viewer is blank).
  const handlePreview = useCallback((data: PreviewData) => {
    // Named on the entry so the dialog's open button reaches the app's link.
    const preview = { ...data, workspaceId: data.workspaceId ?? activeWorkspaceId ?? undefined };
    previewPortRef.current = preview.port;
    setDialogPayload({ type: 'preview', preview: { ...preview, loading: true } });

    if (preview.url || !activeWorkspaceId) return;

    getPreviewUrl(activeWorkspaceId, preview.port, preview.command)
      .then((result: { url: string }) => {
        if (previewPortRef.current !== preview.port) return; // closed / superseded
        const url = appendPathSuffix(result.url, preview.path);
        setDialogPayload({ type: 'preview', preview: { ...preview, url, loading: false } });
      })
      .catch((err: unknown) => {
        if (previewPortRef.current !== preview.port) return;
        setDialogPayload({
          type: 'preview',
          preview: { ...preview, url: '', loading: false, error: previewFailure(err) },
        });
      });
  }, [activeWorkspaceId]);

  const handleCloseDialog = useCallback(() => {
    previewPortRef.current = null;
    setDialogPayload(null);
  }, []);

  // Origin tag — symbol uppercased so AAPL/aapl collapse. Server validates
  // `platform` against ^[a-z_]+(:[A-Z0-9][A-Z0-9.-]*)?$ with max_length 50.
  // Only tag the origin with the symbol when the uppercased symbol already
  // satisfies that suffix shape (CN/HK symbols like 002851.SZ are digit-first)
  // AND fits the length budget (`market_view:` is 12 chars, so <=38 left).
  // Anything else — stray chars, over-long — falls back to the bare namespace
  // rather than mangling the symbol into a wrong, colliding tag or overflowing
  // the cap and 422ing the send.
  const platformValue = useMemo(() => {
    const s = (symbol || '').trim().toUpperCase();
    return /^[A-Z0-9][A-Z0-9.-]*$/.test(s) && s.length <= 38
      ? `market_view:${s}`
      : 'market_view';
  }, [symbol]);

  const readComposerOptions = useCallback(() => chatInputRef.current?.getModelOptions?.(), []);
  const chat = useChatMessages(activeWorkspaceId, initialThreadId, {
    onPreviewUrl: handlePreview,
    platform: platformValue,
    readComposerOptions,
  });

  const {
    messages,
    liveMessages,
    isLoading,
    isLoadingHistory,
    messageError,
    threadId,
    threadModels,
    stopWorkflow,
    getSubagentHistory,
    getTaskRuns,
    // HITL handlers: ask-user questions, workspace/hand-off/secretary proposals,
    // credit pauses and tool approvals. Without these wired into MessageList the
    // cards render but their Accept/Decline buttons are dead.
    handleAnswerQuestion,
    handleSkipQuestion,
    handleApproveCreateWorkspace,
    handleRejectCreateWorkspace,
    handleApproveStartQuestion,
    handleRejectStartQuestion,
    handleApproveAnalyst,
    handleRejectAnalyst,
    handleApproveSecretaryAction,
    handleRejectSecretaryAction,
    handleResumeCreditPause,
    handleApproveToolCall,
    handleRejectToolCall,
    // Turn/context state — drives the stop button, input gating, and the
    // interrupted / compaction status banners.
    pendingInterrupt,
    hasActiveSubagents,
    turnStatus: { workspaceStarting, cliQueue },
    isCompacting,
    setIsCompacting,
    compactionTokens,
    tokenUsage,
    forThread,
    // Feedback thumbs. Send, edit, regenerate and retry come from
    // useTranscriptFollow below.
    handleThumbUp,
    handleThumbDown,
    handleThumbDownFollowUp,
    feedbackByTurn,
    editDrafts,
  } = chat;

  // The market panel's thread is what the user is looking at — same active
  // contract as ChatAgent (no unseen dot for watched finishes, seen on open).
  useActiveThreadPublisher(hidden ? null : threadId);
  // A queued message opens its turn on the server, and this shows it.
  useForeignRunCatchUp({
    threadId,
    isActive: !hidden,
    busy: isLoading || isLoadingHistory,
    awaitingReportBack: chat.awaitingReportBack,
    isOwnRun: chat.isOwnRun,
    catchUp: chat.reconnectIfStaleRun,
  });
  // The thread once the server has named it; undefined for a new chat.
  const realThreadId = threadId && threadId !== '__default__' ? threadId : undefined;

  // The Chief of Staff's turn may start on another Default than the account's.
  const threadModel = useThreadModel({ threadId, isLoading, chiefOfStaff: scope === 'all' });
  const threadSubagents = useThreadSubagents({ threadId });
  const { toSend: subagentsToSend } = threadSubagents;
  const threadTuning = useThreadTuning({ threadId });
  const { toSend: tuningToSend } = threadTuning;

  // MarketView has no floating cards layer, so subagent rows resolve through
  // history only, and a run launched since the page loaded shows no progress.
  const subagentTelemetry = useHistoryTelemetry(getSubagentHistory, getTaskRuns);

  // Persist thread id per (workspace, symbol) + sync to URL once the workflow
  // assigns a real id.
  useEffect(() => {
    if (!threadId || threadId === '__default__') return;
    setMarketThreadId(activeWorkspaceId, symbol, threadId);
    editSearchParams((params) => params.set('thread', threadId), { replace: true });
    queryClient.invalidateQueries({ queryKey: queryKeys.threads.byWorkspace(activeWorkspaceId) });
  }, [threadId, symbol, activeWorkspaceId, editSearchParams, queryClient]);

  const showTranscript = messages.length > 0 || isLoading || isLoadingHistory;
  const follow = useStreamFollow(messagesContainer, transcript, { live: isLoading, loading: isLoadingHistory });
  // A thread opens on its newest turns: the rest of a page goes in behind
  // them, and older ones as the reader scrolls up.
  const { holdPlace } = follow;
  const { snapshot: olderHistory, load: loadOlderHistory, backfill } = chat.olderHistory;
  const getScrollRoot = useCallback(() => messagesContainer, [messagesContainer]);
  const transcriptReady = !hidden && !!messagesContainer && !isLoadingHistory;
  useHistoryBackfill({ snapshot: olderHistory, ready: transcriptReady, backfill, place: holdPlace });
  // What the next send summarizes first, which every turn the reader starts carries.
  const { summary: summaryHint, starters: summarized } = useNextSummary(chat);
  const notices = useComposerNotices({
    threadId,
    threadModel,
    subagents: threadSubagents,
    chat,
    summary: summaryHint,
    workspaceId: selectedWorkspaceId,
    chiefOfStaff: scope === 'all',
  });
  const { handleSendMessage, handleEditMessage, handleRegenerate, handleRetry } = useTranscriptFollow(
    { ...chat, ...summarized },
    follow,
    () => messagesContainer,
    readReplyScroll(preferences),
  );

  // The comments queued for this thread's next send, shown above the text
  // box, and the sender the chart's comment layer sends through. A comment
  // sent alone carries the chart's skill too, as every send here does.
  const { deck: commentDeck, take: takeQueuedComments, openers: commentOpeners } = useMarketCommentSends({
    threadId: realThreadId,
    workspaceId: activeWorkspaceId,
    running: isLoading,
    watch: chat.watchCommentSends,
    chatCovered: () => !!hidden,
    sendToChat: (artifactComments) => whenTaken((onTaken) => {
      const market = buildMarketSendContexts(symbol, interval, collectViews(), readLayout?.());
      return handleSendMessage('', market.contexts, null, {
        ...readComposerOptions(),
        artifactComments,
        onTaken,
        ...(market.chartViews.length > 0 ? { packContext: { chart_views: market.chartViews } } : {}),
        subagentsAllowed: subagentsToSend,
        ...tuningToSend,
      });
    }),
    onCommentSends,
    onOpenChartComment,
  });
  const deckComposer = useDeckComposer(chatInputRef);

  // Send: shape attachments + chart screenshot like ChatAgent does.
  const handleSend = useCallback(
    ({ message, files, commands, modelOptions }: ComposerSend) => {
      const send = buildMarketSendContexts(symbol, interval, collectViews(), readLayout?.(), commands);
      const { contexts } = send;
      const metaItems: AttachmentMeta[] = [];

      if (chartImage) {
        contexts.push({ type: 'image', data: chartImage, description: chartImageDesc || undefined });
        metaItems.push({ name: chartImageDesc?.split('\n')[0] || 'Chart', type: 'image', size: 0, dataUrl: chartImage });
      }
      const attached = attachmentSendParts(files);
      contexts.push(...attached.contexts);
      metaItems.push(...attached.meta);
      contexts.push(...snapshotSendParts(modelOptions.widgetSnapshots).contexts);

      const additionalContext = contexts.length > 0 ? contexts : null;
      const attachmentMeta = metaItems.length > 0 ? metaItems : null;
      // The queued comments go with every send, the text as their note.
      const artifactComments = takeQueuedComments(message);

      handleSendMessage(message, additionalContext, attachmentMeta, {
        ...modelOptions,
        ...(artifactComments ? { artifactComments } : {}),
        ...(send.chartViews.length > 0 ? { packContext: { chart_views: send.chartViews } } : {}),
        subagentsAllowed: subagentsToSend,
        ...tuningToSend,
      });
      onClearChartImage();
    },
    [symbol, interval, chartImage, chartImageDesc, handleSendMessage, onClearChartImage, subagentsToSend, tuningToSend, collectViews, readLayout, takeQueuedComments],
  );

  // Stop the running turn (the input's Stop button). Mirrors ChatView: the hook's
  // stopWorkflow aborts the stream reader, finalizes the open message with a
  // "Stopped" chip, and hard-cancels the backend run; we flip the stopped marker.
  const handleStop = useCallback(() => {
    setWasStopped(true);
    void stopWorkflow();
  }, [stopWorkflow]);

  // Clear the stopped marker once a new turn starts.
  useEffect(() => {
    if (isLoading) setWasStopped(false);
  }, [isLoading]);

  // Action slash commands (/compact, /offload). Mirrors ChatView's handler so
  // the input's action verbs do the same thing here.
  const handleAction = useCallback((cmd: ActionCommandLike) => {
    if (!realThreadId) return;
    const thread = forThread(realThreadId);

    const surfaceActionError = (err: unknown, fallbackKey: string, busyKey = 'chatView:chat.compactBusy') => {
      const resp = (err as { response?: { status?: number; data?: unknown } } | undefined)?.response;
      const detail = ((resp?.data ?? undefined) as { detail?: unknown } | undefined)?.detail;
      if (detail && typeof detail === 'object' && !Array.isArray(detail)) {
        const obj = detail as { code?: string; message?: string };
        // A user Stop cancels the backend call; the shared cancellation wrapper
        // returns 409 {code: "request_cancelled"} — report a clean stop, not an error.
        if (obj.code === 'request_cancelled') { thread.insertNotification(t('chatView:chat.compactionStopped'), 'info'); return; }
        if (obj.code === 'workflow_active') { thread.insertNotification(t(busyKey), 'warning'); return; }
        if (typeof obj.message === 'string' && obj.message.length > 0) { thread.insertNotification(obj.message, 'warning'); return; }
        thread.insertNotification(t(fallbackKey), 'warning');
        return;
      }
      if (typeof detail === 'string' && detail.length > 0) { thread.insertNotification(detail, 'warning'); return; }
      thread.insertNotification(t(fallbackKey), 'warning');
    };

    if (cmd.name === 'compact') {
      setIsCompacting?.('summarize');
      summarizeThread(realThreadId)
        .then((data: Record<string, unknown>) => {
          setIsCompacting?.(false);
          thread.landCompaction({
            notice: t('chatView:chat.compactedNotification', { from: data.original_message_count }),
            detail: (data.summary_text as string | undefined) || undefined,
          });
        })
        .catch((err: unknown) => { surfaceActionError(err, 'chatView:chat.compactionError'); setIsCompacting?.(false); });
    } else if (cmd.name === 'offload') {
      setIsCompacting?.('offload');
      offloadThread(realThreadId)
        .then((data: Record<string, unknown>) => {
          setIsCompacting?.(false);
          thread.landCompaction({
            notice: t('chatView:chat.offloadedNotification', {
              args: (data.offloaded_args as number) || 0,
              reads: (data.offloaded_reads as number) || 0,
            }),
            nextSummary: (data.next_summary as NextSummary | null | undefined) ?? null,
          });
        })
        .catch((err: unknown) => { surfaceActionError(err, 'chatView:chat.compactionError', 'chatView:chat.offloadBusy'); setIsCompacting?.(false); });
    }
  }, [realThreadId, setIsCompacting, forThread, t]);

  // Subagent navigation — chips deep-link to ChatAgent for full subagent view.
  const handleOpenSubagentTask = useCallback((info: SubagentInfo) => {
    if (!info.subagentId || !realThreadId) return;
    onNavigateSubagent?.(realThreadId, info.subagentId);
  }, [realThreadId, onNavigateSubagent]);

  // Main transcript only: the panel keeps no subagent cards (it hands the
  // chat engine no card updater), so a subagent's own rows never render here
  // and there is no transcript of theirs to search.
  const getToolCallProcess = useToolCallLookup(messages);

  // A row whose record the transcript no longer holds still opens the dialog:
  // it says the call is gone, where a swallowed click reads as a dead row.
  const handleToolCallDetailClick = useCallback((toolCallId: string) => {
    setDialogPayload({ type: 'toolcall', toolCallId });
  }, []);

  // Steering the agent finished without reading, edit text whose message is
  // gone, and the files of a send a stop held back come back to the composer,
  // beside whatever was typed there since.
  useComposerGiveBack(chatInputRef, chat);
  // A widget's prompt calls send as the box's send would, with the chart's
  // skill and views; a new chat opens in the panel, as its "new chat" does.
  const sendFromWidget = (text: string, parts: WidgetSendParts, options: SendOptions) => {
    const market = buildMarketSendContexts(symbol, interval, collectViews(), readLayout?.());
    return handleSendMessage(text, [...market.contexts, ...parts.contexts], null, {
      ...options, ...parts.options, ...(market.chartViews.length > 0 ? { packContext: { chart_views: market.chartViews } } : {}),
    });
  };
  const widgetPrompts = useWidgetPromptActions({
    chatInputRef,
    sendHeld: isLoadingHistory || !!pendingInterrupt || !!captureStatus || !!isCompacting,
    send: (text, parts) => sendFromWidget(text, parts, { ...readComposerOptions(), subagentsAllowed: subagentsToSend, ...tuningToSend }),
    openThread: (text, parts, carry) => onStartThread({ text, parts, options: carry }),
    readCarry: () => newThreadCarry(readComposerOptions(), threadSubagents, threadTuning.tuning),
  });
  // The first message of a chat a widget's startThread opened, once its
  // engine has mounted. The guard is set when it goes, so a strict-mode
  // remount reschedules rather than drops it.
  const firstSentRef = useRef(false);
  const sendFirst = useStableHandler((first: WidgetFirstSend) => {
    firstSentRef.current = true;
    sendFromWidget(first.text, first.parts, first.options);
  });
  useEffect(() => {
    if (!firstSend || firstSentRef.current) return;
    const timer = setTimeout(() => sendFirst(firstSend), 100);
    return () => clearTimeout(timer);
  }, [firstSend, sendFirst]);

  const { onPublishFile, dialog: publishDialog } = usePublishFile(activeWorkspaceId);
  const shared = useSharedThreadView(activeWorkspaceId, messages, isLoading, pendingInterrupt);
  const othersTurn = publishDialog && isLoading ? shared.othersTurn : null;
  const computerHold = useComputerHold({
    threadId: realThreadId, workspaceId: activeWorkspaceId, chat, shared: shared.view, othersTurn: !!shared.othersTurn,
  });
  const threadMessage = useThreadMessageAction({
    workspaceId: othersTurn ? null : activeWorkspaceId,
    chat,
    handleSendMessage,
    readOptions: () => ({ ...readComposerOptions(), subagentsAllowed: subagentsToSend, ...tuningToSend }),
  });
  // The panel's transcript action surface, identity-stable across streamed
  // chunks: the chat engine rebuilds its handlers per render, and a fresh
  // value here would re-render every settled bubble in the panel.
  const { messageActions } = useMessageActionBundles({
    onOpenArtifactComment: commentOpeners,
    onOpenSubagentTask: handleOpenSubagentTask,
    onToolCallDetailClick: handleToolCallDetailClick,
    onAnswerQuestion: handleAnswerQuestion,
    onSkipQuestion: handleSkipQuestion,
    onApproveCreateWorkspace: handleApproveCreateWorkspace,
    onRejectCreateWorkspace: handleRejectCreateWorkspace,
    onApproveStartQuestion: handleApproveStartQuestion,
    onRejectStartQuestion: handleRejectStartQuestion,
    onApproveAnalyst: handleApproveAnalyst,
    onRejectAnalyst: handleRejectAnalyst,
    onApproveSecretaryAction: handleApproveSecretaryAction,
    onRejectSecretaryAction: handleRejectSecretaryAction,
    onResumeCreditPause: handleResumeCreditPause,
    onApproveToolCall: handleApproveToolCall,
    onRejectToolCall: handleRejectToolCall,
    onEditMessage: handleEditMessage,
    onRegenerate: handleRegenerate,
    onRetry: handleRetry,
    editDrafts,
    onThumbUp: handleThumbUp,
    onThumbDown: handleThumbDown,
    onThumbDownFollowUp: handleThumbDownFollowUp,
    widgetPrompts,
    onRevealMessage: follow.reveal,
    onPublishFile,
    // A thread the server has named, so a failed turn's banner can offer "Report this".
    reportThreadId: realThreadId,
    chatInputRef,
  });

  // In the Chief of Staff, carry the source thread/workspace into a hand-off
  // proposal so its "open in chat" deep-link lands back here. Null in a
  // workspace, since only the Chief of Staff hands work off to the workspaces.
  // Memoized: a fresh object per render would defeat the memoized bubbles downstream.
  const dispatcherContext = useMemo(
    () => (scope === 'all' && realThreadId ? { threadId: realThreadId, workspaceId: activeWorkspaceId } : null),
    [scope, realThreadId, activeWorkspaceId],
  );

  // What each turn on screen ran, for the composer's persistent rule.
  const threadTurnModels = useMemo(() => turnModelsOf(messages), [messages]);
  const showQuickQueries = messages.length === 0 && !isLoading && !isLoadingHistory;

  // Continue the current conversation in the full ChatView page. `/chat/t/:id`
  // resolves the thread's workspace on its own; we also pass it via state to
  // skip the lookup. Available once a real thread exists.
  const handleOpenInChat = useCallback(() => {
    if (!realThreadId) return;
    navigate(`/chat/t/${realThreadId}`, {
      state: { workspaceId: activeWorkspaceId },
    });
  }, [navigate, realThreadId, activeWorkspaceId]);

  // Shared styling for the header's right-hand action chip.
  const headerBtnStyle: React.CSSProperties = {
    display: 'flex',
    alignItems: 'center',
    gap: 5,
    flexShrink: 0,
    padding: '4px 10px',
    borderRadius: 8,
    fontSize: '0.75rem',
    fontWeight: 500,
    cursor: 'pointer',
    transition: 'background var(--motion-quick) var(--ease-out), border-color var(--motion-quick) var(--ease-out), color var(--motion-quick) var(--ease-out)',
  };
  const headerBtnClass = 'border border-(--color-border-default) text-(--color-text-secondary) hover:bg-(--color-bg-hover) hover:border-(--color-border-elevated) hover:text-(--color-text-primary)';

  // Session title: first user message text (truncated) or fallback to "New chat".
  const newChatLabel = t('marketView:chatHistory.newChat');
  const activeTitle = useMemo(() => {
    if (!realThreadId) return newChatLabel;
    const firstUser = (messages as unknown as Array<Record<string, unknown>>).find(
      (m) => (m.role as string) === 'user',
    );
    const raw = (firstUser?.content as string) || '';
    const trimmed = raw.trim();
    if (!trimmed) return newChatLabel;
    return trimmed.length > 40 ? `${trimmed.slice(0, 40)}…` : trimmed;
  }, [messages, realThreadId, newChatLabel]);

  return (
    <div className="market-panel">
      {/* Header — session title (left) doubles as history dropdown trigger.
          When navigated from chat, a compact "Return to Chat" chip sits at the
          right so it never overlaps the message input. */}
      <div
        style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          gap: 8,
          padding: '6px 12px',
          borderBottom: '1px solid var(--color-border-muted)',
          flexShrink: 0,
        }}
      >
        <MarketChatHistoryButton
          workspaceId={activeWorkspaceId}
          activeThreadId={threadId === '__default__' ? null : threadId}
          activeTitle={activeTitle}
          onSelectThread={onSelectThread}
          onStartNewChat={onStartNewChat}
        />
        {realThreadId ? (
          <button
            type="button"
            onClick={handleOpenInChat}
            title={t('marketView:chatPanel.openInChat')}
            className={headerBtnClass}
            style={headerBtnStyle}
          >
            <MessageSquare style={{ width: 13, height: 13 }} />
            {t('marketView:chatPanel.openInChat')}
          </button>
        ) : onReturnToChat ? (
          <button
            type="button"
            onClick={onReturnToChat}
            className={headerBtnClass}
            style={headerBtnStyle}
          >
            <ArrowLeft style={{ width: 13, height: 13 }} />
            {t('marketView:chatPanel.returnToChat')}
          </button>
        ) : null}
      </div>

      {/* Messages */}
      <div
        ref={setMessagesContainer}
        style={{ flex: 1, minHeight: 0, overflowY: 'auto', overflowX: 'hidden' }}
      >
        {!showTranscript ? (
          <div className="market-chat-empty-state" style={{ height: '100%' }}>
            <LogoLoading size={60} color="var(--color-accent-overlay)" />
            <p className="market-chat-empty-text" style={{ marginTop: 16 }}>
              {t('marketView:chatPanel.startConversation')}
            </p>
            {messageError && (
              <div style={{ margin: '16px 24px 0', maxWidth: '100%', width: '100%' }}>
                <ErrorBanner error={messageError} reportThreadId={realThreadId} />
              </div>
            )}
          </div>
        ) : (
          <HistoryFloor history={olderHistory}>
            <div ref={setTranscript} style={{ padding: '16px 24px', maxWidth: '100%' }}>
              <OlderHistoryRow
                getRoot={getScrollRoot}
                status={olderHistory.status}
                canLoad={transcriptReady && olderHistory.status === 'idle'}
                onLoad={() => void loadOlderHistory(holdPlace)}
              />
              <ChartSurfaceContext value={chartSurface}>
                <SubagentTelemetryContext value={subagentTelemetry}>
                  <MessageActionsProvider actions={messageActions}>
                    <DispatchStatusProvider>
                      <LiveMessageList
                        store={liveMessages}
                        isLoading={isLoading}
                        isLoadingHistory={isLoadingHistory}
                        feedbackByTurn={feedbackByTurn}
                        dispatcherContext={dispatcherContext}
                        holding={computerHold.holding}
                        awaitsComputer={computerHold.awaitsComputer}
                      />
                    </DispatchStatusProvider>
                  </MessageActionsProvider>
                  <ThreadMessageContext value={threadMessage}>
                    {publishDialog}
                  </ThreadMessageContext>
                </SubagentTelemetryContext>
              </ChartSurfaceContext>
              {computerHold.notice && <div className="pt-3">{computerHold.notice}</div>}
              {messageError && (
                <div style={{ margin: '8px 0' }}>
                  <ErrorBanner error={messageError} reportThreadId={realThreadId} />
                </div>
              )}
            </div>
          </HistoryFloor>
        )}
      </div>

      {/* Quick queries (empty state) */}
      {showQuickQueries && quickQueries.length > 0 && (
        <div className="market-quick-queries">
          {quickQueries.map((q, i) => (
            <button key={i} className="market-quick-query-card" onClick={() => onQuickQuery(q)}>
              {q}
            </button>
          ))}
          <button
            className="market-quick-query-shuffle"
            onClick={onShuffleQueries}
            title={t('marketView:otherSuggestions')}
            aria-label={t('marketView:otherSuggestions')}
          >
            <RefreshCw size={13} />
          </button>
        </div>
      )}

      {/* Status banners: background subagents, workspace warming, and context
          compaction. Mirrors the indicators ChatView shows above its input. */}
      {((hasActiveSubagents && !isLoading)
        || workspaceStarting
        || cliQueue
        || isCompacting
        || threadModel.retired) && (
        <div style={{ padding: '0 12px', display: 'flex', flexDirection: 'column', gap: 6 }}>
          {hasActiveSubagents && !isLoading && (
            <div style={bannerStyle('transparent')}>
              <span style={{ position: 'relative', display: 'flex', height: 8, width: 8 }}>
                <span style={{ position: 'absolute', display: 'inline-flex', height: '100%', width: '100%', borderRadius: '9999px', background: 'var(--color-accent-primary)', opacity: 0.6 }} className="animate-ping motion-reduce:animate-none" />
                <span style={{ position: 'relative', display: 'inline-flex', borderRadius: '9999px', height: 8, width: 8, background: 'var(--color-accent-primary)' }} />
              </span>
              <span>{t('chatView:chat.backgroundTasksRunning')}</span>
            </div>
          )}
          {workspaceStarting && (
            <div style={bannerStyle('transparent')}>
              <span aria-hidden="true" style={{ flexShrink: 0 }}>
                <Loader size={14} className="text-(--color-accent-primary)" />
              </span>
              <span>{t(workspaceStarting === 'archived' ? 'chatView:chat.workspaceRestoring' : 'chatView:chat.workspaceStarting')}</span>
            </div>
          )}
          {cliQueue && <CliQueueLine wait={cliQueue} />}
          {isCompacting && (
            <div style={bannerStyle('transparent')}>
              <span aria-hidden="true" style={{ flexShrink: 0 }}>
                <Loader size={14} className="text-(--color-accent-primary)" />
              </span>
              <span>{t(isCompacting === 'offload' ? 'chatView:chat.offloading' : 'chatView:chat.compacting')}</span>
              {isCompacting === 'summarize' && compactionTokens != null && (
                <span className="tabular-nums" style={{ color: 'var(--color-text-quaternary)' }}>
                  {t('chatView:chat.compactingTokens', { value: compactNumber(compactionTokens, locale) })}
                </span>
              )}
            </div>
          )}
          {/* Inset like the banners beside it. What else the thread says
              about the next send is on the composer's controls. */}
          {threadModel.retired && <RetiredModelNotice {...threadModel.retired} className="px-3" />}
        </div>
      )}

      {captureStatus}
      <QueuedTray chat={chat} composer={chatInputRef} />
      <ChatInput
        threadTurnModels={threadTurnModels}
        sendHeld={!!captureStatus}
        ref={chatInputRef}
        onSend={handleSend}
        draftKey={threadId && threadId !== '__default__' ? draftKeys.thread(threadId) : draftKeys.market}
        disabled={isLoadingHistory || !!pendingInterrupt}
        onStop={handleStop}
        onAction={handleAction}
        isLoading={isLoading}
        scope={scope}
        onScopeChange={onScopeChange}
        model={threadModel.model}
        sendModel={threadModel.sendModel}
        onPickModel={threadModel.pickModel}
        subagentsAllowed={threadSubagents.allowed}
        onToggleSubagents={threadSubagents.setAllowed}
        tuning={threadTuning.tuning}
        onPickReasoningEffort={threadTuning.setReasoningEffort}
        onPickSpeed={threadTuning.setSpeed}
        emptyWorkspacesHint={emptyWorkspacesHint}
        workspaces={workspaces}
        selectedWorkspaceId={selectedWorkspaceId}
        onWorkspaceChange={onWorkspaceChange}
        onCaptureChart={onCaptureChart}
        chartImage={chartImage}
        onRemoveChartImage={onClearChartImage}
        prefillMessage={prefillMessage}
        onClearPrefill={onClearPrefill}
        hasExternalContext={commentDeck.ready.length > 0}
        deck={(
          <QueuedCommentDeck
            deck={commentDeck}
            running={isLoading}
            onOpen={commentOpeners}
            {...deckComposer}
          />
        )}
        placeholder={
          wasStopped && !isLoading && !pendingInterrupt
            ? t('chatView:chat.placeholderStopped')
            : (commentDeck.placeholder ?? placeholder ?? t('marketView:chatPanel.defaultPlaceholder'))
        }
        threadModels={threadModels}
        tokenUsage={tokenUsage}
        tokenUsagePending={isLoadingHistory}
        threadId={threadId}
        notices={notices}
      />

      {/* What a running command has printed is read off the thread it runs in. */}
      <ThreadCommandsContext value={realThreadId ?? null}>
        <MarketDetailDialog payload={hidden ? null : dialogPayload} onClose={handleCloseDialog} getToolCallProcess={getToolCallProcess} />
      </ThreadCommandsContext>
    </div>
  );
}
