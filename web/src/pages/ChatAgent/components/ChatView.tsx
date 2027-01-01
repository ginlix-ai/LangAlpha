import { RuleRow } from '@/components/organization/RuleRow';
import { othersTurnWords } from '@/lib/turnRefusal';
import { SharedThreadContext } from './messageList/SharedThreadContext';
import { useSharedThreadView } from '../hooks/useSharedThreadView';
import { useSharedEntry, useWorkspaceCapabilities } from '@/hooks/useSharedWorkspaces';
import React, { Suspense, useEffect, useEffectEvent, useId, useLayoutEffect, useRef, useState, useCallback, useMemo } from 'react';
import { useLocation, useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { MessageSelectionQuote } from './selectionQuote/MessageSelectionQuote';
import { ArrowLeft, PanelRight, Menu, Users } from 'lucide-react';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useStableHandler } from '@/hooks/useStableHandler';
import { useLatestRef } from '@/hooks/useLatestRef';
import { usePageTabLeaveGuard } from '@/components/PageTabs/usePageTabLeaveGuard';
import { ScrollArea } from '../../../components/ui/scroll-area';
import { usePreferences } from '@/hooks/usePreferences';
import { usePlanReader } from '@/hooks/useClaudeCodePlan';
import { planActionText } from '@/lib/claudeCodePlan';
import { readReplyScroll } from '@/lib/replyScroll';
import {
  readStreamingMode,
  readToolCallLayout,
  readTurnDisplay,
  TranscriptDisplayContext,
  type TranscriptDisplay,
} from '@/lib/transcriptDisplay';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { cn } from '@/lib/utils';
import { invalidateSubagents } from '@/hooks/useSubagents';
import { markHandoffReady } from '@/pages/Onboarding/welcome/handoff';
import { ChatAppsPromptCard } from '@/pages/Onboarding/ChatAppsPromptCard';
import { cardDownloadKey, trackPending } from '../utils/downloadNotice';
import { summarizeThread, offloadThread, cancelSubagentTask, triggerFileDownload, resolveWorkspaceFile, sendSteerNow, type NextSummary } from '../utils/api';
import { downloadTarget } from '../utils/fileRefResolver';
import { automationsSavedFromQuery, useLiveThread } from '../utils/threadQueries';
import { toast } from '@/components/ui/use-toast';
import { mergeWarmingDisplay } from '../utils/warmWorkspace';
import { useChatMessages } from '../hooks/useChatMessages';
import { BROWSER_FEATURE } from '../hooks/useBrowserHere';
import { useThreadModel } from '../hooks/useThreadModel';
import { useThreadSubagents } from '../hooks/useThreadSubagents';
import { useThreadTuning } from '../hooks/useThreadTuning';
import { useForeignRunCatchUp } from '../hooks/useForeignRunCatchUp';
import { useComputerFolders } from '../hooks/useComputerFolders';
import { useComputer } from '../hooks/useComputers';
import { useHomePlacement } from '../hooks/useHomePlacement';
import { saveChatSession, getChatSession, clearChatSession } from '../hooks/utils/chatSessionRestore';
import type { PreviewData } from '../hooks/utils/types';
import { useCardState } from '../hooks/useCardState';
import { useWorkspace } from '@/hooks/useWorkspace';
import { classifyAgentPath, isSubagentFilePath } from '../utils/agentPaths';
import { fileArtifactPath } from '../utils/fileArtifact';
import type { FileOperationArtifactPayload } from '@/types/api';
import { taskIdFromAgentId } from '../utils/agentId';
import {
  routeStopAction,
  compactionErrorCode,
  isUserStoppedCompaction,
  shouldClearCompactingFlag,
  isManualCompactionInFlight,
} from '../utils/compactionControl';
import './FilePanel.css';
import ChatInput, { type ChatInputHandle } from '../../../components/ui/chat-input';
import type { ComposerSend, ContextPayload } from '../../../components/ui/chat-input.types';
import { SideChats } from './filePanel/SideChats';
import { createSideChat, liveSideContext, rememberSideDraft, SideChatParent } from './filePanel/sideChat';
import { attachmentSendParts } from '../utils/fileUpload';
import { snapshotSendParts } from '../utils/widgetPrompt';
import { newThreadCarry } from './chatView/newThreadCarry';
import { hostSendParts } from './chatView/hostSendParts';
import { useWidgetPromptActions } from './chatView/useWidgetPromptActions';
import { LiveMessageList } from './MessageList';
import { MessageActionsProvider } from './messageList/MessageActionsContext';
import { useTranscriptReader } from './filePanel/transcriptStore';
import { SubagentTranscript } from './chatView/SubagentTranscript';
import { SubagentTelemetryContext } from './SubagentTelemetryContext';
import { WorkflowRunContext } from './WorkflowRunContext';
import WorkflowRunDetail from './WorkflowRunDetail';
import { WORKFLOW_TASK_TYPE } from '../session/subagents/workflowRunState';
import { isTaskLive } from '../session/subagents/subagentStatus';
import { threadPath } from '../utils/chatRoutes';
import { withFind } from '../utils/findRoute';
import { ChatBreadcrumb } from './chatView/ChatBreadcrumb';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { useChatTrail } from './chatView/useChatTrail';
import ChatMinimap from './ChatMinimap';
import { DispatchStatusProvider } from '../hooks/useAnalystDispatchStatus';
import JumpToLatestPill from './JumpToLatestPill';
import { useTurnEndBelowView } from './chatView/useTurnEndBelowView';
import { TurnEndContext } from './messageList/turnEnd';
import { useComputerHold } from './chatView/useComputerHold';
import ShareButton from './ShareButton';
import { WorkspaceProvider } from '../contexts/WorkspaceContext';
import { LinkActionsContext, type LinkedPlace } from '../contexts/LinkActionsContext';
import type { BrowserUse } from '../session/stream/browserUse';
import { RouteLeaveGuardContext } from '../contexts/RouteLeaveGuardContext';
import SubagentStatusBar from './SubagentStatusBar';
import { ComposerTray, ComposerTrayStrip } from './chatView/ComposerTray';
import { ReconnectingChip } from './chatView/trayChips';
import { ComposerStatusBar } from './chatView/ComposerStatusBar';
import { ComposerGround } from './chatView/ComposerGround';
import { TrayDock } from './chatView/trayLiquid';
import { readComposerTray } from '@/lib/composerTray';
import { useThreadStatusValue } from './chatView/useThreadStatusValue';
import { ThreadStatusContext } from './chatView/threadStatus';
import { useHistoryBackfill } from './chatView/useHistoryBackfill';
import { useFocusTurn } from './chatView/useFocusTurn';
import { useFoundInPane } from './chatView/useFoundInPane';
import { useThreadFind } from './chatView/useThreadFind';
import { FindBar, JumpLoading } from './chatView/FindBar';
import { PaletteSearchButton } from '@/components/nav/PaletteSearchButton';
import { OlderHistorySkeleton } from './chatView/OlderHistorySkeleton';
import { useThreadCommands } from '../hooks/useCommands';
import { useThreadProgress } from '@/lib/jobProgress/threadProgress';
import { ThreadCommandsContext } from './commands/threadCommandsContext';
import { ChatCommentSendsProvider, useChatCommentSends, whenTaken } from './artifactComments/useChatCommentSends';
import { DockableComposer } from './chatView/composerDock';
import { ComposerDockContext } from './chatView/useComposerDock';
import { useChatCover, useChatCoverReads } from './chatView/useChatCover';
import { useComposerGiveBack } from './chatView/useComposerGiveBack';
import { ThreadMessageContext, useThreadMessageAction } from '../contexts/ThreadMessageContext';
import { usePublishFile } from './chatView/usePublishFile';
import { DockTurnStatus } from './chatView/DockTurnStatus';
import { QueuedTray } from './chatView/QueuedTray';
import { QueuedCommentDeck } from './artifactComments/QueuedCommentDeck';
import { useDeckComposer } from './artifactComments/useDeckComposer';
import { packCommentOpeners } from './artifactComments/commentTargets';
import { useTrayFold } from './chatView/useTrayFold';
import { ErrorBanner } from '@/components/ui/error-banner';
import { motion, AnimatePresence, type PanInfo } from '@/lib/framer';
import { DURATION, EASE_COLLAPSE, SPRING_FOLD, TWEEN } from '@/lib/motion';
import { MobileBottomSheet } from '@/components/ui/mobile-bottom-sheet';
import { importAgain } from '@/lib/importAgain';
import { lazyView, preloadableLazy, useViewLoaded } from '@/lib/lazyWithMotion';



// Preloadable: a lazy panel suspends on its first render even with its code
// in, and its boundary's 300ms reveal throttle left a preloaded panel blank.
const FilePanel = preloadableLazy(withCopy(importAgain(() => import('./FilePanel')), ['publish', ...__PACK_COPY_FILE_PANEL__]));
const loadFilePanel = FilePanel.preload;
/** The panel once its code is in, and `loading` until then. Hovering its button
 *  loads it ahead, but an agent that opens it mid-reply comes with no hover. */
function PanelOnceLoaded({ loading = null, children }: { loading?: React.ReactNode; children: React.ReactNode }): React.ReactNode {
  return useViewLoaded(FilePanel) ? children : loading;
}
// The panel opens on the fold spring, which leaves the chat's edge almost
// where it was for the first frames, and shuts on the collapse curve, as a
// fold does, the fade outrunning it.
const PANEL_OPEN = { width: SPRING_FOLD, opacity: TWEEN.quick };
const PANEL_EXIT = { width: 0, opacity: 0, transition: { width: { duration: DURATION.fold, ease: EASE_COLLAPSE }, opacity: TWEEN.exit } };
const DetailPanel = lazyView(importAgain(() => import('./DetailPanel')));
const PreviewViewer = React.lazy(() => import('./viewers/PreviewViewer'));

import type { SendOptions } from '../session/types';
import type {
  LocationState,
  ActionCommand,
  ChatViewProps,
} from './chatView/types';
import { RuntimeUpgrade } from './RuntimeUpgrade';
import { TranscriptStatus, type ThreadNotice } from './chatView/TranscriptStatus';
import { CompactingLine } from './chatView/CompactingLine';
import { compactionOf } from './chatView/compaction';
import { newestTurnUnstarted } from './messageList/turnProjection';
import { useLiveSelect } from '../session/stream/liveMessages';
import { useComposerNotices } from './chatView/useComposerNotices';
import { useNextSummary } from '../hooks/useNextSummaryHint';
import { ChatDiskWarning } from './chatView/ChatDiskWarning';
import { HomePlacementNotice } from './chatView/HomePlacementNotice';
import { ChatRestoreOffer } from './chatView/ChatRestoreOffer';
import { useToolCallAnnouncer } from './chatView/useToolCallAnnouncer';
import { MobileNavDrawer } from './chatView/MobileNavDrawer';
import { useChatScroll } from './chatView/useChatScroll';
import { resolveScrollViewport } from '../utils/scrollDom';
import { useThreadOpenShown } from './chatView/useThreadOpenShown';
import { useStreamFollow } from './chatView/transcriptFollow';
import { OlderHistoryRow } from './chatView/OlderHistoryRow';
import { isTurnOpen, useTranscriptFollow } from './chatView/useTranscriptFollow';
import { useSubagentTabs } from './chatView/useSubagentTabs';
import { useRightPanel } from './chatView/useRightPanel';
import { useTaskTranscripts } from './chatView/toolCallLookup';
import { handChatStrips, releaseChatStrips } from './filePanel/freshStrips';
import { handOffToggleFocus } from './filePanel/panelToggleFocus';
import { packTabView } from './filePanel/tabViews';
import { PanelLoadingStrip } from './filePanel/PanelLoadingStrip';
import { usePanelContext } from './filePanel/usePanelContext';
import { usePanelFiles } from './chatView/usePanelFiles';
import { PackChatProviders, PackThreadProviders } from './chatView/packProviders';
import { createSendContext } from './chatView/sendContext';
import { useMessageActionBundles } from './chatView/useMessageActionBundles';
import { usePickThenRetry } from './chatView/usePickThenRetry';
import { useForkThread } from './chatView/useForkThread';
import { ForkedFromLink } from './chatView/ForkedFromLink';
import type { SubagentInfo } from './messageList/types';
import { ThreadPrivacyRow } from './chatView/threadPrivacy';
import { useSuggestedMessage } from './chatView/useSuggestedMessage';
import { useThreadPrivacy } from './chatView/useThreadPrivacy';
import { withCopy } from '@/i18n';
import { draftKeys } from '@/lib/composerDrafts';
import { useBotChat } from './bots/useBotChat';
import { publishComposerHeight } from './chatView/composerHeight';
import { composerPlaceholder, queueShortcutLabel } from './chatView/composerPlaceholder';
import { useBotDescriptionNotice } from './bots/useBotDescriptionNotice';
import { BotChatTitle, BotHeaderMenu, BotSettingsButton, SharedBotChatNote } from './bots/BotChatHeader';
import { mayShareBotChat } from '@/lib/bots';
import { ThreadHandle } from './chatView/ThreadHandle';
import { BotMotionContext, type BotMotionHandle } from './bots/useBotChatMotion';
import { BotChatEmpty } from './bots/BotChatEmpty';
import { GroupChatWorkFoot } from './bots/GroupChatWorkFoot';
import { turnModelsOf } from '@/lib/modelTuning';

// Clears the composer floating over the transcript's bottom edge (its height
// is published as --composer-h), plus a small gap above it. The content
// re-declares the variable so a change stops here: inherited, it restyled the
// whole transcript on every frame the composer resized (1.3ms a change on a
// three-turn thread, against 0.1ms, and growing with the thread).
const TRANSCRIPT_BOTTOM_PAD = 'pb-[calc(var(--composer-h,0px)+0.5rem)] *:[--composer-h:initial]';
// A drawn scrollbar takes its width from one side of the transcript, which
// would centre the column off the composer floating over the whole width.
// The same width kept free on the other side holds them on one axis, and
// keeps it while a short thread has no scrollbar yet. A hidden or overlay
// scrollbar keeps no width on either side.
const TRANSCRIPT_SCROLL = 'h-full w-full *:[scrollbar-gutter:stable_both-edges]';

// The transcript column's width beside the minimap. Inline rather than a
// second max-w utility, which cn() would merge away with max-w-3xl: that class
// is the column's mark, which the scroll code (resolveScrollContent) and the
// e2e probes find it by.
const BESIDE_MINIMAP: React.CSSProperties = { maxWidth: 'min(48rem, calc(100% - 3rem))' };

/** Whether a navigation brings a message to send at once: cards or files alone are one with no text. */
const carriesSend = (state: LocationState | null | undefined): boolean =>
  !!(state?.initialMessage || state?.hiddenOpener || state?.additionalContext?.length);

function ChatView({ workspaceId, threadId, initialTaskId, onBack, workspaceName: initialWorkspaceName, isActive = true, onThreadResolved, warmingState = false }: ChatViewProps): React.ReactElement | null {
  const { t } = useTranslation();
  const isMobile = useIsMobile();
  const containerRef = useRef<HTMLDivElement>(null);
  const chatInputRef = useRef<ChatInputHandle>(null);
  const location = useLocation();
  const navigate = useNavigate();
  const { preferences } = usePreferences();
  const replyScroll = readReplyScroll(preferences);
  const marketWatchEnabled = useFeatureEnabled('market_watch');
  const queryClient = useQueryClient();
  const initialMessageSentRef = useRef(false);
  // A message another page brought, from when its route state is cleared until
  // its send settles: the new chat is that message's, not the workspace's
  // unsent draft's.
  const [kickoffSending, setKickoffSending] = useState(false);
  const state = location.state as LocationState | null;
  // The workspace row drives the header title and names Home. It
  // has to come from the shared detail query rather than a mount-time snapshot:
  // a rename invalidates that key, and this view outlives the rename (it is
  // kept mounted by the ChatView LRU, whose own copy of the name never
  // refreshes). The prop is only the pre-fetch seed.
  const { data: workspaceRecord } = useWorkspace(workspaceId);

  // Home, named by its row. Home runs the Chief of Staff as a full agent,
  // and it dispatches work into other workspaces: hand-off cards open the threads
  // it started, report-backs land here, and file links reach into the
  // workspaces that wrote them.
  const isHome = isHomeWorkspace(workspaceRecord);
  // Home is named for what it stands for.
  const workspaceName = (isHome ? t('agents.chiefOfStaff') : workspaceRecord?.name) || initialWorkspaceName || '';

  // The model a navigation's first message goes out with, captured at mount:
  // ChatAgent keeps up to five ChatViews rendered at once (display:none, not
  // unmounted) and they all read the same current location, and the
  // auto-send below clears the route state.
  const [navModel] = useState(() => (typeof state?.model === 'string' && state.model ? state.model : null));
  // The navigation bringing a new thread's first message, with the landing
  // composer's Subagents, effort and speed picks. Read per navigation
  // rather than frozen: a new chat's view stays cached while unsent, and the
  // next one takes it up.
  const landingNav =
    isActive && threadId === '__default__' && carriesSend(state) ? state : null;
  const subagentsLanding = landingNav
    ? { key: location.key, allowed: typeof landingNav.subagentsAllowed === 'boolean' ? landingNav.subagentsAllowed : null }
    : null;
  const tuningLanding = landingNav
    ? {
      key: location.key,
      reasoningEffort: typeof landingNav.reasoningEffortOverride === 'string' ? landingNav.reasoningEffortOverride : null,
      speed: landingNav.speedOverride ?? null,
    }
    : null;
  // The thread the welcome flow opens, captured at mount for the same reason.
  // The flow hands its conversation over as a view transition
  // (welcome/handoff.ts), which lands on this view's parts and waits for it to
  // draw the agent at work.
  const [kickoffView] = useState(() => isActive && state?.handoff === true);



  // Active agent in main view (default: 'main', or from URL taskId)
  const [activeAgentId, setActiveAgentId] = useState(
    initialTaskId ? `task:${initialTaskId}` : 'main'
  );
  // The turns the main list has drawn running. Kept here, one view per
  // thread, since that list unmounts while a subagent tab is open.
  const [mainRanHere] = useState(() => new Set<number>());
  // Show system files in FilePanel (.agents/, code/, tools/, etc.)
  const [showSystemFiles, setShowSystemFiles] = useState(
    () => localStorage.getItem('filePanel.showSystemFiles') === 'true'
  );
  // Track whether the user hard-stopped the current turn (drives the
  // "⏹ Stopped" marker + placeholder). Cleared on the next send.
  const [wasStopped, setWasStopped] = useState(false);
  // Track intentional back navigation (skip session save on unmount)
  const intentionalExitRef = useRef(false);
  // Ref mirrors isActive prop for use in unmount cleanup closures (R1). Written
  // here rather than through useLatestRef so the hooks lint can see it carries a
  // value, not a node, where the unmount cleanup reads it.
  const isActiveRef = useRef(isActive);
  useLayoutEffect(() => {
    isActiveRef.current = isActive;
  });

  // The mobile nav drawer. Desktop navigation is the app-shell AppSidebar.
  const [navPanelVisible, setNavPanelVisible] = useState(false);
  const handleNavMinimize = useCallback(() => setNavPanelVisible(false), []);

  // Subagent cards. Called before useChatMessages, which writes them.
  const {
    cards,
    updateSubagentCard,
    clearSubagentCards,
  } = useCardState();

  // Navigate to a newly created workspace with an optional starter question
  const handleWorkspaceCreated = useCallback(({ workspaceId: newWsId, question }: { workspaceId?: string; question?: string }) => {
    if (!newWsId) return;
    const path = `/chat/t/__default__`;
    const navState = { workspaceId: newWsId, ...(question ? { initialMessage: question } : {}) };
    navigate(path, { state: navState });
  }, [navigate]);

  // Workspace files, shared between FilePanel and ChatInput, and declared
  // before useChatMessages so the agent's writes can refresh them.
  const {
    override: filePanelWorkspaceId,
    setOverride: setFilePanelWorkspaceId,
    shownWorkspaceId: panelWorkspaceId,
    files: workspaceFiles,
    truncated: filesTruncated,
    loading: filesLoading,
    error: filesError,
    refresh: refreshFiles,
    refreshAfterWrite,
    mentionFiles,
    mentionFilesLoading,
    panelOrigin,
  } = usePanelFiles({ isHome, workspaceId, workspaceName, includeSystem: showSystemFiles });
  // A path names a sibling by its folder from the workspace it was written
  // in: the chat's for the transcript, the panel's for the files it shows.
  const chatFolders = useComputerFolders(workspaceId);
  const otherPanelFolders = useComputerFolders(panelWorkspaceId === workspaceId ? null : panelWorkspaceId);
  const panelFolders = panelWorkspaceId === workspaceId ? chatFolders : otherPanelFolders;
  const chatRootDir = chatFolders?.rootDir;

  // Set when the agent writes the user's profile (onboarding saves it there,
  // `user.json` included), and read at turn end.
  const profileWrittenRef = useRef(false);

  // When the agent writes to a memory-tier path, invalidate the matching
  // queries so the Memory tab reflects the new content
  // without a manual refresh. classifyAgentPath is the single source of
  // truth — same logic the chat row click routing uses.
  const handleFileArtifact = useCallback((event: { payload?: Record<string, unknown> }, profileWritten = profileWrittenRef) => {
    refreshAfterWrite();
    const filePath = fileArtifactPath(event?.payload as FileOperationArtifactPayload | undefined);
    if (!filePath) return;
    const info = classifyAgentPath(filePath, chatRootDir);
    // The agent writes its own memory, whichever workspace the panel shows.
    if (info.kind === 'memory') {
      if (info.tier === 'user') {
        queryClient.invalidateQueries({ queryKey: queryKeys.memory.user() });
      } else if (workspaceId) {
        queryClient.invalidateQueries({
          queryKey: queryKeys.memory.workspace(workspaceId),
        });
      }
    } else if (info.kind === 'user-data' && info.entity !== 'automations') {
      // Re-read at turn end rather than now: the profile files are rows the
      // server writes on save, and the turn may write several.
      profileWritten.current = true;
    }
    // The Subagents pane is a page away, so this only marks its list stale
    // for the way back.
    if (isSubagentFilePath(filePath, chatRootDir)) invalidateSubagents(queryClient);
  }, [refreshAfterWrite, queryClient, workspaceId, chatRootDir]);

  // Stable ref-based callback for opening preview URLs from SSE events.
  // Defined here so it can be passed to useChatMessages; assigned after
  // clampPanelWidth/pushPanelHistory are defined further down.
  const openPreviewRef = useRef<(data: PreviewData) => void>(() => {});
  const handleOpenPreviewFromStream = useCallback((data: PreviewData) => {
    openPreviewRef.current(data);
  }, []);
  const browserUseRef = useRef<(use: BrowserUse) => void>(() => {});
  const handleBrowserUseFromStream = useCallback((use: BrowserUse) => {
    browserUseRef.current(use);
  }, []);

  // Chat messages management - writes the subagent cards above.
  // Send, edit, regenerate and retry come from useTranscriptFollow below.
  const readComposerOptions = useCallback(() => chatInputRef.current?.getModelOptions?.(), []);
  // Filled by useChatCover below. A send that fails at a file's foot comes
  // back to the box; in the chat it stays on screen with its Retry.
  const coverReads = useChatCoverReads();
  const chat = useChatMessages(workspaceId, threadId, {
    updateSubagentCard,
    onFileArtifact: handleFileArtifact, onPreviewUrl: handleOpenPreviewFromStream, onBrowserUse: handleBrowserUseFromStream, clearSubagentCards,
    onWorkspaceCreated: handleWorkspaceCreated, platform: 'web', readComposerOptions, returnsUnsent: coverReads.docked,
  });
  const {
    messages,
    liveMessages,
    isLoading,
    hasActiveSubagents,
    awaitingReportBack,
    reportBackOwed,
    reportBackOwedThreads,
    reportBackOwedKinds,
    turnStatus,
    isCompacting,
    setIsCompacting,
    compactionTokens,
    queuedSend,
    isLoadingHistory,
    historyLoadFailed,
    isLoadingThread,
    olderHistory: { snapshot: olderHistory, load: loadOlderHistory, backfill: backfillOlderHistory },
    isReconnecting,
    modelStatus,
    messageError,
    watchCommentSends,
    editDrafts,
    stopWorkflow,
    cancelComputerWait,
    stopCompaction,
    pendingInterrupt,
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
    tokenUsage,
    forThread,
    threadId: currentThreadId,
    threadModels,
    forkDivider,
    marketWatch,
    isShared: threadIsShared,
    handleThumbUp,
    handleThumbDown,
    handleThumbDownFollowUp,
    feedbackByTurn,
    feedbackLoading,
    reconnectIfStaleRun,
    isOwnRun,
    getSubagentHistory,
    getTaskRuns,
    putTaskRun,
    subagentHistoryEntries,
    resolveSubagentIdToAgentId,
    hydrateTaskTranscript,
    sendSubagentInstruction,
  } = chat;
  // What each turn on screen ran, for the composer's persistent rule.
  const threadTurnModels = useMemo(() => turnModelsOf(messages), [messages]);
  const subagentTranscripts = useTaskTranscripts(cards, subagentHistoryEntries);
  // A bot's conversation (bots/useBotChat): its header, its words in bubbles,
  // the composer's placeholder and its empty state all follow this one value.
  const botChat = useBotChat(currentThreadId || threadId);
  // A workspace bot's: the person's own chat with it, a private thread of its
  // workspace.
  const sharedBot = botChat?.bot?.shared ?? null;
  // A workspace bot's work for one group chat, opened to read: calls made in
  // that chat are its only messages, and the server takes no other. Off the
  // thread's own record, which says so though the bot is gone.
  const groupChat = useLiveThread(currentThreadId || threadId)?.bot_chat ?? null;
  const readOnly = !!groupChat;
  const { view: sharedThreadView, othersTurn } = useSharedThreadView(workspaceId, messages, isLoading, pendingInterrupt);
  const capabilities = useWorkspaceCapabilities(workspaceId);
  const sharedWorkspace = useSharedEntry(workspaceId) != null;
  // Who sees the conversation, in a shared workspace; null in one's own.
  const { privacy, sendOptions: privacySendOptions, chip: privacyChip, dialog: shareDialog } = useThreadPrivacy(currentThreadId, workspaceId);

  const threadModel = useThreadModel({
    threadId: currentThreadId,
    isLoading,
    initialModel: navModel,
    chiefOfStaff: isHome,
  });
  const newestReply = useCallback(
    () => liveMessages.get().findLast((m) => m.role === 'assistant')?.id,
    [liveMessages],
  );
  const { onPickModel: pickThreadModel, pickThenRetry } = usePickThenRetry(threadModel.pickModel, newestReply);
  const threadSubagents = useThreadSubagents({
    threadId: currentThreadId,
    landing: subagentsLanding,
  });
  const { toSend: subagentsToSend } = threadSubagents;
  const threadTuning = useThreadTuning({
    threadId: currentThreadId,
    landing: tuningLanding,
  });
  const { toSend: tuningToSend } = threadTuning;

  // The route's `__default__` stands for a chat with no thread yet; handing it
  // to the panel would give every unsent chat in a workspace one shared strip.
  const liveThreadId = currentThreadId || threadId;
  const panelThreadId = liveThreadId && liveThreadId !== '__default__' ? liveThreadId : undefined;
  const suggestedMessage = useSuggestedMessage(panelThreadId);
  // A standalone opener leaves the visible draft in place. Keep its key
  // through the optimistic message so useComposerDraft can move it to the
  // thread when the ID arrives. A different page's opener owns no draft here.
  const [standaloneOpener, setStandaloneOpener] = useState(false);
  const composerDraftKey = !isActive
    ? null
    : panelThreadId
      ? draftKeys.thread(panelThreadId)
      : (messages.length === 0 || standaloneOpener) && !landingNav && !kickoffSending
        ? draftKeys.newThread(workspaceId)
        : null;
  // The host keys this view by chat instance, so this lives as long as the
  // chat, across the panel's own remounts. What the chat held goes to its
  // thread once it has one, whether or not the panel is open, and the rest
  // goes with the chat.
  const panelChatKey = useId();
  useEffect(() => () => releaseChatStrips(panelChatKey), [panelChatKey]);
  useEffect(() => { if (panelThreadId) handChatStrips(panelChatKey, panelThreadId); }, [panelChatKey, panelThreadId]);

  // Spinner state merges the in-conversation signal (chat SSE `workspace_status`
  // events, set when this client's message owns the start) with the entry-time
  // warming signal (the /events stream, which sees the start even when a
  // background warm owns it). 'archived' from either source wins so the slow-
  // restore copy survives a plain 'starting' from the other.
  const displayTurnStatus = {
    ...turnStatus,
    workspaceStarting: mergeWarmingDisplay(turnStatus.workspaceStarting, warmingState),
  };
  // The running turn held before its model has done anything: a compaction
  // ahead of its first call, or the send waiting behind one. A compaction
  // there summarizes the thread up to the turn's message, so its line goes
  // above that message, where the divider its end leaves goes too.
  const turnUnstarted = useLiveSelect(liveMessages, newestTurnUnstarted);
  const heldBeforeWork = isLoading && turnUnstarted && (!!isCompacting || displayTurnStatus.turnHeld !== null);
  const compaction = compactionOf(isCompacting, compactionTokens, displayTurnStatus.turnHeld);
  const compactionAbove = heldBeforeWork ? compaction : null;

  // A bot that keeps its own description says so once it writes one.
  useBotDescriptionNotice(botChat, !!isLoading);
  const botMotion = useRef<BotMotionHandle>(null);
  const botPlayArea = useRef<HTMLDivElement>(null);
  const botName = botChat?.name || null;
  // Opened from a bot's conversation (its hand-off), the way back names the bot.
  const fromBotName = useBotChat(state?.fromThreadId)?.name || null;
  // Who answers here, for the quote reply's "Reply to …".
  const agentName = botName || (isHome ? t('agents.chiefOfStaff') : t('agents.analyst'));

  const chatPlaceholder = useMemo(() => composerPlaceholder({
    stopped: !!wasStopped,
    running: !!isLoading,
    awaitingAnswer: !!pendingInterrupt,
    subagentsRunning: !!hasActiveSubagents,
    botName,
    queueKeys: isMobile ? null : queueShortcutLabel(),
  }, t), [wasStopped, isLoading, pendingInterrupt, hasActiveSubagents, botName, isMobile, t]);

  // A market watch is running, so a watch call's row opens the watch's live
  // Status tab (useRightPanel). The tray reads the same snapshot for its chip.
  const showWatchChip = (marketWatch?.symbols?.length ?? 0) > 0;

  useComposerGiveBack(chatInputRef, chat, isActive);
  const sideChatParent = useMemo(() => ({
    composer: chatInputRef, readShare: chat.readShare,
  }), [chat.readShare]);

  // Read by the unmount cleanup, whose own closure holds a stale thread id
  const readCurrentThreadId = useEffectEvent(() => currentThreadId);
  // The resolved thread ID, handed to useSubagentTabs so its callbacks read the
  // current one without closing over it.
  const resolvedThreadIdRef = useLatestRef(currentThreadId || threadId);

  const isStreaming = isTurnOpen(chat);
  // Chat transcript scroll controller + tab scroll memory (chatView/useChatScroll).
  const scroll = useChatScroll({
    activeAgentId,
    messages,
    isActive,
    isActiveRef,
    isLoadingHistory,
    historyLoadFailed,
    isStreaming,
    currentThreadId,
    threadId,
    stayPut: replyScroll === 'stay',
  });
  useThreadOpenShown({ threadId, isActive, isLoadingHistory, hasTranscript: messages.length > 0 });
  const {
    scrollAreaRef,
    transcriptFloorRef,
    subagentScrollRoot,
    subagentPane,
    takeTabPlace,
    pinToBottom,
    saveScrollPosition,
    jumpPill,
    setCountedRows,
    activeAgentIdRef,
    isNearBottomRef,
    restoredForThreadRef,
    pinToMessage,
    revealFiles,
    revealMessage,
    holdPlace,
    toTop,
    entryRestored,
    pinTargetRef,
  } = scroll;
  // What the next send summarizes first, which every turn the reader starts carries.
  const { summary: summaryHint, starters: summarized } = useNextSummary(chat);
  // What the composer says about the next send, each on the control it is about.
  const composerNotices = useComposerNotices({
    threadId: currentThreadId,
    threadModel,
    subagents: threadSubagents,
    chat,
    summary: summaryHint,
    workspaceId,
    chiefOfStaff: isHome,
  });
  const { handleSendMessage, handleEditMessage, handleRegenerate, handleRetry } = useTranscriptFollow(
    { ...chat, ...summarized },
    scroll.follow,
    () => resolveScrollViewport(scrollAreaRef.current),
    replyScroll,
  );
  // Older turns of a paged thread, asked for as the reader nears the top and
  // landed under a hold on what they are reading.
  const getMainScrollRoot = useCallback(() => resolveScrollViewport(scrollAreaRef.current), [scrollAreaRef]);
  // The jump pill carries the running turn's mark while its end is out of sight.
  const composerElRef = useRef<HTMLDivElement | null>(null);
  const getComposer = useCallback(() => composerElRef.current, []);
  const [turnEndBelowView, setTurnEnd] = useTurnEndBelowView(getMainScrollRoot, getComposer);
  const loadOlderPage = useCallback(() => {
    void loadOlderHistory(holdPlace);
  }, [loadOlderHistory, holdPlace]);
  // The rest of the first page's turns, landed the same way.
  useHistoryBackfill({
    snapshot: olderHistory,
    ready: isActive && entryRestored,
    backfill: backfillOlderHistory,
    place: holdPlace,
  });

  // All transcripts follow the same display preferences.
  const transcriptDisplay = useMemo<TranscriptDisplay>(
    () => ({
      turnDisplay: readTurnDisplay(preferences),
      streamingMode: readStreamingMode(preferences),
      toolCallLayout: readToolCallLayout(preferences),
      bot: botChat ? { id: botChat.botId, sendsMessages: botChat.bot?.settings?.reply_style !== 'one_answer', name: botChat.name } : null,
    }),
    [preferences, botChat],
  );

  // Right-panel controller (chatView/useRightPanel).
  const { data: chatComputer } = useComputer(workspaceRecord?.computer_id ?? null);
  // The bar under the composer names and acts on the computer Home's turn
  // runs on: a running turn's own, as its stream said, since it stays there
  // whatever becomes of Home's machine; else, and until the stream says,
  // where the next turn would run, the stand-in while Home's machine can't
  // be reached.
  const { data: homePlacement } = useHomePlacement({ enabled: isHome });
  const nextStandIn = homePlacement?.unreachable ? homePlacement.stand_in?.computer_id : undefined;
  const standInId = !isHome
    ? undefined
    : isLoading && turnStatus.homeStandIn !== undefined
      ? turnStatus.homeStandIn ?? undefined
      : nextStandIn;
  const { data: standInComputer } = useComputer(standInId ?? null);
  const browserOn = useFeatureEnabled(BROWSER_FEATURE);
  const {
    panelTarget,
    handleTargetHandled,
    handleTargetMemoryHandled,
    rightPanelType,
    setRightPanelType,
    rightPanelWidth,
    panelExpanded,
    handleTogglePanelExpanded,
    previewData,
    panelWrapperRef,
    isDragging,
    dragJustEnded,
    handleDividerMouseDown,
    popPanelHistory,
    handleOpenFileFromChat,
    handleOpenSourcesFromChat,
    handleOpenChat,
    handleOpenStatusFromChat,
    handleToolCallDetailClick,
    handleCloseDetailPanel,
    handleClosePreview,
    handleRefreshPreview,
    handleToggleFilePanel,
    handleFilesLeaveGuardChange,
    handleActiveTabKindChange,
    activeTabKind,
    leaveFiles,
    chatCovered,
    uncoverChat,
    handleOpenPreview,
    handleBrowserUse,
    browserViewFor,
    linkActions,
    handleOpenArtifactComment,
    handleOpenPackTab,
    handleOpenPage,
    detailToolCall,
    collectWrites,
    getRecentWritePaths,
  } = useRightPanel({
    isMobile,
    workspaceId,
    folders: chatFolders,
    threadId: panelThreadId,
    isActive,
    containerRef,
    setFilePanelWorkspaceId,
    filePanelWorkspaceId,
    messages,
    subagentTranscripts,
    watching: showWatchChip,
    computer: chatComputer ?? null,
    shared: sharedWorkspace,
    browserOn,
  });

  // Subagent tab registry + card refresh (chatView/useSubagentTabs).
  const {
    getAgent,
    activeAgent,
    showMainTranscript,
    handleOpenSubagentTask,
    handleSubagentInstruction,
    subagentTelemetry,
    resolveWorkflowRun,
  } = useSubagentTabs({
    threadId,
    workspaceId,
    initialTaskId,
    isLoadingHistory,
    activeAgentId,
    setActiveAgentId,
    cards,
    historyEntries: subagentHistoryEntries,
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
    openChat: isMobile ? undefined : handleOpenChat,
  });

  // A navigation naming a turn (a linked thread's) opens the thread there,
  // once its entry has landed; a quote's press goes to its original the same
  // way, and the find bar to each message it found.
  const focusNewest = useCallback(() => pinToBottom('auto'), [pinToBottom]);
  const turnJump = useFocusTurn({
    isActive,
    ready: entryRestored,
    onMain: activeAgentId === 'main',
    // A task the address has left is on its way out, and pressing its way back
    // would drop the find the address brings.
    showMain: initialTaskId ? showMainTranscript : undefined,
    uncoverChat,
    messages,
    status: olderHistory.status,
    load: loadOlderHistory,
    place: holdPlace,
    reveal: revealMessage,
    toNewest: focusNewest,
    scrollRoot: getMainScrollRoot,
  });
  const { openQuoted, openWork } = turnJump;
  const find = useThreadFind({
    isActive,
    threadId: panelThreadId ?? null,
    onMain: !initialTaskId,
    turnJump,
    panel: panelWrapperRef,
    covered: chatCovered,
  });

  // Whether the open subagent's turn is still running. A bubble's own
  // `isStreaming` goes false between two model calls of one agent loop, so a
  // transcript that judged liveness by the bubble alone would fold a working
  // task behind a "Worked for" summary and then unfold it. The task's own
  // status is the turn-length signal, read through the same derivation the
  // status indicator above the transcript uses.
  const subagentTurnLive = !!activeAgent && isTaskLive(activeAgent);
  // The subagent transcript's follow: the market panel's, gliding while that
  // turn runs, and opening where the reader left the tab, or at its end. Its
  // pane is gone once main is shown, though its state clears a commit later.
  // A tab opened onto a transcript still being fetched loads until its first
  // message, which can land long after the opening's hold has lapsed.
  const subagentShown = activeAgentId === 'main' ? null : subagentPane;
  const { toTop: subagentToTop, reveal: subagentReveal } = useStreamFollow(subagentShown?.scroller ?? null, subagentShown?.content ?? null, {
    live: subagentTurnLive,
    loading: !!activeAgent && (activeAgent.messages?.length ?? 0) === 0,
    view: activeAgentId,
    openAt: () => takeTabPlace(activeAgentId),
  });
  // A search's hit in what this task reported back.
  useFoundInPane({
    // Once the pane is this task's, not that of the one the reader came from.
    taskId: isActive && activeAgentId === `task:${initialTaskId}` ? initialTaskId : undefined,
    root: subagentShown?.scroller ?? null,
    ready: (activeAgent?.messages?.length ?? 0) > 0 || activeAgent?.type === WORKFLOW_TASK_TYPE,
    reveal: subagentReveal,
    uncoverChat,
  });

  // Save chat session on unmount for cross-tab restoration (workspace + thread only).
  // Only the active view saves — evicted hidden views must not overwrite (R1).
  useEffect(() => {
    return () => {
      if (!isActiveRef.current) return;
      if (intentionalExitRef.current) {
        saveChatSession({ workspaceId });
        return;
      }
      saveChatSession({
        workspaceId,
        threadId: readCurrentThreadId(),
      });
    };
  }, [workspaceId]);

  // Consume saved session on mount so it doesn't interfere with future navigations.
  // One-shot: fires once per instance, never re-fires on isActive changes (R5).
  const sessionConsumedRef = useRef(false);
  useEffect(() => {
    if (sessionConsumedRef.current) return;
    sessionConsumedRef.current = true;
    const session = getChatSession();
    if (session && session.workspaceId === workspaceId) {
      clearChatSession();
    }
  }, [workspaceId]);

  // useChatMessages recreates its send/stop functions on every render — i.e.
  // every streamed chunk. The composer callbacks below route through these
  // stable wrappers instead of depending on the functions directly, so the
  // memoized ChatInput keeps identity-stable props while a turn streams. The
  // wrappers re-point post-commit; the callbacks only fire from user events,
  // which always run after commit, so they never see a stale function.
  const stableSendMessage = useStableHandler(handleSendMessage);
  // What every send from this chat carries beside its own.
  const composerSendOptions = useStableHandler((options: SendOptions): SendOptions => ({
    ...options, subagentsAllowed: subagentsToSend, ...tuningToSend, ...privacySendOptions,
  }));
  // The file comments queued for this thread's next send, shown above the
  // text box and carried by its send, and the sender the file panel uses.
  const commentSends = useChatCommentSends({
    // One opened to read takes no comments, so a file beside it has no chat to send to.
    threadId: readOnly ? undefined : panelThreadId, workspaceId: readOnly ? null : workspaceId,
    running: isLoading, watch: watchCommentSends, chatCovered: coverReads.covered,
    sendToChat: (artifactComments) => whenTaken((onTaken) =>
      stableSendMessage('', null, null, composerSendOptions({ ...readComposerOptions(), artifactComments, onTaken }))),
  });
  const { deck: commentDeck, take: takeQueuedComments } = commentSends;
  // A rerun carries what the composer shows, as a send does, so a pick whose
  // save has not landed is not lost to the row the server would read.
  const stableEditMessage = useStableHandler((id: string, content: string) =>
    handleEditMessage(id, content, chatInputRef.current?.getModelOptions?.()));
  const stableRegenerate = useStableHandler((id: string) =>
    handleRegenerate(id, chatInputRef.current?.getModelOptions?.()));
  const stableRetry = useStableHandler(() => handleRetry(chatInputRef.current?.getModelOptions?.()));
  const stableStopWorkflow = useStableHandler(stopWorkflow);
  const stableStopCompaction = useStableHandler(stopCompaction);

  // Hard-stop handler: terminates the current turn immediately (main agent +
  // all subagents) while preserving state. The hook's stopWorkflow aborts the
  // client reader, finalizes the open message, and POSTs /cancel; we flip the
  // "⏹ Stopped" marker here.
  const handleStop = useCallback(() => {
    setWasStopped(true);
    void stableStopWorkflow();
  }, [stableStopWorkflow]);

  // Set when the user stops a MANUAL compaction so handleAction's .catch
  // (the summarize/offload request rejects once the backend cancels it) shows a
  // "stopped" notice instead of an error banner. Reset at the start of each new
  // compaction in handleAction.
  const userStoppedCompactionRef = useRef(false);

  // Monotonic token: each manual compaction trigger bumps it, so a late
  // resolution/rejection from a superseded compaction can detect it is stale
  // and skip flipping isCompacting (RT#2). Without this, a rapid
  // /compact→Stop→/compact lets the first request's late .catch clear the flag
  // and unmask the input while the second compaction is still running.
  const compactionGenerationRef = useRef(0);

  // Single stop control reused by the chat-input Stop button. A manual
  // compaction has isLoading=false (no streaming turn) so it routes to
  // stopCompaction; otherwise (a running turn, including an auto Tier-2
  // summarize) it tears down the turn via stopWorkflow.
  const handleStopButton = useCallback(() => {
    if (routeStopAction({ isCompacting, isLoading }) === 'compaction') {
      userStoppedCompactionRef.current = true;
      void stableStopCompaction();
    } else {
      handleStop();
    }
  }, [isCompacting, isLoading, handleStop, stableStopCompaction]);

  const [sendContext] = useState(createSendContext);
  const pageSendParts = useStableHandler((marketWatch: boolean | null | undefined, present: Record<string, unknown>[]) =>
    hostSendParts(!!marketWatch && marketWatchEnabled, present, sendContext.collect()));

  // Wrapper: converts ChatInput's send into handleSendMessage(message,
  // additionalContext, attachmentMeta), the send itself the draft it gives back.
  const prepareSend = useStableHandler((send: ComposerSend) => {
    const { files, commands: slashCommands, modelOptions } = send;
    const attached = attachmentSendParts(files);
    const contexts: Record<string, unknown>[] = [...attached.contexts];
    const meta = [...attached.meta];

    // Skill contexts from slash commands
    for (const cmd of slashCommands) {
      if (cmd.type === 'skill') {
        contexts.push({ type: 'skills', name: cmd.skillName });
      } else if (cmd.type === 'subagent') {
        contexts.push({ type: 'directive', content: 'User wishes you to complete this task using subagents.' });
      }
    }

    const host = pageSendParts(modelOptions.marketWatch, contexts);
    contexts.push(...host.contexts);

    // Widget context snapshots from the deck rail. Each snapshot becomes one
    // `{type:"widget"}` item plus an optional sibling `{type:"image"}` item
    // (the existing MultimodalContext channel handles vision-vs-text-only
    // routing). The same snapshots are also forwarded to handleSendMessage so
    // the user message renders chip cards inline below its bubble.
    contexts.push(...snapshotSendParts(modelOptions.widgetSnapshots).contexts);

    return {
      additionalContext: contexts.length ? contexts : null,
      attachmentMeta: meta.length ? meta : null,
      options: { ...modelOptions, ...host.options },
    };
  });

  const openSideChat = useStableHandler((take: () => ComposerSend | null) => {
    if (!panelThreadId) return;
    handleOpenChat(() => {
      const send = take();
      if (!send) return null;
      // A blank pane inherits tuning and the live step. Page context
      // belongs to an explicit question in the parent composer.
      const { options, ...attachments } = send.message
        ? prepareSend(send)
        : { options: send.modelOptions, additionalContext: null, attachmentMeta: null };
      const tab = createSideChat({
        parentId: panelThreadId, workspaceId, message: send.message, ...attachments,
        liveContext: isLoading ? liveSideContext(liveMessages.get()) : null,
        options: { ...options, subagentsAllowed: subagentsToSend, ...tuningToSend },
      }, t('chatView:chat.sideChat.title'));
      rememberSideDraft(queryClient, panelThreadId, tab);
      return tab;
    });
  });

  const handleSendWithAttachments = useStableHandler((send: ComposerSend) => {
    const { message } = send;
    const { additionalContext, attachmentMeta, options } = prepareSend(send);
    // The queued comments, on files and charts, go with every send, the text as their note.
    const artifactComments = takeQueuedComments(message);
    stableSendMessage(message, additionalContext, attachmentMeta, composerSendOptions({
      ...options,
      ...(artifactComments ? { artifactComments } : {}),
      draft: send,
    }));
  });

  // A widget's send goes out as the box's would; its new thread opens in this
  // workspace (Home's, in the Chief of Staff) as a new chat's composer opens one.
  const widgetPrompts = useWidgetPromptActions({
    chatInputRef,
    sendHeld: isLoadingHistory || !workspaceId || !!pendingInterrupt || !!othersTurn || !!isCompacting,
    send: (text, parts) => {
      const composer = readComposerOptions();
      const host = pageSendParts(composer?.marketWatch, parts.contexts);
      const contexts = [...host.contexts, ...parts.contexts];
      stableSendMessage(text, contexts.length > 0 ? contexts : null, null, composerSendOptions({ ...composer, ...parts.options, ...host.options }));
    },
    openThread: (text, parts, carry) => {
      const host = pageSendParts(readComposerOptions()?.marketWatch, parts.contexts);
      const contexts = [...host.contexts, ...parts.contexts];
      // Through the file panel's unsaved-draft check, as every exit to another thread.
      leaveToThread('__default__', { workspaceId, initialMessage: text,
        ...(contexts.length > 0 ? { additionalContext: contexts } : {}), ...parts.options, ...host.options, ...carry } satisfies LocationState);
    },
    readCarry: () => newThreadCarry(readComposerOptions(), threadSubagents, threadTuning.tuning),
  });

  const planReader = useLatestRef(usePlanReader());

  // Handle action-type slash commands (e.g. /compact, /compaction, /offload)
  const handleAction = useCallback((cmd: ActionCommand) => {
    const tid = currentThreadId || threadId;
    if (!tid || tid === '__default__') return;
    const thread = forThread(tid);

    // Surface backend errors from /compact + /offload. Backend may return
    // detail as a structured object ({code, verb, message}) — the 409
    // "workflow_active" case comes through this path when the user fires
    // /compact mid-stream, and we upgrade it to a warning banner.
    const surfaceActionError = (err: unknown, fallbackKey: string) => {
      const resp = (err as { response?: { status?: number; data?: unknown } } | undefined)?.response;
      const data = (resp?.data ?? undefined) as { detail?: unknown } | undefined;
      const detail = data?.detail;
      // `typeof null === 'object'` and arrays are objects in JS, so guard both.
      if (detail && typeof detail === 'object' && !Array.isArray(detail)) {
        const obj = detail as { code?: string; message?: string };
        if (obj.code === 'workflow_active') {
          thread.insertNotification(t('chatView:chat.compactBusy'), 'warning');
          return;
        }
        const planWords = planActionText(t, detail as Record<string, unknown>, { ...planReader.current, now: Date.now() });
        if (planWords) {
          thread.insertNotification(planWords, 'warning');
          return;
        }
        if (typeof obj.message === 'string' && obj.message.length > 0) {
          thread.insertNotification(obj.message, 'warning');
          return;
        }
        thread.insertNotification(t(fallbackKey), 'warning');
        return;
      }
      if (typeof detail === 'string' && detail.length > 0) {
        thread.insertNotification(detail, 'warning');
        return;
      }
      thread.insertNotification(t(fallbackKey), 'warning');
    };

    // A user Stop while this compaction runs cancels the backend call, which
    // rejects the request below. Treat that as a clean stop (not an error).
    // The backend's shared cancellation wrapper tags any user-cancelled request
    // with a structured detail (409 {code: "request_cancelled"}); honor that
    // even when the local ref was already consumed — a rapid stop→retrigger
    // resets the ref before this rejection lands, which would otherwise mislabel
    // the stop as a failure.
    const handleActionError = (err: unknown) => {
      const code = compactionErrorCode(err);
      if (isUserStoppedCompaction({ userStopped: userStoppedCompactionRef.current, errorCode: code })) {
        userStoppedCompactionRef.current = false;
        thread.insertNotification(t('chatView:chat.compactionStopped'), 'info');
        return;
      }
      surfaceActionError(err, 'chatView:chat.compactionError');
    };

    // Snapshot the generation BEFORE the await so a superseded compaction's late
    // settlement leaves the active one's isCompacting flag alone (RT#2).
    const clearIfCurrent = (myGeneration: number) => {
      if (shouldClearCompactingFlag(myGeneration, compactionGenerationRef.current)) {
        setIsCompacting(false);
      }
    };

    // Refuse a duplicate /compact or /offload while a manual compaction is
    // already running (#1). The duplicate would 409 ("compaction_in_progress")
    // on the backend, but it first bumps the generation token — which would
    // strand isCompacting, since the real (earlier-generation) compaction's
    // completion could then no longer clear the flag. Block it before it enters
    // the generation protocol. (An auto Tier-2 summarize has isLoading=true, so
    // this guard does not fire there.)
    if (
      (cmd.name === 'compact' || cmd.name === 'offload') &&
      isManualCompactionInFlight({ isCompacting, isLoading })
    ) {
      thread.insertNotification(t('chatView:chat.compactBusy'), 'warning');
      return;
    }

    if (cmd.name === 'compact') {
      // SSE wire action value "summarize" is preserved as a protocol contract.
      userStoppedCompactionRef.current = false;
      const myGeneration = ++compactionGenerationRef.current;
      setIsCompacting('summarize');
      summarizeThread(tid)
        .then((data: Record<string, unknown>) => {
          clearIfCurrent(myGeneration);
          thread.landCompaction({
            notice: t('chatView:chat.compactedNotification', { from: data.original_message_count }),
            detail: (data.summary_text as string | undefined) || undefined,
          });
        })
        .catch((err: unknown) => {
          console.error('[ChatView] Compaction failed:', err);
          handleActionError(err);
          clearIfCurrent(myGeneration);
        })
        .finally(() => {
          void queryClient.invalidateQueries({ queryKey: queryKeys.features.claudeCode() });
        });
    } else if (cmd.name === 'offload') {
      userStoppedCompactionRef.current = false;
      const myGeneration = ++compactionGenerationRef.current;
      setIsCompacting('offload');
      offloadThread(tid)
        .then((data: Record<string, unknown>) => {
          clearIfCurrent(myGeneration);
          thread.landCompaction({
            notice: t('chatView:chat.offloadedNotification', {
              args: (data.offloaded_args as number) || 0,
              reads: (data.offloaded_reads as number) || 0,
            }),
            nextSummary: (data.next_summary as NextSummary | null | undefined) ?? null,
          });
        })
        .catch((err: unknown) => {
          console.error('[ChatView] Offload failed:', err);
          handleActionError(err);
          clearIfCurrent(myGeneration);
        });
    }
  }, [currentThreadId, threadId, setIsCompacting, forThread, isCompacting, isLoading, t, planReader, queryClient]);

  // Show sidebar at the start of each backend response (streaming)
  // Auto-refresh workspace files when agent finishes (isLoading transitions true→false)
  const prevLoadingRef = useRef(false);
  useEffect(() => {
    const wasLoading = prevLoadingRef.current;
    prevLoadingRef.current = isLoading;
    if (isLoading && !wasLoading) {
      setWasStopped(false);
    }
    if (!isLoading && wasLoading) {
      refreshAfterWrite();
      // Whether onboarding is done is the profile's to say, and the app reads
      // it off the user row. A turn that wrote the profile re-reads that row
      // and the preferences. So does any Home turn while onboarding is still
      // open, or not known to be done, because a profile written through Bash
      // or code reports no file.
      const me = queryClient.getQueryData<{ onboarding_completed?: boolean }>(queryKeys.user.me());
      const onboardingOpen = isHome && me?.onboarding_completed !== true;
      if (profileWrittenRef.current || onboardingOpen) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.user.me() });
        void queryClient.invalidateQueries({ queryKey: queryKeys.user.preferences() });
      }
      profileWrittenRef.current = false;
      // An automation the agent saved from here is linked to this thread,
      // which the tray and the Status panel list.
      if (currentThreadId && currentThreadId !== '__default__') {
        void queryClient.invalidateQueries({ queryKey: automationsSavedFromQuery(currentThreadId).queryKey });
      }
    }
  }, [isLoading, refreshAfterWrite, queryClient, isHome, currentThreadId]);









  // A reader without a Drive sees its links as text.
  const driveOn = useFeatureEnabled('drive');

  // Whether the file panel covers the chat, and the composer that moves to the
  // file's foot while it does (chatView/useChatCover).
  const { dockOpen, dock: composerDock, panelInnerRef, onSheetLanded } = useChatCover({
    isMobile, filePanel: rightPanelType === 'file', panelExpanded, panelWidth: rightPanelWidth, threadId: panelThreadId,
    mainAgent: activeAgentId === 'main', queuedComments: commentDeck.comments, running: isLoading, waiting: !!pendingInterrupt, reads: coverReads,
  });
  const deckComposer = useDeckComposer(chatInputRef);
  const openArtifactComment = useMemo(
    () => ({ file: handleOpenArtifactComment, ...packCommentOpeners(handleOpenArtifactComment) }),
    [handleOpenArtifactComment],
  );
  // The queued comments ride above the text box and count as something to
  // send. Folded as the sheet starts over the chat, so it docks folded.
  const composerDeck = {
    hasExternalContext: commentDeck.ready.length > 0,
    placeholder: commentDeck.placeholder ?? chatPlaceholder,
    deck: <QueuedCommentDeck deck={commentDeck} running={isLoading} compact={isMobile && dockOpen} onOpen={openArtifactComment}
      {...deckComposer} />,
  };

  // On desktop the header's files toggle gives way to the panel's own the
  // moment it is pressed, so a panel still fetching its code would leave
  // neither on screen; on a phone a panel opening on its code's fetch slides
  // in blank. Fetched once the view settles, or as the pointer nears the
  // toggle, it is there before the click.
  useEffect(() => {
    const timer = setTimeout(() => { void loadFilePanel(); }, 1500);
    return () => clearTimeout(timer);
  }, []);
  // The dispatcher's deep-link context for hand-off proposal cards. Memoized:
  // a fresh object per render would defeat the bubble memo in Home.
  const dispatcherContext = useMemo(
    () => (isHome && currentThreadId ? { threadId: currentThreadId, workspaceId } : null),
    [isHome, currentThreadId, workspaceId],
  );

  // The thread's background commands, read once here for the tray and the
  // tool cards, which watch this read in the cache.
  const commands = useThreadCommands(panelThreadId, isActive);
  useThreadProgress(panelThreadId, { active: isActive, turnRunning: isLoading, subagentsRunning: hasActiveSubagents, commands });
  // On a phone the file panel covers the chat, so it gives way to the end of
  // the chat it would otherwise scroll out of sight.
  const jumpToLatest = () => {
    if (isMobile && rightPanelType === 'file') {
      setRightPanelType(null);
      popPanelHistory();
    }
    pinToBottom('smooth');
  };
  const { status: threadStatus, plansUnderMessages, currentSteps } = useThreadStatusValue({
    marketWatch, commands, threadId: panelThreadId ?? null, isActive, cards, taskHistory: subagentHistoryEntries,
    getTaskRuns, messages, isLoading: !!isLoading, hasActiveSubagents, reportBackOwed, owedThreads: reportBackOwedThreads,
    owedKinds: reportBackOwedKinds, isHome, awaitingAnswer: !!pendingInterrupt, from: dispatcherContext,
    onOpenSubagentTask: handleOpenSubagentTask, onOpenCommand: handleToolCallDetailClick,
    onOpenStatusPanel: handleOpenStatusFromChat, onJumpToLatest: jumpToLatest,
    // A bot's live bubble is where its plan shows while it works.
    planInTray: !transcriptDisplay.bot,
  });
  const trayContents = threadStatus.contents;
  // The composer tray, and its fold: while the reader is up in the history the
  // tray folds into the composer's toolbar, on the jump-to-latest pill's
  // signal and until the pill's glide to the end has landed. Clicking the
  // folded dock pours it back out where the reader is, until they scroll on.
  // Kept inside the composer as its top strip, the tray has nothing scrolling
  // under it and nowhere to fold, so the fold sees no tray.
  const trayInside = readComposerTray(preferences) === 'inside';
  const floatingTray = trayInside ? null : trayContents;
  const { phase: trayPhase, trayRef, dockRef: trayDockRef, peek: peekTray, settle: settleTray } = useTrayFold({
    scrolledUp: jumpPill.visible && !scroll.parked,
    jumping: scroll.jumping,
    contents: floatingTray,
    getScroller: getMainScrollRoot,
    docked: composerDock.docked,
    covered: !!othersTurn,
  });
  // Where the tray sits: above the composer with its dock in the toolbar, or
  // as the composer's strip.
  const tray = floatingTray
    ? {
      above: <ComposerTray phase={trayPhase} trayRef={trayRef} dockRef={trayDockRef} onSettled={settleTray} />,
      dock: <TrayDock ref={trayDockRef} phase={trayPhase} contents={floatingTray} onOpen={peekTray} />,
      strip: null,
    }
    : { above: null, dock: null, strip: trayInside && <ComposerTrayStrip /> };

  // Keep the ref in sync so SSE events (via handleOpenPreviewFromStream) use the latest closure
  useLayoutEffect(() => {
    openPreviewRef.current = handleOpenPreview;
    browserUseRef.current = handleBrowserUse;
  });

  // A deliverable card names its own workspace only for a cross-workspace ref;
  // otherwise the file belongs to the thread's own workspace, which the card
  // has no way to know.
  const downloadKeyFor = useCallback(
    (path: string, targetWorkspaceId?: string) => cardDownloadKey(targetWorkspaceId ?? workspaceId, path),
    [workspaceId],
  );
  const handleDownloadFileFromChat = useCallback((path: string, targetWorkspaceId?: string) => {
    const wsId = targetWorkspaceId ?? workspaceId;
    if (!wsId) return;
    return trackPending(downloadKeyFor(path, targetWorkspaceId), async () => {
      try {
        const target = await downloadTarget(
          path,
          (candidates, recentWrites) => resolveWorkspaceFile(wsId, candidates, recentWrites),
          // This thread's writes there break ties between namesakes.
          getRecentWritePaths(wsId),
        );
        // The lookup found namesakes and could not pick one, so there is no file
        // to save and a fetch of the reference as written would 404 in silence.
        // Open already asks which one the reader meant, so the click goes there.
        if (!target.placed) {
          handleOpenFileFromChat(path, targetWorkspaceId);
          return false;
        }
        await triggerFileDownload(wsId, target.path);
        return true;
      } catch (err: unknown) {
        console.error('[ChatView] Download failed:', err);
        // A card's Download is the whole interaction: nothing opens, nothing
        // navigates, and the browser shows no save. Without this the click is
        // indistinguishable from a dead button.
        toast({ description: t('filePanel:downloadFailed'), variant: 'destructive' });
        return false;
      }
    });
  }, [workspaceId, downloadKeyFor, getRecentWritePaths, handleOpenFileFromChat, t]);

  // The thread that handed this one its turn, reached the same way from the
  // back button and from the label over a hand-off in the transcript: Home's.
  // The workspace rides along when this thread was opened from that one;
  // otherwise the route looks it up.
  const fromThreadId = state?.fromThreadId;
  const fromWorkspaceId = state?.fromWorkspaceId;
  // Every exit to another thread marks itself intentional as it goes, and
  // asks the file panel about unsaved drafts first (`leaveToThread`). A task
  // id opens one of the thread's tasks there.
  const goToThread = useCallback((targetThreadId: string, navState: LocationState, taskId?: string, place?: LinkedPlace) => {
    intentionalExitRef.current = true;
    navigate({ pathname: threadPath(targetThreadId, taskId), search: place?.search ?? '', hash: place?.hash ?? '' }, { state: navState });
  }, [navigate]);
  const leaveToThread = useCallback((targetThreadId: string, navState: LocationState, taskId?: string, place?: LinkedPlace) => {
    leaveFiles(() => goToThread(targetThreadId, navState, taskId, place));
  }, [leaveFiles, goToThread]);
  // A task card in a turn a fork borrowed opens in the thread that holds the
  // task's runs; the route looks up its workspace.
  const openSubagentTaskFromChat = useCallback((info: SubagentInfo, ownerThreadId?: string) => {
    if (!ownerThreadId || ownerThreadId === currentThreadId) {
      handleOpenSubagentTask(info);
      return;
    }
    const agentId = resolveSubagentIdToAgentId ? resolveSubagentIdToAgentId(info.subagentId) : info.subagentId;
    leaveToThread(ownerThreadId, {}, taskIdFromAgentId(agentId) ?? undefined);
  }, [currentThreadId, handleOpenSubagentTask, leaveToThread, resolveSubagentIdToAgentId]);
  const openDispatcher = useCallback((dispatcherThreadId: string) => {
    leaveToThread(
      dispatcherThreadId,
      dispatcherThreadId === fromThreadId && fromWorkspaceId ? { workspaceId: fromWorkspaceId } : {},
    );
  }, [leaveToThread, fromThreadId, fromWorkspaceId]);
  // Another thread a message or a link names opens from here as a hand-off's
  // does, linked back to this one, whose back button then returns here. A
  // link to this very thread leaves nothing and links nothing back: it only
  // takes the jump to the turn or the query and fragment it names, keeping the
  // trail the view has. A link's own query and fragment ride to the thread it
  // opens, the trail with them. An
  // open that lands after a read is dropped once this view is no longer the
  // one in front.
  const openLinkedThread = useCallback((targetThreadId: string, targetWorkspaceId?: string | null, focusTurn?: number, place?: LinkedPlace) => {
    if (!isActiveRef.current) return;
    if (targetThreadId === currentThreadId) {
      // From one of its tasks, the link names the main conversation: show it,
      // keeping the trail the view arrived with.
      const onTask = activeAgentIdRef.current !== 'main';
      if (focusTurn === undefined && !place && !onTask) return;
      if (onTask) showMainTranscript();
      const pathname = onTask ? threadPath(targetThreadId) : location.pathname;
      navigate(
        place
          ? { pathname, search: place.search ?? '', hash: place.hash ?? '' }
          // It leaves the find the reader was on, which would pull them back.
          : { pathname, search: withFind(location.search, null) },
        { replace: true, state: { ...(location.state as LocationState | null), ...(focusTurn !== undefined ? { focusTurn } : {}) } },
      );
      return;
    }
    leaveToThread(targetThreadId, {
      ...(targetWorkspaceId ? { workspaceId: targetWorkspaceId } : {}),
      ...(focusTurn !== undefined ? { focusTurn } : {}),
      ...(currentThreadId && currentThreadId !== '__default__'
        ? { fromThreadId: currentThreadId, fromWorkspaceId: workspaceId, fromHome: isHome }
        : {}),
    }, undefined, place);
  }, [leaveToThread, currentThreadId, workspaceId, isHome, navigate, location.pathname, location.search, location.state, activeAgentIdRef, showMainTranscript]);
  const links = useMemo(
    () => ({ ...linkActions, drive: driveOn, openThread: openLinkedThread, threads: true }),
    [linkActions, driveOn, openLinkedThread],
  );

  // The header's trail: the workspace, the thread once it has a name, and the
  // subagent or workflow open in it, a workflow's own step under its run. The
  // back button takes one step up it. Leaving for the workspace asks the file
  // panel first, as leaving for another thread does, and marks itself only
  // once the user goes.
  const exitToWorkspace = useCallback(() => {
    leaveFiles(() => {
      intentionalExitRef.current = true;
      onBack();
    });
  }, [leaveFiles, onBack]);
  // The tabs leave through the file panel too, while this view is on screen.
  usePageTabLeaveGuard(isActive ? leaveFiles : null);
  const { crumbs, up } = useChatTrail({
    threadId: currentThreadId,
    workspaceName,
    isActive,
    activeAgentId,
    activeAgent,
    getAgent,
    showMainTranscript,
    onOpenSubagentTask: handleOpenSubagentTask,
    fromThreadId,
    onOpenDispatcher: openDispatcher,
    onExit: exitToWorkspace,
  });

  // "Fork from here": a new chat carrying on from this thread through a
  // reply, opened while this view is still the one in front. A view kept
  // mounted after the user moved on leaves the fork in the list.
  // The file panel is asked before the fork is made, so declining leaves no
  // fork behind, and asked again on the way out unless the user already
  // agreed to discard: a draft typed meanwhile is asked about too. The button
  // spins from when the request goes, so not while the dialog asks.
  const forkDiscardAgreedRef = useRef(false);
  const openFork = useCallback((forkThreadId: string, navState: LocationState) => {
    if (!isActiveRef.current) return;
    if (forkDiscardAgreedRef.current) goToThread(forkThreadId, navState);
    else leaveToThread(forkThreadId, navState);
  }, [goToThread, leaveToThread]);
  const forkFromTurn = useForkThread({ threadId: currentThreadId, workspaceId, open: openFork });
  const handleForkFromTurn = useCallback((turnIndex: number) => {
    // The guard runs this at once when nothing was unsaved, and later only
    // once the user agreed in its dialog.
    let inline = true;
    leaveFiles(() => {
      forkDiscardAgreedRef.current = !inline;
      forkFromTurn(turnIndex);
    });
    inline = false;
  }, [leaveFiles, forkFromTurn]);

  // The file cards' Publish, one dialog for the chat.
  const { onPublishFile, dialog: publishDialog } = usePublishFile(workspaceId || null);

  const threadMessage = useThreadMessageAction({
    workspaceId: isActive && activeAgentId === 'main' && !othersTurn && !readOnly ? workspaceId : null,
    chat,
    handleSendMessage: (...args) => {
      if (!panelThreadId && composerDraftKey) setStandaloneOpener(true);
      return handleSendMessage(...args);
    },
    readOptions: () => composerSendOptions({ ...readComposerOptions() }),
    leave: isMobile && rightPanelType === 'file' ? leaveFiles : undefined,
    reveal: panelExpanded ? handleTogglePanelExpanded : jumpToLatest,
  });

  // Identity-stable action bundles for the memoized message tree
  // (chatView/useMessageActionBundles).
  const savedThreadId = currentThreadId && currentThreadId !== '__default__' ? currentThreadId : undefined;
  // Send now on the reader's own waiting message in the main transcript.
  const sendSteerNowHere = async (requestKey: string): Promise<boolean> =>
    !!savedThreadId && sendSteerNow(savedThreadId, requestKey);
  const { messageActions: ownThreadActions, subagentMessageActions } = useMessageActionBundles({
    reportThreadId: savedThreadId,
    feedbackLoading,
    onOpenThread: leaveToThread,
    onOpenFile: handleOpenFileFromChat,
    onDownloadFile: handleDownloadFileFromChat,
    onPublishFile,
    downloadKeyFor,
    onRevealFiles: revealFiles,
    onRevealMessage: revealMessage,
    onOpenQuoted: openQuoted,
    onOpenSources: handleOpenSourcesFromChat,
    onToolCallDetailClick: handleToolCallDetailClick,
    onOpenPackTab: handleOpenPackTab,
    onOpenArtifactComment: handleOpenArtifactComment,
    onOpenSubagentTask: openSubagentTaskFromChat,
    onOpenDispatcher: openDispatcher,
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
    onThumbUp: handleThumbUp,
    onThumbDown: handleThumbDown,
    onThumbDownFollowUp: handleThumbDownFollowUp,
    widgetPrompts,
    onEditMessage: stableEditMessage,
    onRegenerate: stableRegenerate,
    onRetry: stableRetry,
    pickThenRetry,
    onForkFromTurn: handleForkFromTurn,
    onSendSteerNow: sendSteerNowHere,
    editDrafts,
    chatInputRef,
  });

  // Read-only, a turn is nobody's to rewrite, run again or fork from here, and
  // nothing in one sends: the server takes no message. A rating stays.
  const messageActions = useMemo(() => (readOnly ? {
    ...ownThreadActions,
    onEditMessage: undefined, onRegenerate: undefined, onRetry: undefined, onRetryOnPickedModel: undefined, onForkFromTurn: undefined,
    onThumbDownFollowUp: undefined, widgetPrompts: undefined, onAppContext: undefined,
  } : ownThreadActions), [ownThreadActions, readOnly]);
  const instructSubagent = readOnly ? undefined : handleSubagentInstruction;

  // Panel resizes and composer edits should not rescan every open tool tab.
  const transcriptSource = useMemo(() => ({
    messages, subagentTranscripts, collectWrites, getAgent,
    replaying: isLoadingHistory || isReconnecting,
    chatActions: { threadId: savedThreadId, navigation: subagentMessageActions, sendInstruction: instructSubagent, readRuns: hydrateTaskTranscript },
  }), [messages, subagentTranscripts, collectWrites, getAgent, isLoadingHistory, isReconnecting,
    savedThreadId, subagentMessageActions, instructSubagent, hydrateTaskTranscript]);
  const transcript = useTranscriptReader(transcriptSource);

  // Add context from FilePanel or message selection to ChatInput
  const handleAddContext = useStableHandler((ctx: ContextPayload) => {
    if (ctx.kind === 'chip' && ctx.source === 'side-chat') {
      if (ctx.parentId !== panelThreadId || activeAgentId !== 'main') return;
      // Reveal the draft when the workspace covers it.
      uncoverChat();
    }
    chatInputRef.current?.addContext(ctx);
  });
  const handleAddPanelContext = usePanelContext(handleAddContext, { otherId: filePanelWorkspaceId, folders: chatFolders });

  const msgAreaRef = useRef<HTMLDivElement>(null);
  // Collapse avatars when the messages column is too narrow to comfortably
  // accommodate them (mobile, side panels, etc.). 640px matches the visual
  // breakpoint where avatar gutters start crowding the message bubble.

  const scrollThreadToTop = useCallback(() => {
    if (activeAgentId === 'main') toTop();
    else subagentToTop();
  }, [activeAgentId, toTop, subagentToTop]);

  // Mobile: tap top bar to scroll chat to top
  const handleTopBarTap = useCallback((e: React.MouseEvent) => {
    if (!isMobile) return;
    if ((e.target as HTMLElement).closest('button, a')) return;
    scrollThreadToTop();
  }, [isMobile, scrollThreadToTop]);









  // Update URL when thread ID changes (e.g., when __default__ becomes actual thread ID)
  // Hidden views notify parent via onThreadResolved but skip URL navigate.
  useEffect(() => {
    if (currentThreadId && currentThreadId !== '__default__' && currentThreadId !== threadId && workspaceId) {
      // Notify parent so the cache key updates in-place (preserves instanceId)
      onThreadResolved?.(threadId, currentThreadId);
      if (isActive) {
        const activeTid = activeAgentIdRef.current !== 'main'
          ? taskIdFromAgentId(activeAgentIdRef.current) ?? activeAgentIdRef.current
          : null;
        const path = activeTid
          ? `/chat/t/${currentThreadId}/${activeTid}`
          : `/chat/t/${currentThreadId}`;
        navigate(path, { replace: true, state: { workspaceId } });
      }
      // Invalidate thread cache so navigation panel picks up the new thread
      queryClient.invalidateQueries({ queryKey: queryKeys.threads.byWorkspace(workspaceId) });
    }
  }, [currentThreadId, threadId, workspaceId, navigate, queryClient, isActive, onThreadResolved, activeAgentIdRef]);

  // Auto-send initial message from navigation state (e.g., from Dashboard)
  useEffect(() => {
    // Hidden views must not send initial messages (R7 — all views share useLocation)
    if (!isActive) return;
    // Only proceed if we have the required IDs
    if (!workspaceId || !threadId) {
      return;
    }

    // Handle regular message flow. The welcome flow's opening turn goes this
    // way too, and when it asks the agent where to start it has no message of
    // its own: a hidden opener, sent with an empty one.
    if (carriesSend(location.state) && !initialMessageSentRef.current) {
      // Merge state.skills (names) into additionalContext as skill entries,
      // so hidden skills preloaded upstream (e.g. chart-annotation from
      // MarketView) stay active in the thread this send starts.
      const mergeSkills = (
        context: Record<string, unknown>[] | null | undefined,
        skills: unknown,
      ): Record<string, unknown>[] | null => {
        const base = Array.isArray(context) ? [...context] : [];
        if (Array.isArray(skills)) {
          for (const name of skills) {
            if (typeof name !== 'string' || !name) continue;
            if (base.some((c) => c?.type === 'skills' && c?.name === name)) continue;
            base.push({ type: 'skills', name });
          }
        }
        return base.length > 0 ? base : null;
      };

      // For new threads (__default__), send immediately without waiting for history
      // For existing threads, wait for history to finish loading
      // This ensures we don't send duplicate messages
      if (threadId !== '__default__' && (isLoadingHistory || isLoading)) return;
      initialMessageSentRef.current = true;
      // Capture state values before clearing (navigate may update location ref)
      const {
        initialMessage,
        additionalContext,
        attachmentMeta,
        model,
        reasoningEffort,
        speed,
        widgetSnapshots,
        packContext,
        skills,
        hiddenOpener,
        threadTitle,
        handoff,
        sharedWithWorkspace: landingShared,
      } = location.state;
      const mergedContext = mergeSkills(additionalContext, skills);
      // Clear navigation state to prevent re-sending on re-renders
      setKickoffSending(true);
      navigate(location.pathname, { replace: true, state: {} });
      const send = () => {
        void Promise.resolve(handleSendMessage(initialMessage ?? '', mergedContext, attachmentMeta || null, {
          model,
          reasoningEffort,
          speed,
          widgetSnapshots,
          packContext,
          subagentsAllowed: subagentsToSend,
          ...tuningToSend,
          sharedWithWorkspace: landingShared,
          hiddenOpener,
          threadTitle,
        })).finally(() => setKickoffSending(false));
      };
      // The welcome flow's hand-off is sent at once: the view is mounted by
      // the time its effects run, and the hand-off into it holds the page
      // still until the turn is drawn. Anything else waits a small delay to
      // ensure the component is fully mounted.
      if (handoff) send();
      else setTimeout(send, 100);
    }
  }, [location.state, workspaceId, threadId, isLoading, isLoadingHistory, handleSendMessage, navigate, location.pathname, isActive, subagentsToSend, tuningToSend]);

  // The welcome's thread is never an empty chat: until its opening turn goes
  // out it draws nothing where the prompt to type would be. The route state
  // carrying the turn is cleared as it goes, so one that could not go out
  // leaves the prompt. Drawn, the turn tells the hand-off it can land.
  const awaitingKickoff = kickoffView && messages.length === 0 && state?.handoff === true;
  const kickoffShown = kickoffView && messages.length > 0;
  useLayoutEffect(() => {
    if (kickoffShown) markHandoffReady();
  }, [kickoffShown]);

  // Re-seed the composer from navigation state that carries no send (the
  // auto-send branch above already consumes them inline).
  // Used by the ContextOverflowPill click handoff: dashboard → /chat with
  // queued widget cards but no auto-send. And by Plugins → Subagents' "Create
  // with the agent", which hands it a sentence to finish rather than send.
  // And by the Chief of Staff's starter questions.
  // Once per navigation, not once per view: an unsent __default__ view is
  // kept while the user goes back to the gallery, and the next starter lands
  // on the same one. Only the view on screen takes it, since every cached
  // view reads the same location.
  const reseededKeyRef = useRef<string | null>(null);
  useEffect(() => {
    if (!isActive || reseededKeyRef.current === location.key) return;
    const navState = location.state as LocationState | null;
    const snaps = navState?.widgetSnapshots;
    const draft = navState?.draftMessage;
    if ((!snaps?.length && !draft) || carriesSend(navState)) return;
    reseededKeyRef.current = location.key;
    snaps?.forEach((s) => chatInputRef.current?.addWidgetSnapshot(s));
    if (draft && navState?.draftAppend) chatInputRef.current?.giveBack(draft);
    else if (draft) chatInputRef.current?.setValue(draft, navState?.draftCommands);
    navigate(location.pathname, { replace: true, state: { ...navState, widgetSnapshots: undefined, draftMessage: undefined, draftCommands: undefined, draftAppend: undefined } });
  }, [isActive, location.key, location.state, location.pathname, navigate]);





  // Screen-reader announcements for tool-call completions (polite live region).
  const recentlyCompletedAnnouncement = useToolCallAnnouncer(messages, chatRootDir);


  // When this view becomes active (thread switch or new thread):
  // 1. Close the nav drawer: a cached view was left however it stood, and the
  //    drawer covers the thread this view is here to show
  // 2. Scroll to bottom — while hidden (display:none) auto-scroll is a no-op
  // A run that started or ended while it was hidden is useForeignRunCatchUp's.
  const prevIsActiveRef = useRef(false);
  useEffect(() => {
    if (isActive && !prevIsActiveRef.current) {
      handleNavMinimize();

      const tidNow = currentThreadId || threadId;
      requestAnimationFrame(() => {
        // First-mount restore is owned by the entry-restore effect. Here we only
        // catch up a cached re-entry to the bottom if the user left it at bottom;
        // otherwise the DOM scroll position preserved under display:none stands.
        if (restoredForThreadRef.current === tidNow && isNearBottomRef.current) {
          pinToBottom('auto');
        }
      });
    }
    prevIsActiveRef.current = isActive;
  }, [isActive, currentThreadId, threadId, pinToBottom, handleNavMinimize, isNearBottomRef, restoredForThreadRef]);

  const feedThreadId = currentThreadId || threadId;
  const computerHold = useComputerHold({
    threadId: feedThreadId, workspaceId, shared: sharedThreadView, othersTurn: !!othersTurn, readOnly,
    chat: { liveMessages, isLoading, isLoadingHistory, turnStatus, cancelComputerWait, stopWorkflow },
  });
  useForeignRunCatchUp({
    threadId: feedThreadId,
    isActive,
    busy: isLoading || isLoadingHistory || isLoadingThread,
    awaitingReportBack,
    isOwnRun,
    catchUp: reconnectIfStaleRun,
  });

  const attachComposer = useCallback((el: HTMLDivElement | null) => {
    composerElRef.current = el;
    if (!el) return;
    const stop = publishComposerHeight(el);
    return () => {
      stop();
      composerElRef.current = null;
    };
  }, []);

  // The minimap's turn rail: desktop only, on the main thread, with no panel
  // beside the chat. The transcript keeps its lines clear of it.
  const minimapShown = isActive && !isMobile && !rightPanelType && activeAgentId === 'main';

  // About the thread and its computer rather than the next send, so they sit
  // under the last reply and stay there when the reader scrolls up, instead of
  // floating over the history with the composer. At a file's foot, where the
  // transcript is out of view, they come along above the composer. Keyed, so
  // the transcript can close a row that a condition here takes away.
  const threadNotices: ThreadNotice[] = [];
  // A notice is not about the running turn, so it need not wait for it to end.
  if (messageError && (!isLoading || (typeof messageError === 'object' && messageError.kind === 'notice'))) {
    threadNotices.push({
      key: 'error',
      node: (
        <ErrorBanner
          error={messageError}
          reportThreadId={currentThreadId && currentThreadId !== '__default__' ? currentThreadId : undefined}
        />
      ),
    });
  }
  if (chatComputer?.ssh?.runtime_profile && !standInId && !isLoadingHistory && !isLoadingThread
    && (chatComputer.status === 'starting' || chatComputer.ssh.runtime_profile === 'minimal')) {
    threadNotices.push({
      key: 'runtime',
      node: <RuntimeUpgrade key={chatComputer.computer_id} computer={chatComputer} messages={messages}
        idle={!isLoading && !isStreaming && !hasActiveSubagents && !pendingInterrupt} />,
    });
  }
  if (isHome) threadNotices.push({ key: 'home', node: <HomePlacementNotice /> });
  if (workspaceRecord?.computer_id && capabilities.restoreOffer) {
    threadNotices.push({
      key: 'restore',
      node: <ChatRestoreOffer workspaceId={workspaceId} computerId={workspaceRecord.computer_id} listed={!filesLoading} />,
    });
  }
  if (workspaceRecord?.computer_id) {
    threadNotices.push({ key: 'disk', node: <ChatDiskWarning computerId={workspaceRecord.computer_id} /> });
  }

  // Early return if workspaceId or threadId is missing
  if (!workspaceId || !threadId) {
    return (
      <div className="flex items-center justify-center h-full" style={{ backgroundColor: 'var(--color-bg-page)' }}>
        <p className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('chatView:chat.missingWorkspaceOrThread')}
        </p>
      </div>
    );
  }

  return (
    <PackChatProviders composer={chatInputRef} sendContext={sendContext}>
    <ThreadStatusContext value={threadStatus}>
    {/* What the packs read live for the tray and the panel. */}
    <PackThreadProviders contents={trayContents} active={isActive}>
    <WorkspaceProvider workspaceId={workspaceId} downloadFile={null} folders={chatFolders}>
    {/* A link in the transcript that changes the route unmounts the file
        panel beside it, so it leaves through the panel's guard like the
        panel's own exits do. */}
    <RouteLeaveGuardContext value={leaveFiles}>
    <LinkActionsContext value={links}>
    <ThreadCommandsContext value={panelThreadId ?? null}>
    <ThreadMessageContext value={threadMessage}>
    <ChatCommentSendsProvider value={commentSends}>
    {/* Both transcripts share display preferences and live task telemetry. */}
    <SubagentTelemetryContext value={subagentTelemetry}>
    <WorkflowRunContext value={resolveWorkflowRun}>
    <SharedThreadContext value={sharedThreadView}>
    <SideChatParent value={sideChatParent}>
    <TranscriptDisplayContext value={transcriptDisplay}>
    <ComposerDockContext value={composerDock.context}>
    {/* `h-full`, never `h-screen`: this fills the shell's content column, which
        is the viewport only when nothing else is in it. Pinning it to 100vh
        pushes it out of its own box the moment anything is (the offline
        banner). It carried a 10px entrance slide too, which for a box that
        exactly fills its scroll parent hung 10px past the bottom for the length
        of the animation and flashed a scrollbar on every mount; the route-level
        fade in Main.tsx already covers the transition. */}
    <div
      ref={containerRef}
      data-handoff-scope={kickoffView ? '' : undefined}
      className="relative flex w-full overflow-hidden h-full"
      style={{
        backgroundColor: 'var(--color-bg-page)',
      }}
    >
      {/* Polite aria-live region for screen-reader announcements when tool
          calls reach a terminal state. Visually hidden via sr-only. */}
      <div aria-live="polite" aria-atomic="false" className="sr-only">
        {recentlyCompletedAnnouncement}
      </div>
      {/* Left Side: Topbar + Sidebar + Chat Window. Inert under an expanded
          panel, so focus and a screen reader stay on what is shown, and
          isolated, so the chat's own raised layers (the jump-to-latest pill)
          stay under it rather than stacking against it. */}
      <div
        data-bot-gaze-scope={botChat ? '' : undefined}
        className={cn('flex flex-col flex-1 min-w-0', panelExpanded && 'isolate')}
        inert={panelExpanded}
      >
        {/* Top bar */}
        {/* `drag` makes this the window's drag band inside the desktop shell.
            It already spans the titlebar and is mostly empty, so the shell gets
            a full-width band at no layout cost; the buttons in it opt out
            through the global no-drag rule. */}
        <div
          data-chrome="drag"
          data-handoff="header"
          className={cn(
            'items-center border-b min-w-0 shrink-0',
            botChat
              ? 'grid grid-cols-[minmax(max-content,1fr)_minmax(0,auto)_minmax(max-content,1fr)] gap-1 px-2 md:px-4 h-[calc(3.25rem+1px)]'
              : 'flex justify-between px-4 py-2',
          )}
          style={{ borderColor: 'var(--color-border-muted)', cursor: isMobile ? 'pointer' : undefined }}
          onClick={handleTopBarTap}
        >
          <div className={cn('flex items-center min-w-0 shrink', botChat ? 'gap-1 md:gap-4' : 'gap-4')}>
            <SidebarReveal titlebar />
            <button
              onClick={up}
              className="p-2 rounded-md transition-colors shrink-0 hover:bg-(--color-border-muted)"
              style={{ color: 'var(--color-text-primary)' }}
              title={
                activeAgentId !== 'main'
                  ? activeAgent?.ownerTaskId
                    ? t('chatView:chat.backToWorkflow', 'Back to workflow')
                    : t('chatView:chat.backToMain', 'Back to main')
                  : state?.fromThreadId
                    ? (fromBotName
                      ? t('agents.backToBot', { name: fromBotName })
                      : state.fromHome === false ? t('chatView:chat.backToConversation') : t('agents.backToChiefOfStaff'))
                    : t('workspaces:workspace.backToThreads')
              }
            >
              <ArrowLeft className="h-5 w-5" />
            </button>
            {isMobile && (
              <button
                onClick={() => setNavPanelVisible(true)}
                className="p-2 rounded-md transition-colors shrink-0"
                style={{ color: 'var(--color-text-primary)' }}
                title={t('sidebar.menu')}
              >
                <Menu className="h-5 w-5" />
              </button>
            )}
            {!botChat && (
            <div className="flex min-w-0 flex-col items-start">
            <h1 className={cn('max-w-full min-w-0 title-font text-[length:var(--cs-text-heading,1rem)] font-semibold tracking-[var(--cs-title-track,-0.01em)] whitespace-nowrap truncate', isMobile ? 'leading-5' : 'leading-6')} style={{ color: 'var(--color-text-primary)' }}>
              {/* The bar's tap is a pointer's shortcut, and a bar holding buttons
                  cannot be one. The title is the same action as a real control,
                  named by the words on it, with what it does as its description. */}
              {isMobile ? (
                <button type="button" className="block max-w-full truncate text-left" title={t('chatView:chat.scrollToTop')} onClick={scrollThreadToTop}>
                  {workspaceName || t('thread.workspace')}
                </button>
              ) : <ChatBreadcrumb crumbs={crumbs} />}
            </h1>
            {isMobile && activeAgentId === 'main' && <ThreadHandle threadId={currentThreadId} className="py-0" />}
            </div>
            )}
            {/* The thread's handle, to copy and hand to an agent. On a
                phone it is the title's second line, so the bar keeps its
                height and the workspace keeps its width. */}
            {!botChat && !isMobile && activeAgentId === 'main' && (
              <ThreadHandle threadId={currentThreadId} />
            )}
            {activeAgentId === 'main' && (
              <ForkedFromLink threadId={currentThreadId} onOpen={leaveToThread} />
            )}
            {isLoadingHistory ? (
              <span className="text-xs whitespace-nowrap" style={{ color: 'var(--color-text-tertiary)' }}>
                {t('chatView:chat.loadingHistory')}
              </span>
            ) : null}
          </div>

          {botChat && (
            <BotChatTitle
              key={liveThreadId}
              playArea={botPlayArea}
              motionRef={botMotion}
              threadId={liveThreadId}
              running={isLoading}
              waiting={!!pendingInterrupt}
              last={messages.findLast(message => message.role === 'assistant')}
              bot={botChat.bot}
              name={botChat.name}
              isMobile={isMobile}
              onScrollToTop={scrollThreadToTop}
              side={groupChat ? 'work' : 'chat'}
            />
          )}
          <div className={cn('flex items-center', botChat ? 'justify-self-end gap-1 md:gap-2' : 'gap-2')}>
            {/* A phone has no sidebar search row and, mostly, no ⌘K. */}
            {isMobile && <PaletteSearchButton />}
            {isActive && panelThreadId && activeAgentId === 'main' && !readOnly && (
              <SideChats key={panelThreadId} parentId={panelThreadId} workspaceId={workspaceId} openChat={handleOpenChat} />
            )}
            {botChat && isMobile ? (
              <BotHeaderMenu
                bot={botChat.bot}
                name={botChat.name}
                threadId={currentThreadId && currentThreadId !== '__default__' ? currentThreadId : null}
                workspaceId={workspaceId}
                side={groupChat ? 'work' : 'chat'}
              />
            ) : (
              <>
                {botChat && <BotSettingsButton bot={botChat.bot} />}
                {currentThreadId && currentThreadId !== '__default__' && !readOnly && mayShareBotChat(botChat) && (
                  <ShareButton threadId={currentThreadId} initialIsShared={threadIsShared} workspaceId={workspaceId} botConversation={!!botChat} />
                )}
              </>
            )}
            {/* On desktop the open panel carries this toggle in the same
                corner, so it is sized and placed as the panel's own buttons
                are and the icon does not move when the panel opens. */}
            {(isMobile || rightPanelType !== 'file') && (
              <button
                type="button"
                data-panel-toggle="header"
                onClick={(event) => { handleToggleFilePanel(); if (!isMobile) handOffToggleFocus(event, 'panel'); }}
                onPointerEnter={() => { void loadFilePanel(); }}
                onFocus={() => { void loadFilePanel(); }}
                aria-pressed={rightPanelType === 'file'}
                className="transition-colors hover:bg-(--color-border-muted) p-2 rounded-md md:p-1.5 md:-mr-2 md:rounded-[4px]"
                style={{ color: 'var(--color-text-primary)' }}
                title={t('chatView:chat.workspaceFiles')}
                aria-label={t('chatView:chat.workspaceFiles')}
              >
                <PanelRight className="size-5 md:size-4" />
              </button>
            )}
          </div>
        </div>

        {privacy && activeAgentId === 'main' && <ThreadPrivacyRow privacy={privacy} />}
        {find && activeAgentId === 'main' && <FindBar find={find} agentName={agentName} />}
        {shareDialog}

        {/* Content area: Chat Window (+ nav drawer on mobile — desktop nav
            lives in the app-shell AppSidebar now) */}
        <div className="flex-1 flex overflow-hidden" style={{ position: 'relative', containerType: 'inline-size' }}>
          {isMobile && (
            <MobileNavDrawer
              visible={navPanelVisible}
              onMinimize={handleNavMinimize}
              isActive={isActive}
              workspaceId={workspaceId}
              threadId={liveThreadId}
              workspaceName={workspaceName}
            />
          )}

          {/* Chat Window — full width; the mobile nav drawer overlays (never pushes) */}
          <div className="flex-1 flex flex-col overflow-hidden min-w-0 relative">
            {/* Messages Area - Fixed height, scrollable */}
            <div
              ref={msgAreaRef}
              className="flex-1 overflow-hidden"
              style={{
                minHeight: 0,
                height: 0, // Force flex-1 to work properly
                position: 'relative',
              }}
            >
              <MessageSelectionQuote
                key={`${threadId}:${activeAgentId}:${isActive}`}
                surfaceRef={msgAreaRef}
                active={!!isActive && activeAgentId === 'main' && !readOnly}
                agentName={agentName}
                onAddContext={handleAddContext}
              />
              {/* Keyed so the main transcript and a subagent's never share elements:
                  the follows and the pinned send's floor write to them outside
                  React, and a reused element keeps what they wrote. Every other tab,
                  a workflow run's included, shares one: their follow is re-made per
                  tab (useStreamFollow's `view`), and a key that changed between them
                  would run it once on the tab left behind, spending the next tab's
                  saved place there. */}
              {activeAgentId === 'main' ? (
                <ScrollArea key="main" ref={scrollAreaRef} className={cn(TRANSCRIPT_SCROLL, !isMobile && !rightPanelType && 'chat-scroll-hide-scrollbar')}>
                  {/* The floor a pinned send holds open (chatView/turnPin); a transition would
                      hand the pin last frame's floor. A thread opened mid-way sits at the
                      bottom under a skeleton, and back on top while a pin holds room. */}
                  <div
                    ref={transcriptFloorRef}
                    data-transcript-floor=""
                    className={cn(
                      'group/floor transition-none',
                      olderHistory.aligned && 'flex min-h-full flex-col justify-end data-[pinned]:justify-start',
                    )}
                  >
                    {olderHistory.aligned && (olderHistory.status === 'idle' || olderHistory.status === 'loading') && (
                      <OlderHistorySkeleton />
                    )}
                    <div className={`px-3 pt-3 md:px-6 md:pt-4 ${TRANSCRIPT_BOTTOM_PAD} flex justify-center`}>
                      {/* clip, not hidden: hidden makes overflow-y auto, and a sent bubble's
                          rise would overflow this column and flash a scrollbar. */}
                      {/* Beside the minimap the column keeps 48px off each
                          edge, the rail's 12px inset and 32px width and a
                          4px gap, so no line runs under its ticks; kept even
                          on both sides, it stays centred over the composer.
                          Only a column narrow enough to reach the rail
                          gives anything up. */}
                      <div
                        data-transcript-content=""
                        className="w-full max-w-3xl overflow-x-clip"
                        style={minimapShown ? BESIDE_MINIMAP : undefined}
                      >
                        <OlderHistoryRow
                          getRoot={getMainScrollRoot}
                          status={olderHistory.status}
                          canLoad={isActive && entryRestored && olderHistory.status === 'idle'}
                          onLoad={loadOlderPage}
                        />
                        <MessageActionsProvider actions={messageActions}>
                          {/* Above the list's chunk boundary: one batched
                              dispatch-liveness query for every hand-off card in the
                              list, which a streamed frame does not re-render. */}
                          <DispatchStatusProvider>
                            <TurnEndContext value={setTurnEnd}>
                            <BotMotionContext value={botChat ? botMotion : null}>
                            <LiveMessageList
                              store={liveMessages}
                              isLoading={isLoading}
                              plans={plansUnderMessages}
                              currentSteps={currentSteps}
                              waitingOnReader={!!pendingInterrupt}
                              isLoadingHistory={isLoadingHistory}
                              starting={awaitingKickoff}
                              feedbackByTurn={feedbackByTurn}
                              dispatcherContext={dispatcherContext}
                              ranHere={mainRanHere}
                              holding={heldBeforeWork || computerHold.holding}
                              awaitsComputer={computerHold.awaitsComputer}
                              holdLine={compactionAbove && <CompactingLine {...compactionAbove} />}
                              forkDivider={forkDivider}
                              // Nothing to say hello in: its record may load with no turns.
                              emptyState={botChat && <BotChatEmpty name={readOnly ? '' : botChat.name} description={botChat.bot?.description} />}
                              onCountedRows={setCountedRows}
                              openWork={openWork}
                            />
                            </BotMotionContext>
                            </TurnEndContext>
                          </DispatchStatusProvider>
                        </MessageActionsProvider>
                        <TranscriptStatus
                          modelStatus={modelStatus}
                          isLoading={isLoading}
                          retired={threadModel.retired}
                          turnStatus={displayTurnStatus}
                          model={threadModel.model}
                          compaction={compactionAbove ? null : compaction}
                          queuedSend={queuedSend}
                          threadId={feedThreadId}
                          active={isActive}
                          computerWait={computerHold.notice}
                          notices={composerDock.docked ? [] : threadNotices}
                          noticesDocked={composerDock.docked}
                        />
                        {/* Under a finished reply (hosted only, in one thread, on screen). */}
                        {currentThreadId && currentThreadId !== '__default__' && (
                          <ChatAppsPromptCard
                            threadId={currentThreadId}
                            active={isActive}
                            idle={!isLoading && !isStreaming}
                            replied={messages.some((m) => m.role === 'assistant')}
                          />
                        )}
                      </div>
                    </div>
                  </div>
                </ScrollArea>
              ) : activeAgent && activeAgent.type === WORKFLOW_TASK_TYPE ? (
                // Workflow run detail — a run has no transcript of its own;
                // its progress console replaces the generic subagent layout.
                <ScrollArea key="subagent" ref={subagentScrollRoot} className={TRANSCRIPT_SCROLL}>
                  <div className={`px-3 pt-3 md:px-6 md:pt-4 ${TRANSCRIPT_BOTTOM_PAD} flex justify-center`}>
                    <div className="w-full max-w-3xl">
                      <WorkflowRunDetail
                        // Keyed per run: the detail owns local stop state, and
                        // an unkeyed switch between two runs would carry it over.
                        key={activeAgent.id}
                        agent={activeAgent}
                        onOpenChild={handleOpenSubagentTask}
                        resolveChildTelemetry={subagentTelemetry.resolve}
                        onStop={
                          currentThreadId && currentThreadId !== '__default__'
                            ? () => cancelSubagentTask(currentThreadId, taskIdFromAgentId(activeAgent.id) ?? activeAgent.id)
                            : undefined
                        }
                      />
                    </div>
                  </div>
                </ScrollArea>
              ) : activeAgent ? (
                <ScrollArea key="subagent" ref={subagentScrollRoot} className={TRANSCRIPT_SCROLL}>
                  <div className={`px-3 pt-3 md:px-6 md:pt-4 ${TRANSCRIPT_BOTTOM_PAD} flex justify-center`}>
                    <SubagentTranscript agent={activeAgent} threadId={savedThreadId} navigation={subagentMessageActions} live={subagentTurnLive} readRuns={hydrateTaskTranscript} />
                  </div>
                </ScrollArea>
              ) : (
                // Active agent not found (may have been removed) - fallback
                <div className="flex items-center justify-center h-full">
                  <p className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
                    {t('chatView:chat.agentNotFound')}
                  </p>
                </div>
              )}
              {/* Minimap TOC — desktop only, when no right panel open */}
              {minimapShown && (
                <ChatMinimap
                  store={liveMessages}
                  scrollAreaRef={scrollAreaRef}
                  turnInFlight={isLoading}
                  pinToMessage={pinToMessage}
                  pinTargetRef={pinTargetRef}
                />
              )}
              <JumpLoading going={!!turnJump.going && !turnJump.going.find} />
              {/* Jump-to-latest pill — coexists with the minimap (centered vs
                  right edge): the pill is the quick way down + new-message
                  count, the minimap is navigation. */}
              {activeAgentId === 'main' && (
                <JumpToLatestPill
                  visible={jumpPill.visible}
                  hasNew={jumpPill.hasNew}
                  newCount={jumpPill.newCount}
                  live={turnEndBelowView}
                  onJump={() => pinToBottom('smooth')}
                />
              )}
            </div>

            {botChat && (
              <div
                ref={botPlayArea}
                className="absolute inset-x-0 top-0 z-10 pointer-events-none"
                style={{ bottom: 'var(--composer-h, 0px)' }}
              />
            )}

            {/* Input Area */}
            {/* Floats over the message list, which runs the full column height.
                The rows over the composer float with the transcript showing
                between them; from the composer's top edge down the column is
                the page's ground (composerGround.css), so nothing reads through
                under the status bar. The wrapper's height is published as
                --composer-h for the list's bottom padding and the jump pill. */}
            <div
              ref={attachComposer}
              className={cn(
                'composer-home absolute inset-x-0 bottom-0 z-10 pointer-events-none flex justify-center',
                'px-3 pt-3 pb-[max(0.5rem,env(safe-area-inset-bottom))] md:px-4 md:pt-4 md:pb-2',
              )}
            >
              {/* Re-declares --composer-h for the same reason the transcript
                  content does (TRANSCRIPT_BOTTOM_PAD): nothing in the stack
                  reads it. */}
              {/* The stack moves to the foot of a file tab while the chat is
                  out of view (chatView/useComposerDock), as the same elements. */}
              {/* The rows here that draw a surface (the thread's notices, at a
                  file's foot) take the composer's corner, 16 unless
                  the card style says otherwise (--cs-composer-*,
                  styles/cardStyle.css), and set their text in where Soft's
                  rounder corner needs it. The same rows elsewhere keep their own. */}
              <DockableComposer home={composerDock.home} host={composerDock.host}>
              <div className="w-full max-w-3xl sibling-space-y-3 relative pointer-events-auto [--composer-h:initial] [--stack-row-radius:var(--cs-composer-stack-radius,16px)] [--stack-row-pad:var(--cs-composer-row-pad)]">
                {activeAgentId === 'main' && groupChat ? (
                  <ComposerGround home={getComposer} scroller={getMainScrollRoot} docked={composerDock.docked}>
                    <GroupChatWorkFoot chat={groupChat} />
                  </ComposerGround>
                ) : activeAgentId === 'main' ? (
                  <>
                    {/* Only rows with a surface of their own sit here: the
                        transcript scrolls beneath this stack, and a bare line
                        of text over it reads as part of whatever is under it.
                        The thread's status lines are under the last reply
                        instead (data-transcript-status), and what it waits on
                        is chips in the tray. */}
                    {tray.above}
                    {/* Each a row of the stack; one that renders nothing leaves
                        no element, so it takes no gap. */}
                    {composerDock.docked && threadNotices.map(({ key, node }) => <React.Fragment key={key}>{node}</React.Fragment>)}
                    {/* At a file's foot the transcript is out of view, so the
                        turn's progress comes along with the composer. */}
                    {composerDock.docked && <DockTurnStatus running={isLoading} messages={messages} />}
                    {/* One row: the drawer is a tab tucked under the composer's top
                        edge, so no status row may come between them, and the
                        parent's sibling gap must not either. */}
                    {othersTurn && (
                      <RuleRow
                        icon={Users}
                        title={othersTurnWords(t, othersTurn.name, othersTurn.waiting)}
                      />
                    )}
                    <ComposerGround home={getComposer} scroller={getMainScrollRoot} docked={composerDock.docked}>
                      <QueuedTray chat={chat} composer={chatInputRef} statusFolding={trayPhase === 'folding' || trayPhase === 'unfolding'} />
                      <div data-handoff="composer" onInputCapture={botChat ? e => botMotion.current?.onInput(e) : undefined}>
                        <ChatInput
                          ref={chatInputRef}
                          onSend={handleSendWithAttachments}
                          draftKey={composerDraftKey}
                          {...composerDeck}
                          disabled={isLoadingHistory || !workspaceId || !!pendingInterrupt}
                          sendHeld={!!othersTurn}
                          onStop={handleStopButton}
                          isLoading={isLoading}
                          isCompacting={!!isCompacting}
                          {...suggestedMessage}
                          files={mentionFilesLoading ? null : mentionFiles}
                          tokenUsage={tokenUsage}
                          tokenUsagePending={isLoadingHistory}
                          threadId={panelThreadId}
                          onSideChat={panelThreadId ? openSideChat : undefined}
                          onAction={handleAction}
                          model={threadModel.model}
                          sendModel={threadModel.sendModel}
                          onPickModel={pickThreadModel}
                          threadModels={threadModels}
                          threadTurnModels={threadTurnModels}
                          subagentsAllowed={threadSubagents.allowed}
                          onToggleSubagents={threadSubagents.setAllowed}
                          tuning={threadTuning.tuning}
                          onPickReasoningEffort={threadTuning.setReasoningEffort}
                          onPickSpeed={threadTuning.setSpeed}
                          modelHidden={!!sharedBot}
                          selectedWorkspaceId={workspaceId}
                          inHome={isHome}
                          header={tray.strip}
                          toolbarStatus={(privacyChip || tray.dock) && <>{privacyChip}{tray.dock}</>}
                          notices={composerNotices}
                        />
                      </div>
                      {/* At a file's foot the chat's computer and spend are not
                          what the reader is looking at, and a floating composer
                          has no ground for a line of text to sit on. */}
                      {!composerDock.docked && (
                        <ComposerStatusBar
                          computer={(standInId ? standInComputer : chatComputer) ?? null}
                          starting={displayTurnStatus.workspaceStarting}
                          threadId={panelThreadId ?? null}
                          botId={botChat?.bot && !sharedBot ? botChat.botId : null}
                          tokenUsage={tokenUsage}
                          running={isLoading}
                          active={isActive}
                          note={sharedBot && botChat ? <SharedBotChatNote workspace={sharedBot.workspace_name} /> : undefined}
                        />
                      )}
                    </ComposerGround>
                    {/* Last in the stack: the parent's sibling gap gives every
                        row after the first a top margin, so one mounted ahead
                        of the others would shift them by it. */}
                    {isReconnecting && <ReconnectingChip />}
                  </>
                ) : activeAgent && activeAgent.type !== WORKFLOW_TASK_TYPE ? (
                  // Workflow runs are script-driven and take no steering input —
                  // the run detail above is their whole surface.
                  <SubagentStatusBar
                    agent={activeAgent}
                    model={activeAgent.model}
                    onSendInstruction={instructSubagent}
                  />
                ) : null}
              </div>
              </DockableComposer>
            </div>
          </div>
        </div>
      </div>

      {/* Mobile detail bottom sheet — always rendered so exit animation works */}
      {isMobile && (
        <MobileBottomSheet
          open={rightPanelType === 'detail' && !!detailToolCall}
          onClose={handleCloseDetailPanel}
          sizing="fixed"
          style={{ paddingBottom: 'calc(var(--bottom-tab-height, 0px) + 16px)' }}
        >
          <Suspense fallback={null}>
            <DetailPanel
              key={detailToolCall?.toolCall?.id}
              toolCallProcess={detailToolCall}
              onOpenFile={handleOpenFileFromChat}
              onOpenSubagentTask={handleOpenSubagentTask}
              active={isActive}
            />
          </Suspense>
        </MobileBottomSheet>
      )}

      {/* Mobile preview bottom sheet. Desktop shows a running app as a tab in
          the file panel instead; the sheet has no tab strip to land in. */}
      {isMobile && (
        <MobileBottomSheet
          open={rightPanelType === 'preview' && !!previewData}
          onClose={handleClosePreview}
          sizing="fixed"
          height="75vh"
          className="px-0! overflow-hidden!"
        >
          <Suspense fallback={null}>
            <PreviewViewer
              url={previewData?.url ?? ''}
              port={previewData?.port ?? 0}
              title={previewData?.title}
              path={previewData?.path}
              workspaceId={previewData?.workspaceId}
              loading={previewData?.loading}
              error={previewData?.error}
              onClose={handleClosePreview}
              onRefresh={handleRefreshPreview}
              reloadToken={previewData?.reloadToken}
            />
          </Suspense>
        </MobileBottomSheet>
      )}

      {/* Right Side: File panel (mobile overlay) or split panel (desktop) */}
      {isMobile ? (
        /* Mobile: no AnimatePresence — avoids exit animation restart when React Router
           re-renders mid-exit (popstate triggers RR location change during framer-motion
           exit, causing the panel to briefly re-appear and slide out again).
           Entry animation + drag-to-dismiss still work via motion.div. */
        rightPanelType === 'file' && (
          <motion.div
            key="file"
            initial={{ x: '100%' }}
            animate={{ x: 0 }}
            transition={TWEEN.enter}
            onAnimationComplete={onSheetLanded}
            // A tab that pans with the same rightward swipe (a chart) closes by its button.
            drag={packTabView(activeTabKind)?.pans ? false : 'x'}
            dragConstraints={{ left: 0, right: 0 }}
            dragElastic={{ left: 0, right: 0.5 }}
            onDragEnd={(_: unknown, info: PanInfo) => {
              if (info.velocity.x > 300 || info.offset.x > 120) {
                leaveFiles(() => {
                  setRightPanelType(null);
                  popPanelHistory();
                });
              }
            }}
            className="flex overflow-hidden mobile-panel-overlay"
            style={{ position: 'absolute', top: 0, left: 0, right: 0, bottom: 0, zIndex: 30, backgroundColor: 'var(--color-bg-page)' }}
          >
            <div className="shrink-0 h-full" style={{ width: '100%' }}>
              <Suspense fallback={null}>
                <PanelOnceLoaded>
                <WorkspaceProvider workspaceId={panelWorkspaceId} downloadFile={null} folders={panelFolders}>
                <FilePanel
                  workspaceId={panelWorkspaceId}
                  threadId={panelThreadId}
                  chatKey={panelChatKey}
                  isActive={isActive}
                  onClose={() => { setRightPanelType(null); popPanelHistory(); }}
                  onLeaveGuardChange={handleFilesLeaveGuardChange}
                  onActiveTabKindChange={handleActiveTabKindChange}
                  target={panelTarget}
                  onTargetHandled={handleTargetHandled}
                  onTargetMemoryHandled={handleTargetMemoryHandled}
                  onOpenPage={handleOpenPage}
                  onOpenSubagentTask={handleOpenSubagentTask}
                  transcript={transcript}
                  onOpenFile={handleOpenFileFromChat}
                  getRecentWritePaths={getRecentWritePaths}
                  files={workspaceFiles}
                  filesTruncated={filesTruncated}
                  filesLoading={filesLoading}
                  filesError={filesError}
                  onRefreshFiles={refreshFiles}
                  onFileArtifact={handleFileArtifact}
                  onAddContext={activeAgentId === 'main' && !readOnly ? handleAddPanelContext : null}
                  agentName={agentName}
                  showSystemFiles={showSystemFiles}
                  onToggleSystemFiles={() => {
                    setShowSystemFiles((v) => {
                      localStorage.setItem('filePanel.showSystemFiles', String(!v));
                      return !v;
                    });
                  }}
                  {...panelOrigin}
                  browserView={browserViewFor(panelWorkspaceId)}
                />
                </WorkspaceProvider>
                </PanelOnceLoaded>
              </Suspense>
            </div>
          </motion.div>
        )
      ) : (
        <>
        {/* Resize divider — outside overflow-hidden panel so its wide hover zone isn't clipped */}
        {rightPanelType && !panelExpanded && (
          <div
            className={`chat-split-divider${isDragging ? ' dragging' : ''}`}
            onMouseDown={handleDividerMouseDown}
          />
        )}
        <AnimatePresence>
          {rightPanelType && (
            <motion.div
              ref={panelWrapperRef}
              initial={{ width: 0, opacity: 0 }}
              animate={{ width: rightPanelWidth, opacity: 1 }}
              exit={PANEL_EXIT}
              transition={(isDragging || dragJustEnded)
                ? { duration: 0 }
                : PANEL_OPEN
              }
              className="flex shrink-0 overflow-hidden"
            >
              {/* Expanded, the panel lies over the whole view while the
                  wrapper keeps its width in the row: the chat underneath
                  keeps its layout and scroll, and the panel stays the same
                  element, so a running app's iframe does not reload. */}
              <div
                ref={panelInnerRef}
                data-panel-inner
                className={panelExpanded ? 'absolute inset-0 z-10' : 'shrink-0 h-full'}
                style={panelExpanded ? undefined : { width: rightPanelWidth }}
              >
                <Suspense fallback={rightPanelType === 'file' ? <PanelLoadingStrip onClose={() => { setRightPanelType(null); popPanelHistory(); }} /> : null}>
                  {rightPanelType === 'file' ? (
                    <PanelOnceLoaded loading={<PanelLoadingStrip onClose={() => { setRightPanelType(null); popPanelHistory(); }} />}>
                    <WorkspaceProvider workspaceId={panelWorkspaceId} downloadFile={null} folders={panelFolders}>
                    <FilePanel
                      workspaceId={panelWorkspaceId}
                      threadId={panelThreadId}
                      chatKey={panelChatKey}
                      isActive={isActive}
                      onClose={() => { setRightPanelType(null); popPanelHistory(); }}
                      expanded={panelExpanded}
                      onToggleExpanded={handleTogglePanelExpanded}
                      panelToggle
                      onLeaveGuardChange={handleFilesLeaveGuardChange}
                      onActiveTabKindChange={handleActiveTabKindChange}
                      target={panelTarget}
                      onTargetHandled={handleTargetHandled}
                      onTargetMemoryHandled={handleTargetMemoryHandled}
                      onOpenPage={handleOpenPage}
                      onOpenSubagentTask={handleOpenSubagentTask}
                      transcript={transcript}
                      onOpenFile={handleOpenFileFromChat}
                      getRecentWritePaths={getRecentWritePaths}
                      files={workspaceFiles}
                      filesTruncated={filesTruncated}
                      filesLoading={filesLoading}
                      filesError={filesError}
                      onRefreshFiles={refreshFiles}
                      onFileArtifact={handleFileArtifact}
                      onAddContext={activeAgentId === 'main' && !readOnly ? handleAddPanelContext : null}
                      agentName={agentName}
                      showSystemFiles={showSystemFiles}
                      onToggleSystemFiles={() => {
                        setShowSystemFiles((v) => {
                          localStorage.setItem('filePanel.showSystemFiles', String(!v));
                          return !v;
                        });
                      }}
                      {...panelOrigin}
                      browserView={browserViewFor(panelWorkspaceId)}
                    />
                    </WorkspaceProvider>
                    </PanelOnceLoaded>
                  ) : null}
                </Suspense>
              </div>
            </motion.div>
          )}
        </AnimatePresence>
        </>
      )}

      {publishDialog}
    </div>
    </ComposerDockContext>
    </TranscriptDisplayContext>
    </SideChatParent>
    </SharedThreadContext>
    </WorkflowRunContext>
    </SubagentTelemetryContext>
    </ChatCommentSendsProvider>
    </ThreadMessageContext>
    </ThreadCommandsContext>
    </LinkActionsContext>
    </RouteLeaveGuardContext>
    </WorkspaceProvider>
    </PackThreadProviders>
    </ThreadStatusContext>
    </PackChatProviders>
  );
}

export default ChatView;
