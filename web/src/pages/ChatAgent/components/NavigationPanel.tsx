import React, { Suspense, lazy, useState, useCallback, useMemo, useRef, useSyncExternalStore } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import type { DragStartEvent, DragEndEvent, Modifier } from '@dnd-kit/core';
import { ChevronsDown, LayoutGrid } from 'lucide-react';
import { useWorkspaceActions } from './workspaceActions';
import { isEffectivelyPinned } from '../hooks/useNavigationData';
import type { NavWorkspace } from '../hooks/useNavigationData';
import { useIsMobile } from '@/hooks/useIsMobile';
import {
  expandedWorkspaces,
  notifyNavExpansion,
  subscribeNavExpansion,
  getNavExpansionVersion,
  toggleWorkspaceExpansion,
  useRevealRequest,
  finishReveal,
  startReveal,
} from './navExpansionStore';
import { BOTS_FEATURE, useBots } from '@/hooks/useBots';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { cachedThreadRow } from '@/lib/threadListCache';
import { resetSharedWorkspaceThreads } from '@/lib/navThreadsStore';
import { getNavPrefs, setSectionFolded, useNavPrefs } from '../utils/navPrefs';
import { botFilterMoved, threadPlaces, useNavHidesBotWork, type ThreadPlaces } from '../utils/navBotThreads';
import { THREAD_LIST_MAX } from '../utils/api/threads';
import { useLiveThread } from '../utils/threadQueries';
import { NavSectionAction, NavSectionFold, NavSectionHeader } from './NavSection';
import { NAV_SCROLLER, rowOffset, travelTo } from './navSectionScroll';
import { WorkspaceTreeRow, WorkspaceDragChip } from './NavigationRows';
import { NavThreadActionsContext, type NavThreadActions } from './navThreadActions';
import type { ThreadsData } from './NavigationRows';
import { useArchiveThreadConfirm } from './threadArchiveAction';
import { useThreadDeleteConfirm } from './threadDeleteAction';
import type { ShareThreadTarget } from './ShareThreadDialog';
import { NavTreeContext, useNavTreeKit, type DragGate } from './navTreeKit';
import { isThreadRemoved } from '@/lib/deletedThreads';
import { knownGroupChat } from '@/lib/groupChats';
import { useQueryClient } from '@tanstack/react-query';
import { isWorkspaceThreadsPage } from '@/lib/queryKeys';
import { useAccount } from '@/hooks/useAccount';
import type { SharedWorkspaceEntry } from '@/types/sharedWorkspaces';
import type { Thread } from '@/types/api';
import type { SharedNavRow } from './sharedNavRows';
import { withCopy } from '@/i18n';
import { MountOnceOpen } from '@/components/MountOnceOpen';
import { useLoadMoreFocus } from './loadMoreFocus';
import './NavigationPanel.css';

// Lazy: the tree is on every page, and the panel opens only from a shared row's menu.
const MembersDialog = lazy(() => import('@/components/sharedWorkspaces/MembersDialog').then((m) => ({ default: m.MembersDialog })));
// Lazy for the same reason: it opens only from a thread's menu, and its panel
// brings the share-link and artifact code with it.
const ShareThreadDialog = lazy(withCopy(() => import('./ShareThreadDialog'), ['filePanel', 'org', 'workspaces']));

interface NavigationPanelProps {
  /** Whether this panel's host ChatView is the visible one. Up to 5 ChatViews
   *  stay mounted (display:none); only the active one should auto-page threads. */
  isActive?: boolean;
  workspaces: NavWorkspace[];
  workspaceThreads: Record<string, ThreadsData>;
  currentWorkspaceId?: string | null;
  currentThreadId?: string | null;
  expandWorkspace: (wsId: string) => void;
  onNavigateThread: (wsId: string, threadId: string) => void;
  hasMore?: boolean;
  onLoadMore?: () => void;
  /** Fetch the next page of threads for a workspace ("Show more" row). */
  onLoadMoreThreads?: (wsId: string) => void;
  /** Drag-reorder handler: persist `activeId` dropped onto `overId`'s slot. */
  onReorderWorkspace?: (activeId: string, overId: string) => void;
  /** Pin/unpin a workspace to the top of the list (options menu). */
  onPinWorkspace?: (wsId: string, pinned: boolean) => void;
  /** Persist a workspace rename (options menu → inline edit). */
  onRenameWorkspace?: (wsId: string, name: string) => void;
  /** Open a fresh thread in the given workspace. */
  onNewThread?: (wsId: string) => void;
  /** Pin/unpin a thread to the top of its workspace block (hover action). */
  onPinThread?: (wsId: string, threadId: string, pinned: boolean) => void;
  /** Archive a thread — removes it from the sidebar (hover action). */
  onArchiveThread?: (wsId: string, threadId: string) => void;
  /** Persist a thread rename (right-click menu → inline edit). */
  onRenameThread?: (wsId: string, threadId: string, title: string, previousTitle: string) => void;
  /** Delete a thread for good (right-click menu, after a confirm). Rejects when the server refuses. */
  onDeleteThread?: (wsId: string, threadId: string) => Promise<unknown>;
  /** Right-aligned controls (pin, minimize) rendered in a header row above the list. */
  headerActions?: React.ReactNode;
  /** What scrolls above the workspaces, ending with their header, which folds
   *  them (`useNavLead`). */
  lead?: React.ReactNode;
  /** The organization's workspaces the person is in, drawn as a second group
   *  after their own; absent with shared workspaces off or none to show. */
  sharedWorkspaces?: SharedWorkspaceEntry[];
}

/**
 * The shared group: its "Shared · <organization>" header, then each shared
 * workspace as a section of the same tree. Who the viewer is there is read
 * here, so the person's own group reads nothing new.
 */
function SharedGroup({ entries, onOpenPeople, renderSection }: {
  entries: SharedWorkspaceEntry[];
  onOpenPeople: (workspaceId: string) => void;
  renderSection: (ws: NavWorkspace, dragDisabled: DragGate, shared: SharedNavRow) => React.ReactNode;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const { organizationLabel: organization } = useAccount();
  // Identity-stable per entry, so a memoized row re-renders only when its own
  // standing does.
  const rows = useMemo(() => entries.map((entry) => ({
    ws: entry.workspace as NavWorkspace,
    shared: {
      canManage: entry.shared.can_manage,
      hasUnread: !!entry.has_unread,
      onOpenPeople,
    } satisfies SharedNavRow,
  })), [entries, onOpenPeople]);
  return (
    <div role="group" aria-label={t('sharedWorkspace.sectionLabel', { organization })} data-testid="sidebar-shared-workspaces">
      <NavSectionHeader section="shared" title={t('sharedWorkspace.kicker', { organization })}>
        <NavSectionAction icon={LayoutGrid} label={t('sidebar.workspaceGallery')} onClick={() => navigate('/chat')} />
      </NavSectionHeader>
      <NavSectionFold section="shared">
        {rows.map(({ ws, shared }) => renderSection(ws, true, shared))}
      </NavSectionFold>
    </div>
  );
}

// Cap on how many extra thread pages the active-thread auto-reveal will fetch
// before giving up: covers a genuinely deep thread while bounding a stale or
// deleted id that would otherwise page through the whole workspace.
const MAX_REVEAL_PAGES = 20;

/** Where an ordinary thread is listed: in its workspace alone. */
const ORDINARY_PLACES: ThreadPlaces = { underBot: false, inWorkspace: true };

/** Whether a further page could add rows to a workspace's list: the server
 *  has more, and one read can still reach them. */
function canPage(data: ThreadsData): boolean {
  const loaded = (data.threads || []).length;
  return typeof data.total === 'number' && loaded < data.total && loaded < THREAD_LIST_MAX;
}

/** Marks a row "Show in workspace" brought into view, for a moment. */
function flashRow(row: Element): void {
  row.classList.remove('nav-panel-row-flash');
  // Restarts the animation on a row marked a moment ago.
  void (row as HTMLElement).offsetWidth;
  row.classList.add('nav-panel-row-flash');
  const ended = (e: Event) => {
    // One from inside the row, such as a title's fade, bubbles here too.
    if (e.target !== row) return;
    row.classList.remove('nav-panel-row-flash');
    row.removeEventListener('animationend', ended);
  };
  row.addEventListener('animationend', ended);
}

/**
 * NavigationPanel -- hover-triggered overlay sidebar showing
 * Workspace and thread hierarchy.
 *
 * The rows themselves live in ./NavigationRows; this file owns the tree's
 * state: expansion, inline rename, drag orchestration, and paging. Motion and
 * drag arrive after first paint through ./navTreeKit.
 *
 * Expansion state lives in ./navExpansionStore (a globalThis-anchored module)
 * so it's shared across every cached panel instance and survives HMR. Keeping
 * it out of this file lets NavigationPanel export only its component, so Fast
 * Refresh hot-swaps cleanly instead of forcing full reloads that could split
 * the module state and make folders appear to auto-collapse on thread switch.
 */
function NavigationPanel({
  isActive = true,
  workspaces,
  workspaceThreads,
  currentWorkspaceId,
  currentThreadId,
  expandWorkspace,
  onNavigateThread,
  hasMore,
  onLoadMore,
  onLoadMoreThreads,
  onReorderWorkspace,
  onPinWorkspace,
  onRenameWorkspace,
  onNewThread,
  onPinThread,
  onArchiveThread,
  onRenameThread,
  onDeleteThread,
  headerActions,
  lead,
  sharedWorkspaces,
}: NavigationPanelProps) {
  const { t } = useTranslation();
  const isMobile = useIsMobile();
  const rootRef = useRef<HTMLDivElement>(null);
  const navTree = useNavTreeKit(rootRef);
  const { TreeRoot } = navTree.kit;
  // Duplicate / move / delete are self-contained (mutations + dialogs) so
  // every host (sidebar tree, mobile drawer) gets the same menu as the
  // gallery card without extra wiring.
  const wsActions = useWorkspaceActions({ currentWorkspaceId });
  // The rows get the handlers without the dialogs node, which is new JSX on
  // every render and would defeat their memo.
  const { openDuplicate, openMove, openDelete } = wsActions;
  const rowActions = useMemo(
    () => ({ openDuplicate, openMove, openDelete }),
    [openDuplicate, openMove, openDelete],
  );
  // Same reasoning for the thread archive confirm: this panel is the one tree
  // both hosts render, so gating here covers the sidebar and the mobile drawer
  // without either wiring a dialog of its own.
  const { requestArchive, dialog: archiveDialog } = useArchiveThreadConfirm();
  const handleArchiveThread = useCallback((wsId: string, threadId: string) => {
    requestArchive(threadId, () => onArchiveThread?.(wsId, threadId));
  }, [requestArchive, onArchiveThread]);
  // The right-click menu's delete and share open one dialog each here, for
  // the same reason.
  const { requestDelete, dialog: deleteDialog } = useThreadDeleteConfirm();
  const handleDeleteThread = useCallback((wsId: string, threadId: string, title: string, kind?: 'groupChat') => {
    requestDelete(threadId, title, async () => { await onDeleteThread?.(wsId, threadId); }, kind);
  }, [requestDelete, onDeleteThread]);
  const [shareTarget, setShareTarget] = useState<ShareThreadTarget | null>(null);
  const handleShareThread = useCallback((wsId: string, threadId: string) => {
    setShareTarget({ workspaceId: wsId, threadId });
  }, []);
  // The same actions for the rows the lead draws (a bot's threads). Pin stays
  // out: it orders a workspace's list, which a bot's list does not follow.
  const leadThreadActions = useMemo<NavThreadActions>(() => ({
    onArchiveThread: onArchiveThread ? handleArchiveThread : undefined,
    onRenameThread,
    onShareThread: handleShareThread,
    onDeleteThread: onDeleteThread ? handleDeleteThread : undefined,
  }), [onArchiveThread, handleArchiveThread, onRenameThread, handleShareThread, onDeleteThread, handleDeleteThread]);
  // A shared workspace's people panel, opened from its row's menu.
  // Closing keeps the workspace, so the dialog leaves with its own content.
  const [people, setPeople] = useState<{ workspaceId: string; open: boolean } | null>(null);
  const openPeople = useCallback((workspaceId: string) => setPeople({ workspaceId, open: true }), []);
  const peopleEntry = sharedWorkspaces?.find((e) => e.workspace.workspace_id === people?.workspaceId);
  // Id of the workspace currently being dragged — drives the DragOverlay chip.
  const [activeDragId, setActiveDragId] = useState<string | null>(null);
  // Subscribe to the shared expansion store (navExpansionStore). One panel mounts
  // per cached ChatView instance; subscribing re-renders this panel whenever any
  // instance toggles a folder, so cached ChatViews never show stale folder state.
  const version = useSyncExternalStore(subscribeNavExpansion, getNavExpansionVersion);
  // Render from a snapshot so memoized rows see changes to the shared Set.
  // eslint-disable-next-line react-hooks/exhaustive-deps -- the version tracks in-place mutations
  const openFolders = useMemo(() => new Set(expandedWorkspaces), [version]);

  // Where the sidebar lists the open thread. Its own record decides, read
  // live or from any list holding its row, and a bot's thread waits for the
  // bots too, to tell the person's own from a colleague's: undefined until
  // both are known. Read as primitives, so a refetch of the thread or the
  // bots does not undo a folder closed since.
  const queryClient = useQueryClient();
  const { data: features, isPending: featuresPending } = useFeatures();
  const botsOn = isFeatureEnabled(features, BOTS_FEATURE);
  const { data: bots, isError: botsFailed } = useBots();
  const { botThreadsIn } = useNavPrefs();
  const hideBotWork = useNavHidesBotWork();
  const openThreadId = currentThreadId && currentThreadId !== '__default__' ? currentThreadId : null;
  const liveThread = useLiveThread(openThreadId);
  const liveRole = liveThread === undefined ? undefined : liveThread.bot_role ?? null;
  const liveBotId = liveThread?.bot_id ?? null;
  // Its row in the open workspace's list, which can land after the record
  // failed: read from the list prop, so its arrival recomputes the place.
  const listedRow = openThreadId && currentWorkspaceId
    ? workspaceThreads[currentWorkspaceId]?.threads?.find((r) => r.thread_id === openThreadId)
    : undefined;
  const listedRole = listedRow ? ((listedRow.bot_role as Thread['bot_role']) ?? null) : undefined;
  const listedBotId = (listedRow?.bot_id as string | null | undefined) ?? null;
  const botIds = bots?.map((bot) => bot.bot_id).join(' ');
  const botIdList = useMemo(() => botIds?.split(' ').filter(Boolean), [botIds]);
  const openPlaces = useMemo<ThreadPlaces | undefined>(() => {
    if (!openThreadId) return ORDINARY_PLACES;
    const thread = liveRole !== undefined
      ? { bot_role: liveRole, bot_id: liveBotId }
      : listedRole !== undefined
        ? { bot_role: listedRole, bot_id: listedBotId }
        : cachedThreadRow(queryClient, (r) => r.thread_id === openThreadId);
    if (thread && !thread.bot_id) return ORDINARY_PLACES;
    // Unread flags are not flags off: a bot's thread opened from a link
    // waits for them too.
    if (featuresPending) return undefined;
    if (!botsOn) return ORDINARY_PLACES;
    if (!thread) return undefined;
    // With the bots unreadable no thread is listed under one, and the
    // workspace lists hold the handed-off ones (navHidesBotWork).
    const ids = botIdList ?? (botsFailed ? [] : undefined);
    return ids && threadPlaces(thread, botThreadsIn, ids);
  }, [featuresPending, botsOn, openThreadId, liveRole, liveBotId, listedRole, listedBotId, queryClient, botIdList, botsFailed, botThreadsIn]);
  const openUnderBot = openPlaces?.underBot;
  const openInWorkspace = openPlaces?.inWorkspace;

  // Open the current thread's workspace before paint. Notify subscribers so
  // the version tracks the folder state across cached panels. A thread the
  // Bots section lists is opened from there, so its workspace stays as it
  // was; one whose place is still unknown waits, so the folder does not open
  // and then turn out to have had no reason to. With the bots unreadable it
  // opens, as it did before there were bots.
  React.useLayoutEffect(() => {
    if (!currentWorkspaceId) return;
    if (openUnderBot ?? !botsFailed) return;
    if (!expandedWorkspaces.has(currentWorkspaceId)) {
      expandedWorkspaces.add(currentWorkspaceId);
      notifyNavExpansion();
    }
    expandWorkspace(currentWorkspaceId);
  }, [currentWorkspaceId, openUnderBot, botsFailed, expandWorkspace]);

  // The workspace lists in hand were read under another filter: the person
  // switched where the bots' threads show, or a bot of theirs is gone and its
  // work is the workspace's again. Drop the pages in hand and read the open
  // folders again. `botFilterMoved` records the filter for every panel, so
  // whichever is visible does this, once.
  React.useEffect(() => {
    if (!isActive || !botFilterMoved(hideBotWork, botIdList)) return;
    resetSharedWorkspaceThreads();
    // Both copies: the one the panel goes back to had no sidebar observer
    // meanwhile, so nothing kept it fresh.
    void queryClient.resetQueries({ predicate: (query) => isWorkspaceThreadsPage(query.queryKey) });
    for (const wsId of expandedWorkspaces) expandWorkspace(wsId);
  }, [isActive, hideBotWork, botIdList, queryClient, expandWorkspace]);

  // Auto-reveal the active thread when it lives beyond the first page. A thread
  // you open can sit inside the collapsed "Show more" tail (it's older than the
  // first page of recents), which would leave it highlighted-but-hidden. Page in
  // successive batches until it surfaces so the open folder always holds the
  // current thread — re-runs as each page lands, walking the tail. Bounded by
  // MAX_REVEAL_PAGES. A thread known archived or deleted is in no page:
  // archiving the open thread drops its row before the navigation off it
  // lands, and a navigation is a transition that each landed page defers
  // again, so paging for it walked the whole tail. Nor is one listed under its
  // bot alone, or one whose place is still unknown.
  const revealAttemptRef = useRef<{ key: string; pages: number }>({ key: '', pages: 0 });
  React.useEffect(() => {
    // Only the visible ChatView's panel pages threads. Up to 5 panels stay
    // mounted under display:none; without this each could fire MAX_REVEAL_PAGES
    // fetches for its own (hidden) current thread.
    if (!isActive) return;
    if (!onLoadMoreThreads || !currentWorkspaceId || !openThreadId) return;
    if (!expandedWorkspaces.has(currentWorkspaceId)) return;
    if (!openInWorkspace) return;
    const listed = workspaces.some((ws) => ws.workspace_id === currentWorkspaceId)
      || !!sharedWorkspaces?.some((e) => e.workspace.workspace_id === currentWorkspaceId);
    if (!listed) return;
    const data = workspaceThreads[currentWorkspaceId];
    if (!data || data.loading) return;
    const loaded = data.threads || [];
    if (loaded.some((thr) => thr.thread_id === openThreadId)) return; // already visible
    if (isThreadRemoved(openThreadId)) return; // archived or deleted: no page holds it
    if (knownGroupChat(queryClient, openThreadId)) return; // a group chat: its own rows show it
    if (!canPage(data)) return; // nothing more to page

    const key = `${currentWorkspaceId}:${openThreadId}`;
    if (revealAttemptRef.current.key !== key) revealAttemptRef.current = { key, pages: 0 };
    if (revealAttemptRef.current.pages >= MAX_REVEAL_PAGES) return; // give up — leave "Show more" for manual paging
    revealAttemptRef.current.pages += 1;
    onLoadMoreThreads(currentWorkspaceId);
  }, [isActive, currentWorkspaceId, openThreadId, openInWorkspace, workspaces, sharedWorkspaces, workspaceThreads, onLoadMoreThreads, queryClient]);

  // "Show in workspace" from a bot's thread: the store has opened the folder;
  // the visible panel reads its threads, pages until the thread is among
  // them as the auto-reveal above does, then scrolls to its row and marks it.
  // A workspace past the ones the tree shows brings the rest in, as "Load
  // all" does. A thread the list leaves out (one listed under its bot alone),
  // or one past the paging bound, shows its workspace's row instead.
  const revealRequest = useRevealRequest();
  const requestAttemptRef = useRef({ seq: 0, pages: 0, loadedAll: false });
  React.useEffect(() => {
    if (!isActive || !revealRequest) return;
    const { wsId, threadId, seq } = revealRequest;
    if (requestAttemptRef.current.seq !== seq) {
      requestAttemptRef.current = { seq, pages: 0, loadedAll: false };
      expandWorkspace(wsId);
    }
    const attempt = requestAttemptRef.current;
    const own = workspaces.some((ws) => ws.workspace_id === wsId);
    const inTree = own || !!sharedWorkspaces?.some((e) => e.workspace.workspace_id === wsId);
    if (!inTree) {
      if (hasMore && onLoadMore && !attempt.loadedAll) {
        attempt.loadedAll = true;
        onLoadMore();
      }
      return; // waits for the workspace to join the tree
    }
    const section = own ? 'workspaces' : 'shared';
    if (startReveal(seq)) setSectionFolded(section, false);
    const show = (selector: string) => {
      finishReveal(seq);
      if (getNavPrefs().foldedSections.includes(section)) return;
      const list = rootRef.current?.querySelector<HTMLElement>(NAV_SCROLLER);
      let flashed: Element | null = null;
      if (list) travelTo(list, () => {
        const row = list.querySelector(`[data-ws-id="${wsId}"]`)?.querySelector(selector)?.closest('.nav-panel-row');
        if (!row) return null;
        // Marked again if the kit's swap remounts it on the way.
        if (row !== flashed) flashRow(row);
        flashed = row;
        return rowOffset(row, list);
      });
    };
    const cached = cachedThreadRow(queryClient, (r) => r.thread_id === threadId);
    if (cached && !threadPlaces(cached, botThreadsIn, botIdList ?? []).inWorkspace) {
      return show('[data-nav-key="header"]');
    }
    const data = workspaceThreads[wsId];
    if (!data || data.loading) return;
    if ((data.threads || []).some((thr) => thr.thread_id === threadId)) {
      return show(`[data-nav-key="thread:${threadId}:title"]`);
    }
    if (!canPage(data) || !onLoadMoreThreads || attempt.pages >= MAX_REVEAL_PAGES) {
      return show('[data-nav-key="header"]');
    }
    attempt.pages += 1;
    onLoadMoreThreads(wsId);
  }, [isActive, revealRequest, workspaces, sharedWorkspaces, hasMore, onLoadMore, workspaceThreads, queryClient, botThreadsIn, botIdList, expandWorkspace, onLoadMoreThreads]);

  const toggleWorkspace = useCallback((wsId: string) => {
    // Capture pre-toggle state: only an *expand* should lazy-load threads.
    const wasExpanded = expandedWorkspaces.has(wsId);
    // Routed through the store so every collapse is traceable in one place.
    toggleWorkspaceExpansion(wsId);
    // Lazy-load threads only when opening. expandWorkspace is a no-op when data
    // is already cached, but the shared store is capped and can evict a list, so
    // calling it on a collapse would fire a needless re-fetch.
    if (!wasExpanded) expandWorkspace(wsId);
  }, [expandWorkspace]);

  // Inline workspace rename — the name span becomes a text input while editing.
  // Refs shadow the editing state so the blur/Enter commit reads fresh values and
  // stays idempotent: Enter clears the id, the trailing blur then no-ops.
  const [renamingWsId, setRenamingWsId] = useState<string | null>(null);
  const [renameValue, setRenameValue] = useState('');
  const renamingWsIdRef = useRef<string | null>(null);
  const renameValueRef = useRef('');
  const renameOriginalRef = useRef('');
  const renameInputRef = useRef<HTMLInputElement>(null);

  const startRename = useCallback((wsId: string, currentName: string) => {
    renamingWsIdRef.current = wsId;
    renameOriginalRef.current = currentName;
    renameValueRef.current = currentName;
    setRenameValue(currentName);
    setRenamingWsId(wsId);
  }, []);

  const handleRenameChange = useCallback((value: string) => {
    renameValueRef.current = value;
    setRenameValue(value);
  }, []);

  const cancelRename = useCallback(() => {
    renamingWsIdRef.current = null;
    setRenamingWsId(null);
  }, []);

  const commitRename = useCallback(() => {
    const wsId = renamingWsIdRef.current;
    if (!wsId) return; // already committed — the trailing blur after Enter is a no-op
    renamingWsIdRef.current = null;
    setRenamingWsId(null);
    const name = renameValueRef.current.trim();
    if (name && name !== renameOriginalRef.current) onRenameWorkspace?.(wsId, name);
  }, [onRenameWorkspace]);

  // Two stable bundles instead of a per-row object: only the row whose id is
  // being renamed gets the active one, so the other rows' props stay
  // identity-stable across a rename.
  const inactiveRename = useMemo(() => ({
    active: false,
    value: '',
    inputRef: renameInputRef,
    onChange: handleRenameChange,
    onCommit: commitRename,
    onCancel: cancelRename,
    onStart: startRename,
    enabled: !!onRenameWorkspace,
  }), [handleRenameChange, commitRename, cancelRename, startRename, onRenameWorkspace]);

  const activeRename = useMemo(
    () => ({ ...inactiveRename, active: true, value: renameValue }),
    [inactiveRename, renameValue],
  );

  // Focus + select the rename input once it mounts. rAF defers past Radix's
  // focus-restore-to-trigger when the rename is launched from the options menu.
  React.useEffect(() => {
    if (!renamingWsId) return;
    const raf = requestAnimationFrame(() => {
      renameInputRef.current?.focus();
      renameInputRef.current?.select();
    });
    return () => cancelAnimationFrame(raf);
  }, [renamingWsId]);

  // Vertical extent of the lifted workspace's own pin block, measured at drag
  // start. The chip is clamped inside it so the GESTURE can't cross the pin
  // boundary — droppable gating already keeps the row previews honest, but an
  // unclamped chip floating over the other block still reads as a legal drop.
  // Rows above the lifted one never move mid-drag, so the boundary edge stays
  // exact even though the lifted section collapses after this measurement.
  const dragBlockBoundsRef = useRef<{ top: number; bottom: number } | null>(null);

  const handleWorkspaceDragStart = useCallback((event: DragStartEvent) => {
    const id = String(event.active.id);
    setActiveDragId(id);
    const active = workspaces.find((ws) => ws.workspace_id === id);
    if (!active) {
      dragBlockBoundsRef.current = null;
      return;
    }
    const activePinned = isEffectivelyPinned(active);
    const rects = workspaces
      .filter((ws) => isEffectivelyPinned(ws) === activePinned)
      .map((ws) => document.querySelector(`[data-ws-id="${ws.workspace_id}"]`)?.getBoundingClientRect())
      .filter((r): r is DOMRect => !!r);
    dragBlockBoundsRef.current = rects.length
      ? { top: Math.min(...rects.map((r) => r.top)), bottom: Math.max(...rects.map((r) => r.bottom)) }
      : null;
  }, [workspaces]);

  const clampChipToBlock = useCallback<Modifier>(({ transform, draggingNodeRect }) => {
    const bounds = dragBlockBoundsRef.current;
    if (!bounds || !draggingNodeRect) return transform;
    // The chip renders as a single header row even when the lifted section
    // had threads expanded — clamp that row height, not the section's.
    const chipHeight = Math.min(draggingNodeRect.height, 40);
    const minY = bounds.top - draggingNodeRect.top;
    const maxY = bounds.bottom - chipHeight - draggingNodeRect.top;
    if (maxY < minY) return transform;
    return { ...transform, y: Math.max(minY, Math.min(transform.y, maxY)) };
  }, []);

  const handleWorkspaceDragEnd = useCallback((event: DragEndEvent) => {
    setActiveDragId(null);
    dragBlockBoundsRef.current = null;
    const { active, over } = event;
    if (!over || active.id === over.id) return;
    onReorderWorkspace?.(String(active.id), String(over.id));
  }, [onReorderWorkspace]);

  const handleWorkspaceDragCancel = useCallback(() => {
    setActiveDragId(null);
    dragBlockBoundsRef.current = null;
  }, []);

  const activeDragWs = activeDragId ? workspaces.find((ws) => ws.workspace_id === activeDragId) : null;
  // Identity matters here: a fresh id array is a new sortable context value,
  // and every row's useSortable re-renders on it, memo or not.
  const sortableIds = useMemo(() => workspaces.map((ws) => ws.workspace_id), [workspaces]);
  // Load all leaves the moment it is pressed, and the workspaces it lists may
  // still be on their way, so focus lands as soon as the row goes: on the
  // first workspace it revealed, or on the last one, which any that arrive
  // later follow.
  const pressLoadAll = useLoadMoreFocus(sortableIds, !!hasMore, (list, id) =>
    list.querySelector(id ? `[data-ws-id="${id}"]` : '[data-nav-key="load-all"]'));

  // One workspace section, the person's own or a shared one: a shared row is
  // never dragged and offers no pin, and decides the rest itself.
  const renderSection = (ws: NavWorkspace, dragDisabled: DragGate, shared?: SharedNavRow) => {
    const wsId = ws.workspace_id;
    return (
      <WorkspaceTreeRow
        key={wsId}
        ws={ws}
        isExpanded={openFolders.has(wsId)}
        isCurrent={wsId === currentWorkspaceId}
        isMobile={isMobile}
        dragDisabled={dragDisabled}
        threadsData={workspaceThreads[wsId]}
        currentThreadId={currentThreadId}
        wsActions={rowActions}
        rename={renamingWsId === wsId ? activeRename : inactiveRename}
        onToggleWorkspace={toggleWorkspace}
        onNavigateThread={onNavigateThread}
        onLoadMoreThreads={onLoadMoreThreads}
        onPinWorkspace={shared ? undefined : onPinWorkspace}
        onNewThread={onNewThread}
        onPinThread={onPinThread}
        onArchiveThread={onArchiveThread ? handleArchiveThread : undefined}
        onRenameThread={onRenameThread}
        onShareThread={handleShareThread}
        onDeleteThread={onDeleteThread ? handleDeleteThread : undefined}
        shared={shared}
      />
    );
  };

  return (
    <div
      ref={rootRef}
      className="nav-panel h-full flex flex-col"
    >
      {headerActions && (
        <div className="nav-panel-header">
          {headerActions}
        </div>
      )}
      {/* No scrollbar: the app's styled one is a classic bar that takes its lane
          out of the rows, narrowing every title the moment a section expands
          past the panel. The row cut off at the bottom says there is more. */}
      <div className="nav-panel-scroll flex-1 overflow-y-auto scrollbar-none">
        <div className="py-2">
          <NavTreeContext value={navTree}>
          {/* A sticky header is held within its parent: this one ends where
              the shared group begins, whose header then takes the top. */}
          <div>
          <NavThreadActionsContext value={leadThreadActions}>{lead}</NavThreadActionsContext>
          <NavSectionFold section="workspaces">
          <TreeRoot
            ids={sortableIds}
            onDragStart={handleWorkspaceDragStart}
            onDragEnd={handleWorkspaceDragEnd}
            onDragCancel={handleWorkspaceDragCancel}
            clampOverlay={clampChipToBlock}
            overlay={activeDragWs ? (
              <WorkspaceDragChip ws={activeDragWs} expanded={openFolders.has(activeDragWs.workspace_id)} />
            ) : null}
          >
          {workspaces.map((ws) => {
            const wsId = ws.workspace_id;
            // While a drag is live, rows across the pin boundary from the
            // lifted workspace (Home counts as pinned) stop being drop
            // targets, so the preview can never show an arrangement the drop
            // handler refuses — releasing there used to silently snap back.
            const crossBlock = !!activeDragWs && activeDragId !== wsId &&
              isEffectivelyPinned(ws) !== isEffectivelyPinned(activeDragWs);
            const dragDisabled = isMobile || !onReorderWorkspace
              ? true
              : crossBlock
                ? { draggable: false, droppable: true }
                : false;
            return renderSection(ws, dragDisabled);
          })}
          {hasMore && (
            <button
              type="button"
              data-nav-key="load-all"
              className="nav-panel-row"
              style={{ paddingLeft: 10, justifyContent: 'center' }}
              onClick={(e) => {
                pressLoadAll(e.currentTarget.parentElement);
                onLoadMore?.();
              }}
            >
              <ChevronsDown className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
              <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                {t('nav.loadAll')}
              </span>
            </button>
          )}
          </TreeRoot>
          </NavSectionFold>
          </div>
          {/* Outside the drag's root: a shared row is never dragged. */}
          {!!sharedWorkspaces?.length && (
            <SharedGroup entries={sharedWorkspaces} onOpenPeople={openPeople} renderSection={renderSection} />
          )}
          </NavTreeContext>
        </div>
      </div>
      {wsActions.dialogs}
      {archiveDialog}
      {deleteDialog}
      <MountOnceOpen open={!!shareTarget}>
        <ShareThreadDialog target={shareTarget} onClose={() => setShareTarget(null)} />
      </MountOnceOpen>
      {peopleEntry && (
        <Suspense fallback={null}>
          <MembersDialog
            workspaceId={peopleEntry.workspace.workspace_id}
            workspaceName={peopleEntry.workspace.name}
            open={!!people?.open}
            onClose={() => setPeople((p) => p && { ...p, open: false })}
          />
        </Suspense>
      )}
    </div>
  );
}

// Memoized: the desktop AppSidebar re-renders on route/theme/nav-data changes
// far more often than this tree's own inputs change, and every prop it passes
// is identity-stable between genuine updates.
export default React.memo(NavigationPanel);
