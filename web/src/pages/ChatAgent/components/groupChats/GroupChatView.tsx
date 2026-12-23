/**
 * A group chat: a shared workspace's members writing to each other, and the
 * bots they call answering. No agent runs here, so the screen has none of a
 * thread's turn controls: no model, commands, stop or share.
 * Its messages are drawn as a shared thread draws a member's and a bot's,
 * grouped by time as a bot's chat is, and runs of one sender's messages
 * share one picture and name. A message can be quoted in a reply.
 *
 * The workspace's panel opens beside it as it does beside a thread, mounted
 * as the workspace's page mounts it (no thread of its own). A message's
 * comments open there in the message's tab, and a post's file in a tab of its
 * own (`groupChatPanel`); the chat keeps `CHAT_MIN_PX` beside it, and with no
 * room for both the panel covers it.
 */
import { Suspense, useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import { useLocation } from 'react-router';
import { useTranslation } from 'react-i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { ArrowLeft, MoreHorizontal, PanelRight, Pencil, Archive, Trash2, Users } from 'lucide-react';
import { usePageTabLeaveGuard } from '@/components/PageTabs/usePageTabLeaveGuard';
import { usePageTabTitle } from '@/components/PageTabs/usePageTabTitle';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { ChatBotsButton } from '@/components/sharedWorkspaces/BotsPanelButton';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { useWorkspace } from '@/hooks/useWorkspace';
import { withCopy } from '@/i18n';
import { preloadableLazy } from '@/lib/lazyWithMotion';
import { clampPanelWidth } from '@/lib/panelUtils';
import { readDriveLocation } from '@/lib/driveLinks';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useSharedEntry } from '@/hooks/useSharedWorkspaces';
import { useLocale } from '@/hooks/useLocale';
import { useUser } from '@/hooks/useUser';
import { draftKeys, type DraftPostQuote } from '@/lib/composerDrafts';
import { isPageWatched, subscribePageWatched } from '@/lib/threadLifecycle/seen';
import { dropUnseenComments, postsKey, type PostsWindow } from '@/lib/threadPosts';
import { cn } from '@/lib/utils';
import type { ThreadPost, ThreadPostFile, ThreadPostFileOn } from '@/types/bots';
import { RouteLeaveGuardContext } from '../../contexts/RouteLeaveGuardContext';
import { useComputer } from '../../hooks/useComputers';
import { useSharedThreadView } from '../../hooks/useSharedThreadView';
import { awayMachineOf, awayRetryMessage } from '../../utils/computerAway';
import { threadDetailQuery } from '../../utils/threadQueries';
import { PanelLoadingStrip } from '../filePanel/PanelLoadingStrip';
import { handOffToggleFocus } from '../filePanel/panelToggleFocus';
import { panelWidthKind } from '../filePanel/panelWidths';
import { SidePanelColumn } from '../filePanel/SidePanelColumn';
import type { TabKindName, UnsequencedTarget } from '../filePanel/types';
import { DEFAULT_PANEL_WIDTH } from '../filePanel/detailWidth';
import { useSidePanelWidth, type FitPanelWidth } from '../filePanel/useSidePanel';
import { useThreadRowActions } from '../useThreadRowActions';
import { useWorkspacePanel } from '../filePanel/useWorkspacePanel';
import { useDeepLink, useFileDeepLink } from '../chatView/useFileDeepLink';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { ChatBotsContext } from '../threadPosts/chatBots';
import { PostFileOpenContext } from '../threadPosts/postFileOpen';
import { workspaceFileStore } from './spotStores';
import { CommentAtWork } from '../threadPosts/BotRow';
import { ThreadPostRow } from '../threadPosts/ThreadPostRow';
import type { GroupChatComposerHandle } from './GroupChatComposer';
import { CommentsLine, NewCommentsPill } from './GroupChatComments';
import { GroupChatPanelContext, type GroupChatPanelHost } from './groupChatPanel';
import { readGroupChat } from './groupChatRead';
import { useArrival } from '../../hooks/useArrival';
import { readPostFind } from '../../utils/findRoute';
import { quoteOf } from './quotedName';
import { PostsPane } from './PostsPane';
import { useGroupChatBots } from './useGroupChatBots';
import { postLine } from './postLine';
import { usePostSender } from './postSend';
import { useGroupChatPosts } from './useGroupChatPosts';

// Preloadable, as a thread's: a lazy panel suspends on its first render even with its code in.
// `mcp` and `plugins` are spare where a pack's code already loaded them, and needed where none did.
const FilePanel = preloadableLazy(withCopy(() => import('../FilePanel'), ['mcp', 'plugins', 'publish', 'vault', ...__PACK_COPY_FILE_PANEL__]));
const loadFilePanel = FilePanel.preload;

const NO_POSTS: never[] = [];
/** The chat keeps at least this beside the open panel; with no room for
 *  that and the panel's least, the panel covers it. */
const CHAT_MIN_PX = 520;
const PANEL_MIN_PX = 380;
const DIVIDER_PX = 4;
/** A message's tab reads as a column; a file takes a page's width. */
const POST_PANEL_PX = 520;
type PanelWidth = 'post' | 'document';
const widthOf = (kind: TabKindName | null): PanelWidth => (panelWidthKind(kind) === 'detail' ? 'post' : 'document');

/** A width beside the chat: the panel's usual clamp, and never so wide the chat has under its least. */
const fitBesideChat: FitPanelWidth = (desired, containerWidth) =>
  Math.min(clampPanelWidth(desired, containerWidth), Math.max(PANEL_MIN_PX, containerWidth - CHAT_MIN_PX - DIVIDER_PX));

/** Who wrote a post, as a tab names it. */
const authorName = (post: Pick<ThreadPost, 'author'>): string | null =>
  (post.author.kind === 'bot' ? post.author.bot_name ?? null : post.author.name);

export interface GroupChatViewProps {
  workspaceId: string;
  threadId: string;
  workspaceName?: string;
  /** The view on screen; a cached one is kept mounted out of sight. */
  isActive: boolean;
  /** Leaves for the workspace's page. */
  onBack: () => void;
}

export default function GroupChatView({ workspaceId, threadId, workspaceName, isActive, onBack }: GroupChatViewProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const isMobile = useIsMobile();
  const queryClient = useQueryClient();
  const { user } = useUser();
  const { data: detail } = useQuery({ ...threadDetailQuery(threadId), enabled: false });
  const title = detail?.title || t('bots:groupChat.untitled');
  const sharedEntry = useSharedEntry(workspaceId);
  const place = workspaceName || sharedEntry?.workspace.name || t('thread.workspace');
  usePageTabTitle(isActive ? title : null);

  const { view: sharedView } = useSharedThreadView(workspaceId, NO_POSTS, false, null);
  const me = useMemo(() => (user ? { user_id: user.user_id, name: user.name ?? null } : null), [user]);
  const meId = me?.user_id ?? null;
  const sender = usePostSender({ threadId, workspaceId, me });
  const posts = useGroupChatPosts({ threadId, sender });
  const bots = useGroupChatBots({ workspaceId, threadId, posts: posts.posts, people: sharedView });

  const composerRef = useRef<GroupChatComposerHandle>(null);
  // On a desktop the composer takes focus as the chat opens; a phone's
  // keyboard waits to be asked for.
  useEffect(() => {
    if (isActive && !isMobile) composerRef.current?.focus();
  }, [isActive, isMobile]);

  const { data: workspace } = useWorkspace(workspaceId);
  const { data: computer } = useComputer(workspace?.computer_id ?? null);
  const machine = useMemo(() => awayMachineOf(computer), [computer]);
  const describeAway = useCallback((err: unknown) => awayRetryMessage(err, t, machine), [t, machine]);

  const [panelOpen, setPanelOpen] = useState(false);
  const [activeKind, setActiveKind] = useState<TabKindName | null>(null);
  const {
    width: panelWidth, setWidth: setPanelWidth, dragging, containerRef: rootRef, containerWidth, fitWidth, onDividerMouseDown,
  } = useSidePanelWidth(DEFAULT_PANEL_WIDTH, { fit: fitBesideChat, track: true });
  const cover = isMobile || (containerWidth > 0 && containerWidth < CHAT_MIN_PX + PANEL_MIN_PX + DIVIDER_PX);
  const [expanded, setExpanded] = useState(false);
  if (expanded && (!panelOpen || cover)) setExpanded(false);
  // A drag sets the width for what it was dragged over, a message or a
  // file, for as long as the chat stays open.
  const keptWidths = useRef<Record<PanelWidth, number>>({ post: POST_PANEL_PX, document: DEFAULT_PANEL_WIDTH });
  const shownWidth = widthOf(activeKind);
  useEffect(() => {
    if (dragging) keptWidths.current[shownWidth] = panelWidth;
  }, [dragging, panelWidth, shownWidth]);
  useEffect(() => {
    if (panelOpen) setPanelWidth(fitWidth(keptWidths.current[shownWidth]));
  }, [shownWidth, containerWidth, panelOpen, fitWidth, setPanelWidth]);
  const openPanel = useCallback((kind: TabKindName | null) => {
    if (!panelOpen) setPanelWidth(fitWidth(keptWidths.current[widthOf(kind)]));
    setPanelOpen(true);
  }, [panelOpen, fitWidth, setPanelWidth]);
  // The workspace's panel, as the workspace's page holds it; every ask opens it.
  const onLand = useCallback((target: UnsequencedTarget) => openPanel(target.kind), [openPanel]);
  const panel = useWorkspacePanel({ workspaceId, workspaceName: place, isHome: false, onLand });
  const { leaveFiles, openInPanel, handleOpenFile } = panel;
  // The panel's links in the address (one picked in search), as a thread's view reads them.
  useFileDeepLink(isActive, workspaceId, handleOpenFile);
  useDeepLink('drive', isActive, useCallback((place: string) => {
    openInPanel({ kind: 'drive', loc: readDriveLocation(new URLSearchParams(place)) });
  }, [openInPanel]));
  const { setOverride: setPanelOverride, refresh: refreshPanelFiles, shownWorkspaceId } = panel.files;
  usePageTabLeaveGuard(isActive ? leaveFiles : null);
  const togglePanel = useCallback(() => {
    if (panelOpen) {
      // Closing unmounts the panel and the drafts it holds, so it asks as the
      // panel's own close does.
      leaveFiles(() => setPanelOpen(false));
      return;
    }
    setPanelOverride(null);
    openPanel(null);
  }, [panelOpen, leaveFiles, setPanelOverride, openPanel]);
  const leave = useCallback(() => leaveFiles(onBack), [leaveFiles, onBack]);

  // A message's comments open in its tab, the box taking focus with any
  // words to quote; focus goes back to what opened them, or else to their
  // message, as the tab is left.
  const returnTo = useRef<{ postId: string; from: HTMLElement | null } | null>(null);
  const openPost = useCallback((post: ThreadPost, quote: DraftPostQuote | null, from: HTMLElement | null) => {
    returnTo.current = { postId: post.post_id, from };
    openInPanel({
      kind: 'post',
      threadId,
      postId: post.post_id,
      byName: authorName(post),
      mine: post.author.kind === 'member' && post.author.user_id === meId,
      quote,
    });
  }, [openInPanel, threadId, meId]);
  // A file opened at a spot: its tab takes the spot once it is up.
  const openPostFile = useCallback((post: ThreadPostFileOn, file: ThreadPostFile, options?: { spot?: string }) => {
    openInPanel({
      kind: 'postFile',
      threadId,
      postId: post.post_id,
      messageId: post.parent_id ?? post.post_id,
      file,
      byName: authorName(post),
      mine: post.author.kind === 'member' && post.author.user_id === meId,
      at: post.created_at,
      comment: !!post.parent_id,
      ...(options?.spot ? { spot: options.spot } : {}),
    });
  }, [openInPanel, threadId, meId]);
  // A message's comments: its tab, or for one about a place in a file the
  // file, at that place's comments.
  const openComments = useCallback((post: ThreadPost, words: string | null, from: HTMLElement | null) => {
    const spot = post.spot;
    if (spot?.file && spot.file_on) openPostFile(spot.file_on, spot.file, { spot: post.post_id });
    else openPost(post, words ? quoteOf(post, words) : null, from);
  }, [openPost, openPostFile]);
  // A comment on one of the workspace's files becomes a message with a copy of it.
  const fileCommentStore = useMemo(() => workspaceFileStore(threadId), [threadId]);
  const [showing, setShowing] = useState<readonly string[]>([]);
  const host = useMemo<GroupChatPanelHost>(() => ({
    threadId,
    workspaceId,
    me,
    bots: bots.mentionBots,
    sender,
    overlay: cover,
    active: isActive,
    onShowing: setShowing,
    leavePost: (postId, closeTab, onlyTab) => {
      if (onlyTab) leaveFiles(() => setPanelOpen(false));
      else closeTab();
      const was = returnTo.current?.postId === postId ? returnTo.current : null;
      requestAnimationFrame(() => {
        const back = was?.from?.isConnected ? was.from
          : rootRef.current?.querySelector<HTMLElement>(`[data-post-id="${CSS.escape(postId)}"]`)?.closest<HTMLElement>('[data-post-row]');
        back?.focus({ preventScroll: true });
      });
    },
    openMessage: (postId) => {
      const post = queryClient.getQueryData<PostsWindow>(postsKey(threadId, null))?.posts.find((p) => p.post_id === postId);
      if (post) openPost(post, null, null);
      else openInPanel({ kind: 'post', threadId, postId, byName: null, mine: false });
    },
    openPostFile,
    openWorkspaceFile: (path) => openInPanel({ kind: 'file', path, pin: true }),
    refreshFiles: refreshPanelFiles,
    describeAway,
  }), [
    threadId, workspaceId, me, bots.mentionBots, sender, cover, isActive, leaveFiles, rootRef,
    queryClient, openPost, openInPanel, openPostFile, refreshPanelFiles, describeAway,
  ]);

  // An address naming a comment (a search's hit) opens its message's tab,
  // where the comments go to it (PostsPane). A message's own is in the chat,
  // so a panel lying over it gives way.
  const { search } = useLocation();
  useArrival(isActive && !posts.isPending, () => {
    const asked = readPostFind(search);
    if (!asked) return;
    if (asked.commentId) host.openMessage(asked.postId);
    else if (panelOpen && cover) leaveFiles(() => setPanelOpen(false));
    else setExpanded(false);
  });

  // Comments by others nobody here has opened, but those open now.
  const watched = useSyncExternalStore(subscribePageWatched, isPageWatched);
  const unseen = useMemo(() => posts.unseenComments.filter((u) => !showing.includes(u.post_id)), [posts.unseenComments, showing]);
  const unseenCount = unseen.reduce((n, u) => n + u.count, 0);
  useEffect(() => {
    if (!isActive || !watched) return;
    for (const u of posts.unseenComments) if (showing.includes(u.post_id)) dropUnseenComments(queryClient, threadId, u.post_id);
  }, [showing, isActive, watched, posts.unseenComments, queryClient, threadId]);
  const openOldestUnseen = (from: HTMLElement | null) => {
    const oldest = unseen[0];
    if (!oldest) return;
    const post = posts.posts.find((p) => p.post_id === oldest.post_id);
    if (post) {
      openComments(post, null, from);
      return;
    }
    // A message older than the pages read: its tab reads it with its comments.
    returnTo.current = { postId: oldest.post_id, from };
    openInPanel({ kind: 'post', threadId, postId: oldest.post_id, byName: null, mine: false });
  };

  // Read while on screen to someone: as it opens, and as each message or
  // comment comes. Up to the newest of either the chat knows of.
  const newest = (() => {
    let best: { post_id: string; seq?: number } | null = null;
    const seqOf = (p: { seq?: number }) => p.seq ?? -1;
    for (const p of posts.posts) {
      if (p.pending) continue;
      if (!best || seqOf(p) >= seqOf(best)) best = p;
      const c = p.comments;
      if (c && c.last_seq > seqOf(best)) best = { post_id: c.last_post_id, seq: c.last_seq };
    }
    const lc = posts.latestComment;
    if (lc && (!best || lc.seq > seqOf(best))) best = lc;
    const row = detail?.latest_run_id && typeof detail.latest_run_seq === 'number' ? { post_id: detail.latest_run_id, seq: detail.latest_run_seq } : null;
    if (row && best && typeof best.seq === 'number' && row.seq > best.seq) best = row;
    return best;
  })();
  const readRef = useRef<string | null>(null);
  useEffect(() => {
    if (!isActive || !watched || !newest || readRef.current === newest.post_id) return;
    readRef.current = newest.post_id;
    readGroupChat(queryClient, threadId, newest);
  }, [isActive, watched, newest, queryClient, threadId]);

  // Said to a screen reader as it arrives: another person's message or a bot's.
  const last = posts.posts[posts.posts.length - 1];
  const heard = last && !last.pending && !(last.author.kind === 'member' && last.author.user_id === meId) ? last : null;
  const announcement = heard
    ? `${heard.author.kind === 'bot' ? heard.author.bot_name ?? t('bots:threadPost.aBot') : heard.author.name ?? t('sharedWorkspace.someone')}: ${postLine(heard, t, locale).slice(0, 280)}`
    : '';
  const announced = useAnnounced(heard?.key ?? null, announcement, !posts.isPending);

  const actions = useThreadRowActions(workspaceId, { kind: 'groupChat', onGone: leave });
  const chat = detail ? { thread_id: threadId, title: detail.title, shared: detail.shared } : null;

  return (
    <RouteLeaveGuardContext value={leaveFiles}>
    <SharedThreadContext value={sharedView}>
      <ChatBotsContext value={bots.directory}>
      <PostFileOpenContext value={openPostFile}>
        <div ref={rootRef} className="relative flex h-full min-h-0" data-group-chat="">
          <div className="flex min-h-0 min-w-0 flex-1 flex-col" inert={panelOpen && cover}>
            <header
              data-chrome="drag"
              className="flex min-w-0 shrink-0 items-center justify-between gap-2 border-b px-4 py-2"
              style={{ borderColor: 'var(--color-border-muted)' }}
            >
              <div className="flex min-w-0 items-center gap-2 md:gap-3">
                <SidebarReveal titlebar />
                <button
                  type="button"
                  onClick={leave}
                  className="tap-target shrink-0 rounded-md p-2 transition-colors hover:bg-(--color-border-muted)"
                  style={{ color: 'var(--color-text-primary)' }}
                  title={t('workspaces:workspace.backToThreads')}
                  aria-label={t('workspaces:workspace.backToThreads')}
                >
                  <ArrowLeft className="h-5 w-5" />
                </button>
                <Users className="h-4 w-4 shrink-0" style={{ color: 'var(--color-icon-muted)' }} aria-hidden />
                <div className={cn('flex min-w-0', isMobile ? 'flex-col' : 'items-baseline gap-3')}>
                  <h1
                    className="title-font min-w-0 truncate text-[length:var(--cs-text-heading,1rem)] font-semibold leading-6 tracking-[var(--cs-title-track,-0.01em)]"
                    style={{ color: 'var(--color-text-primary)' }}
                    title={title}
                  >
                    {title}
                  </h1>
                  <span className="min-w-0 truncate text-xs md:text-sm" style={{ color: 'var(--color-text-tertiary)' }} title={place}>
                    {place}
                  </span>
                </div>
              </div>
              <div className="flex shrink-0 items-center gap-1">
                <ChatBotsButton workspaceId={workspaceId} threadId={threadId} />
                {chat && (
                  <DropdownMenu modal={false}>
                    <DropdownMenuTrigger asChild>
                      <button
                        type="button"
                        className="tap-target rounded-md p-2 transition-colors hover:bg-(--color-border-muted) data-[state=open]:bg-(--color-border-muted)"
                        style={{ color: 'var(--color-text-primary)' }}
                        title={t('bots:groupChat.menu')}
                        aria-label={t('bots:groupChat.menu')}
                      >
                        <MoreHorizontal className="h-5 w-5 md:h-4 md:w-4" />
                      </button>
                    </DropdownMenuTrigger>
                    <DropdownMenuContent align="end" sideOffset={4}>
                      <DropdownMenuItem onSelect={() => actions.rename(chat)}>
                        <Pencil className="h-4 w-4" />
                        {t('bots:groupChat.rename')}
                      </DropdownMenuItem>
                      <DropdownMenuItem onSelect={() => actions.archive(chat)}>
                        <Archive className="h-4 w-4" />
                        {t('nav.archiveThread')}
                      </DropdownMenuItem>
                      {actions.canDelete(chat) && (
                        <>
                          <DropdownMenuSeparator />
                          <DropdownMenuItem variant="destructive" onSelect={() => actions.remove(chat)}>
                            <Trash2 className="h-4 w-4" />
                            {t('common.delete')}
                          </DropdownMenuItem>
                        </>
                      )}
                    </DropdownMenuContent>
                  </DropdownMenu>
                )}
                {/* On desktop the open panel carries this toggle in the same
                    corner, as a thread's does. */}
                {(isMobile || !panelOpen) && (
                  <button
                    type="button"
                    data-panel-toggle="header"
                    onClick={(event) => { togglePanel(); if (!isMobile) handOffToggleFocus(event, 'panel'); }}
                    onPointerEnter={() => { void loadFilePanel(); }}
                    onFocus={() => { void loadFilePanel(); }}
                    aria-pressed={panelOpen}
                    className="tap-target rounded-md p-2 transition-colors hover:bg-(--color-border-muted) md:-mr-2 md:rounded-[4px] md:p-1.5"
                    style={{ color: 'var(--color-text-primary)' }}
                    title={t('chatView:chat.workspaceFiles')}
                    aria-label={t('chatView:chat.workspaceFiles')}
                  >
                    <PanelRight className="size-5 md:size-4" />
                  </button>
                )}
              </div>
            </header>

            <PostsPane
              kind="chat"
              place={posts}
              meId={meId}
              active={isActive}
              label={t('bots:groupChat.messagesLabel', { name: title })}
              empty={(
                <p className="m-auto max-w-sm text-center text-sm" style={{ color: 'var(--color-text-tertiary)' }} data-testid="group-chat-empty">
                  {bots.canCall ? t('bots:groupChat.emptyBots') : t('bots:groupChat.empty')}
                </p>
              )}
              overlay={<NewCommentsPill count={unseenCount} onOpen={() => openOldestUnseen(document.activeElement instanceof HTMLElement ? document.activeElement : null)} />}
              renderPost={(post, ctx) => (
                <ThreadPostRow
                  post={post}
                  pending={post.pending}
                  awaiting={ctx.awaiting}
                  continues={ctx.continues}
                  onOpenQuote={ctx.onOpenQuote}
                  onOpenSpot={post.pending ? undefined : () => openComments(post, null, null)}
                  localFiles={post.localFiles}
                  footer={post.comments?.count || posts.calls.under(post.post_id).length ? (
                    <div className="flex max-w-full min-w-0 flex-col items-start gap-1">
                      {!!post.comments?.count && <CommentsLine comments={post.comments} onOpen={(from) => openComments(post, null, from)} />}
                      {posts.calls.under(post.post_id).map((call) => (
                        <CommentAtWork key={call.bot.bot_id} call={call} onOpen={(from) => openComments(post, null, from)} />
                      ))}
                    </div>
                  ) : null}
                />
              )}
              onComment={openComments}
              composerRef={composerRef}
              draftKey={draftKeys.thread(threadId)}
              bots={bots.mentionBots}
              onSend={posts.send}
              disabled={!me}
              contentClassName="mx-auto max-w-[50rem] px-3 md:px-4"
            />
            <div aria-live="polite" className="sr-only" data-testid="group-chat-announce">{announced}</div>
          </div>
          <SidePanelColumn
            open={panelOpen}
            width={panelWidth}
            dragging={dragging}
            cover={cover}
            expanded={expanded}
            onDividerMouseDown={onDividerMouseDown}
          >
            <Suspense fallback={<PanelLoadingStrip onClose={() => setPanelOpen(false)} />}>
              <GroupChatPanelContext value={host}>
                {panel.scope(
                  <FilePanel
                    {...panel.props}
                    chatKey={threadId}
                    isActive={isActive}
                    onClose={() => setPanelOpen(false)}
                    expanded={expanded}
                    onToggleExpanded={cover ? null : () => setExpanded((v) => !v)}
                    panelToggle
                    onActiveTabKindChange={setActiveKind}
                    onAddContext={null}
                    agentName={t('agents.analyst')}
                    browserView={null}
                    fileCommentStore={(shownWorkspaceId ?? workspaceId) === workspaceId ? fileCommentStore : null}
                  />,
                )}
              </GroupChatPanelContext>
            </Suspense>
          </SidePanelColumn>
        </div>
        {actions.dialogs}
      </PostFileOpenContext>
      </ChatBotsContext>
    </SharedThreadContext>
    </RouteLeaveGuardContext>
  );
}

/** What the live region says: the newest arrival, and never a message
 *  that was already there as the chat opened (`ready`, its first read). */
function useAnnounced(key: string | null, text: string, ready: boolean): string {
  const [opened, setOpened] = useState<{ key: string | null } | null>(null);
  if (ready && !opened) setOpened({ key });
  return opened && key && key !== opened.key ? text : '';
}
