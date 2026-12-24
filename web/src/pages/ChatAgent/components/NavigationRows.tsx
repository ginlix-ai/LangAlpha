/**
 * Row components for the nav tree (NavigationPanel): one workspace section
 * and the drag chip; a thread's row is navThreadRow, the marks they share
 * navRowMarks. Lifted out of the panel so each row is a real component:
 * hooks can live per row (title fade, per-thread liveness), and the panel
 * keeps only tree-level state and handlers.
 *
 * Every element in a section that takes focus or runs a CSS animation carries
 * a `data-nav-key` unique within the section: the nav tree's kit swap
 * (./navTreeKit) finds its twin in the new tree by it, to carry focus and
 * animation clocks across. An element without one has no twin.
 */
import React, { memo, useCallback, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useUser } from '@/hooks/useUser';
import {
  ChevronRight, Folder, FolderOpen, Pin,
  ChevronsDown, MoreHorizontal, SquarePen, Users,
  type LucideIcon,
} from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuTrigger } from '../../../components/ui/dropdown-menu';
import { ContextMenu, ContextMenuContent, ContextMenuTrigger } from '../../../components/ui/context-menu';
import { isImeComposing } from '@/lib/ime';
import { Loader } from '@/components/ui/loader';
import { useWorkspaceLabel } from '@/hooks/useWorkspaceLabel';
import { draftKeys, useWaitingDraft } from '@/lib/composerDrafts';
import { DraftPencilIcon } from '@/components/ui/draft-mark';
import { NewThreadDraftRow } from './navDraftRows';
import { HomeRowIcon } from '@/hooks/useHomeWorkspace';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { usePendingForks } from '../hooks/forkMutation';
import { PendingForkRow } from './PendingForkRow';
import { GroupChatNavRows } from './navGroupChatRows';
import { useGroupChats } from './groupChats/useGroupChats';
import type { NavWorkspace } from '../hooks/useNavigationData';
import { WorkspaceMenuItems } from './workspaceActions';
import type { WorkspaceActions } from './workspaceActions';
import { clampWorkspaceName } from '../utils/workspaceName';
import { useNavTree, type DragGate } from './navTreeKit';
import { computerIdentity } from './ComputerBadge';
import { FolderCommand, FolderTerminal } from './computerFolderIcons';
import { useComputer } from '../hooks/useComputers';
import { threadStanding } from '@/lib/sharedThreads';
import { SharedWorkspaceMenuItems, type SharedNavRow } from './sharedNavRows';
import { useLoadMoreFocus } from './loadMoreFocus';
import { ThreadTreeRow, type ThreadEntry } from './navThreadRow';
import { CHEVRON_CLASS, UnseenMark } from './navRowMarks';
import { THREAD_LIST_MAX } from '../utils/api/threads';

export interface ThreadsData {
  threads: ThreadEntry[];
  loading?: boolean;
  total?: number;
}

interface RowMachine {
  icon: LucideIcon;
  title: string;
}

/**
 * The machine a workspace row lives on, when the row should say so: a Mac or
 * another machine reached over SSH, which is there only while that machine is
 * on and holds the files itself. Still a folder, with the machine's mark in
 * it: ⌘ for a Mac, >_ for SSH. A hosted sandbox is where workspaces live by
 * default, so it keeps the plain folder.
 */
function useRowMachine(ws: NavWorkspace): RowMachine | null {
  const { t } = useTranslation();
  const id = typeof ws.computer_id === 'string' && !isHomeWorkspace(ws) ? ws.computer_id : null;
  const { data: computer } = useComputer(id);
  if (!computer) return null;
  const identity = computerIdentity(t, computer, false);
  if (identity.kind === 'hosted') return null;
  return {
    icon: identity.kind === 'ssh' ? FolderTerminal : FolderCommand,
    title: t('nav.onComputer', { name: computer.name, kind: identity.label }),
  };
}

/** The workspace row's leading glyph. Shared with the drag chip so a lifted
 *  section keeps the icon it had in the tree. A pin outranks the machine: it
 *  says why the row sits on top, and the machine stays in the tooltip. */
function workspaceGlyph(ws: NavWorkspace, expanded: boolean, machine: RowMachine | null) {
  const style = { color: 'var(--color-text-tertiary)' };
  const className = 'h-4 w-4 shrink-0';
  if (isHomeWorkspace(ws)) return <HomeRowIcon className={className} style={style} />;
  const glyph = ws.is_pinned
    ? <Pin className={className} style={style} />
    : machine
      ? <machine.icon className={className} style={style} />
      : expanded ? <FolderOpen className={className} style={style} /> : <Folder className={className} style={style} />;
  // The tooltip is for a pointer; the hidden text says it to a screen reader.
  return machine ? (
    <span className="flex shrink-0" title={machine.title}>
      {glyph}
      <span className="sr-only">{machine.title}</span>
    </span>
  ) : glyph;
}

export interface WorkspaceTreeRowProps {
  ws: NavWorkspace;
  isExpanded: boolean;
  isCurrent: boolean;
  isMobile: boolean;
  /** dnd-kit gating: `true` disables both aspects, the object form keeps the row droppable. */
  dragDisabled: DragGate;
  threadsData?: ThreadsData;
  currentThreadId?: string | null;
  /** The shared duplicate / move / delete flows. */
  wsActions: Omit<WorkspaceActions, 'dialogs'>;
  rename: {
    active: boolean;
    value: string;
    inputRef: React.RefObject<HTMLInputElement | null>;
    onChange: (value: string) => void;
    onCommit: () => void;
    onCancel: () => void;
    onStart: (wsId: string, currentName: string) => void;
    /** Absent when the host doesn't accept renames — the menu item is then hidden. */
    enabled: boolean;
  };
  onToggleWorkspace: (wsId: string) => void;
  onNavigateThread: (wsId: string, threadId: string) => void;
  onLoadMoreThreads?: (wsId: string) => void;
  onPinWorkspace?: (wsId: string, pinned: boolean) => void;
  onNewThread?: (wsId: string) => void;
  onPinThread?: (wsId: string, threadId: string, pinned: boolean) => void;
  onArchiveThread?: (wsId: string, threadId: string) => void;
  onRenameThread?: (wsId: string, threadId: string, title: string, previousTitle: string) => void;
  onShareThread?: (wsId: string, threadId: string) => void;
  onDeleteThread?: (wsId: string, threadId: string, title: string, kind?: 'groupChat') => void;
  /** A shared workspace's row: absent on the person's own. */
  shared?: SharedNavRow;
}

function WorkspaceTreeRowImpl({
  ws,
  isExpanded,
  isCurrent,
  isMobile,
  dragDisabled,
  threadsData,
  currentThreadId,
  wsActions,
  rename,
  onToggleWorkspace,
  onNavigateThread,
  onLoadMoreThreads,
  onPinWorkspace,
  onNewThread,
  onPinThread,
  onArchiveThread,
  onRenameThread,
  onShareThread,
  onDeleteThread,
  shared,
}: WorkspaceTreeRowProps) {
  const { t } = useTranslation();
  const label = useWorkspaceLabel();
  const { kit } = useNavTree();
  const me = useUser().user?.user_id;
  const wsId = ws.workspace_id;
  const isHome = isHomeWorkspace(ws);
  const isPinned = Boolean(ws.is_pinned);
  const machine = useRowMachine(ws);
  const threads = threadsData?.threads || [];
  const pendingForks = usePendingForks(wsId);
  // A shared workspace's group chats, read once it is open: the first page,
  // since the tree shows a few and the workspace page pages through the rest.
  const { chats: groupChats } = useGroupChats(shared ? wsId : null, { enabled: isExpanded });
  // Row-order signature for the thread rows' glide: rows re-measure only when
  // membership or order actually changes, not on every panel render.
  const threadOrderSignature = [
    ...groupChats.map((c) => c.thread_id), ...pendingForks.map((f) => f.key), ...threads.map((th) => th.thread_id),
  ].join('|');
  const threadsLoading = threadsData?.loading || false;
  const pressShowMore = useLoadMoreFocus(threads.map((th) => th.thread_id), threadsLoading, (section, id) =>
    section.querySelector(`[data-nav-key="${id ? `thread:${id}:title` : 'show-more'}"]`));
  const isRenaming = rename.active;
  // The options menu isn't offered on Home (shared, immutable), mirroring
  // the gallery hiding its card menu there. New-thread stays available
  // everywhere: Home composes threads too.
  const showWsMenu = !isHome;
  const [menuOpen, setMenuOpen] = useState(false);
  // Rename starts once the menu has gone, as on the thread row: a pointer
  // crossing a closing menu's items moves focus into it and ends the edit.
  const renameAfterMenuRef = useRef(false);
  // Renamed for everyone, so a shared one only by whoever may manage it; an
  // edit already open stays open if the role goes, and meets the refusal.
  const canRename = rename.enabled && (!shared || shared.canManage);
  const requestRename = canRename ? () => { renameAfterMenuRef.current = true; } : undefined;
  const handleMenuCloseAutoFocus = (event: Event) => {
    if (!renameAfterMenuRef.current) return;
    renameAfterMenuRef.current = false;
    event.preventDefault();
    rename.onStart(wsId, ws.name || '');
  };
  // A closed shared workspace says it holds something unread; open, its
  // threads say which.
  const unreadMark = !!shared?.hasUnread && !isExpanded;
  const draftMark = useWaitingDraft(!isExpanded && onNewThread ? draftKeys.newThread(wsId) : null) !== null;
  const trailingMark = unreadMark || draftMark;
  const onRenameRow = (menu: 'dropdown' | 'context') => (
    menu === 'context' ? requestRename : canRename ? () => rename.onStart(wsId, ws.name || '') : undefined
  );
  const menuItems = (menu: 'dropdown' | 'context') => (shared ? (
    <SharedWorkspaceMenuItems workspaceId={wsId} menu={menu} canManage={shared.canManage} onOpenPeople={() => shared.onOpenPeople(wsId)} />
  ) : (
    <WorkspaceMenuItems
      workspace={ws}
      menu={menu}
      onTogglePin={onPinWorkspace ? () => onPinWorkspace(wsId, !isPinned) : undefined}
      onRename={onRenameRow(menu)}
      onDuplicate={wsActions.openDuplicate}
      onMove={wsActions.openMove}
      onDelete={wsActions.openDelete}
    />
  ));

  // A touch long-press opens the menu; the tap that ends it is not a toggle.
  const handleRowClick = useCallback(() => {
    if (!isRenaming && !menuOpen) onToggleWorkspace(wsId);
  }, [isRenaming, menuOpen, onToggleWorkspace, wsId]);

  return (
    <kit.Section wsId={wsId} disabled={dragDisabled}>
      {({ dragHandleProps, isDragging }) => (<>
        {/* Workspace row — doubles as the drag handle for reordering. While
            renaming, click-to-toggle and drag are suppressed so the inline
            input owns the row. A right-click opens the options menu. */}
        <ContextMenu onOpenChange={setMenuOpen}>
          <ContextMenuTrigger asChild disabled={!showWsMenu || isRenaming}>
            <div
              data-nav-key="header"
              className={`nav-panel-row group${menuOpen ? ' is-menu-open' : ''}`}
              style={{ paddingLeft: 10, position: 'relative' }}
              onClick={handleRowClick}
              {...(isRenaming ? {} : dragHandleProps)}
            >
              {shared
                ? <Users aria-hidden="true" className="h-4 w-4 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
                : workspaceGlyph(ws, isExpanded, machine)}
              {isRenaming ? (
                <input
                  data-nav-key="rename"
                  ref={rename.inputRef}
                  className="text-sm font-medium bg-transparent border-b flex-1 min-w-0"
                  style={{ color: 'var(--color-text-primary)', borderColor: 'var(--color-border-muted)' }}
                  value={rename.value}
                  onChange={(e) => rename.onChange(clampWorkspaceName(e.target.value))}
                  onClick={(e) => e.stopPropagation()}
                  onPointerDown={(e) => e.stopPropagation()}
                  onKeyDown={(e) => {
                    if (isImeComposing(e)) return;
                    if (e.key === 'Enter') { e.preventDefault(); rename.onCommit(); }
                    else if (e.key === 'Escape') { e.preventDefault(); rename.onCancel(); }
                  }}
                  onBlur={rename.onCommit}
                  aria-label={t('workspace.rename')}
                />
              ) : (
                <>
                  <span
                    className="text-sm font-medium truncate"
                    style={{ color: isCurrent ? 'var(--color-text-primary)' : 'var(--color-text-tertiary)' }}
                  >
                    {label(ws) || t('nav.workspaceFallback')}
                  </span>
                  {trailingMark && (
                    <span className="ml-auto flex shrink-0 items-center gap-1.5">
                      {draftMark && <DraftPencilIcon />}
                      {unreadMark && <UnseenMark label={t('nav.workspaceUnread')} />}
                    </span>
                  )}
                  {/* Chevron + row actions float over the name's tail on hover
                      (as thread rows do), so the name keeps the full row width
                      instead of truncating around controls that are not showing. */}
                  <div className={isMobile ? `flex items-center gap-0.5 ${trailingMark ? '' : 'ml-auto '}shrink-0` : 'nav-panel-row-actions'}>
                    <span className="shrink-0 flex items-center">
                      <ChevronRight
                        className={`${CHEVRON_CLASS}${isExpanded ? ' rotate-90' : ''}`}
                        style={{ color: 'var(--color-text-tertiary)' }}
                      />
                    </span>
                    {/* Right-aligned row actions: new thread + options (pin / rename).
                        Hover-revealed on desktop, always shown on touch. */}
                    {(onNewThread || showWsMenu) && (
                      <div className="flex items-center gap-0.5 shrink-0">
                        {onNewThread && (
                          <button
                            type="button"
                            data-nav-key="new-thread"
                            onPointerDown={(e) => e.stopPropagation()}
                            onClick={(e) => { e.stopPropagation(); onNewThread(wsId); }}
                            className="flex items-center justify-center p-0.5 rounded bg-transparent border-none cursor-pointer hover:bg-(--color-border-muted)"
                            title={t('nav.newThread')}
                            aria-label={t('nav.newThread')}
                          >
                            <SquarePen className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
                          </button>
                        )}
                        {showWsMenu && (
                          <DropdownMenu modal={false}>
                            <DropdownMenuTrigger asChild>
                              <button
                                type="button"
                                data-nav-key="options"
                                onPointerDown={(e) => e.stopPropagation()}
                                onClick={(e) => e.stopPropagation()}
                                className="flex items-center justify-center p-0.5 rounded bg-transparent border-none cursor-pointer hover:bg-(--color-border-muted)"
                                title={t('workspace.options')}
                                aria-label={t('workspace.options')}
                              >
                                <MoreHorizontal className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
                              </button>
                            </DropdownMenuTrigger>
                            {/* Drops below the trigger, growing rightward past the
                                sidebar edge into the content area (Codex-style).
                                align=end would grow leftward over the tree since the
                                trigger hugs the sidebar edge. */}
                            <DropdownMenuContent align="start" sideOffset={4} onClick={(e) => e.stopPropagation()}>
                              {menuItems('dropdown')}
                            </DropdownMenuContent>
                          </DropdownMenu>
                        )}
                      </div>
                    )}
                  </div>
                  {threadsLoading && (
                    <Loader
                 
                      size={14}
                 
                      className={`shrink-0 text-(--color-text-tertiary) ${onNewThread || showWsMenu ? '' : 'ml-auto'}`}
                    />
                  )}
                </>
              )}
            </div>
          </ContextMenuTrigger>
          {showWsMenu && (
            <ContextMenuContent onCloseAutoFocus={handleMenuCloseAutoFocus}>
              {menuItems('context')}
            </ContextMenuContent>
          )}
        </ContextMenu>

        {/* Threads under this workspace — animated expand/collapse. Hidden
            while this section is the one being dragged so the lifted item
            shrinks to header height (clean gap), and the DragOverlay chip
            carries the visual instead. */}
        <kit.Collapse show={isExpanded && !isDragging}>
          <NewThreadDraftRow
            workspaceId={wsId}
            current={isCurrent && (!currentThreadId || currentThreadId === '__default__')}
            onNewThread={onNewThread}
            empty={!threadsLoading && threads.length === 0 && groupChats.length === 0 && pendingForks.length === 0}
          />
          {groupChats.length > 0 && (
            <GroupChatNavRows
              wsId={wsId}
              chats={groupChats}
              order={threadOrderSignature}
              currentThreadId={currentThreadId}
              isMobile={isMobile}
              me={me}
              canManage={!!shared?.canManage}
              onNavigateThread={onNavigateThread}
              onArchiveThread={onArchiveThread}
              onRenameThread={onRenameThread}
              onDeleteThread={onDeleteThread}
            />
          )}
          <kit.ThreadList>
            {pendingForks.map((fork) => (
              <kit.ThreadItem key={fork.key} order={threadOrderSignature}>
                <PendingForkRow fork={fork} />
              </kit.ThreadItem>
            ))}
            {threads.map((thread) => (
              <kit.ThreadItem key={thread.thread_id} order={threadOrderSignature}>
                <ThreadTreeRow
                  wsId={wsId}
                  thread={thread}
                  isCurrentThread={thread.thread_id === currentThreadId}
                  isMobile={isMobile}
                  onNavigateThread={onNavigateThread}
                  onPinThread={onPinThread}
                  onArchiveThread={onArchiveThread}
                  onRenameThread={onRenameThread}
                  onShareThread={onShareThread}
                  onDeleteThread={threadStanding(thread.shared, me, !!shared?.canManage).canDelete ? onDeleteThread : undefined}
                />
              </kit.ThreadItem>
            ))}
          </kit.ThreadList>
          {/* Show more: the next page of threads for this workspace, while
              one read can still reach it */}
          {onLoadMoreThreads && typeof threadsData?.total === 'number'
            && threads.length < threadsData.total && threads.length < THREAD_LIST_MAX && !threadsLoading && (
            <button
              type="button"
              data-nav-key="show-more"
              className="nav-panel-row"
              style={{ paddingLeft: 44 }}
              onClick={(e) => {
                e.stopPropagation();
                pressShowMore(e.currentTarget.closest('[data-ws-id]'));
                onLoadMoreThreads(wsId);
              }}
            >
              <ChevronsDown className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
              <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                {t('nav.showMore')}
              </span>
            </button>
          )}
        </kit.Collapse>
      </>)}
    </kit.Section>
  );
}

/** Content-hugging lift preview for a dragged workspace section. */
export function WorkspaceDragChip({ ws, expanded }: { ws: NavWorkspace; expanded: boolean }) {
  const { t } = useTranslation();
  const label = useWorkspaceLabel();
  const machine = useRowMachine(ws);
  return (
    <div className="nav-panel nav-panel-drag-chip">
      <div className="nav-panel-row" style={{ paddingLeft: 10 }}>
        {workspaceGlyph(ws, expanded, machine)}
        <span className="text-sm font-medium truncate" style={{ color: 'var(--color-text-primary)' }}>
          {label(ws) || t('nav.workspaceFallback')}
        </span>
      </div>
    </div>
  );
}

// Memoized: the sidebar is a child of the chat view, which commits on every
// streamed token and again when the thread list and workspace files refetch
// at turn end. Without this, every row rebuilt its elements on each of those
// commits, and the one at turn end landed as a 30ms frame in the middle of
// the fold closing. Every prop is a primitive, a cache-shared record, or a
// callback the panel holds stable, so unchanged rows now cost nothing.
export const WorkspaceTreeRow = memo(WorkspaceTreeRowImpl);
