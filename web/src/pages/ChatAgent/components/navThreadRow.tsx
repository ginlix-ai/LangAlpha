/**
 * One thread's row in the nav tree, with its right-click menu and its hover
 * card. The workspace rows
 * (NavigationRows) and a bot's handed-off threads (BotsSection) both draw it.
 *
 * Every element that takes focus or runs a CSS animation carries a
 * `data-nav-key` unique within its section (see NavigationRows).
 */
import React, { memo, useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useUser } from '@/hooks/useUser';
import {
  Pin, Archive, Copy, ExternalLink, Pencil, Share2, Link2, Trash2,
} from 'lucide-react';
import {
  ContextMenu, ContextMenuContent, ContextMenuItem, ContextMenuSeparator, ContextMenuTrigger,
} from '../../../components/ui/context-menu';
import { copyWithToast } from '@/lib/clipboard';
import { useOpenInNewTab } from '@/components/PageTabs/useOpenInNewTab';
import { isImeComposing } from '@/lib/ime';
import { cn } from '@/lib/utils';
import { HoverCard, HoverCardContent, HoverCardTrigger } from '../../../components/ui/hover-card';
import { ThreadHandleCopy } from './chatView/ThreadHandle';
import { mediumDate, relativeTime } from '@/lib/format';
import { useTitleFade } from '@/hooks/useTitleFade';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { draftKeys, useWaitingDraft } from '@/lib/composerDrafts';
import { DraftMark } from '@/components/ui/draft-mark';
import { ThreadDraftLine } from './navDraftRows';
import { threadPath } from '../utils/chatRoutes';
import { useNavTree } from './navTreeKit';
import { colleagueName } from '@/lib/sharedThreads';
import type { SharedThreadInfo } from '@/types/sharedWorkspaces';
import { SharedThreadTrailing } from './sharedNavRows';
import { GLYPH_GAP, GLYPH_SIZE, THREAD_INDENT, ThreadStateMark } from './navRowMarks';

export interface ThreadEntry {
  thread_id: string;
  title?: string | null;
  first_query_content?: string;
  is_pinned?: boolean;
  created_at?: string;
  updated_at?: string;
  turn_count?: number;
  /** On a shared workspace's thread: who started it and who wrote last. */
  shared?: SharedThreadInfo | null;
  /** The handle an agent calls it by; null or absent where it has none. */
  handle?: string | null;
  [key: string]: unknown;
}

// Its own component so useTitleFade can run per row (hooks can't live in a map
// callback). Fades softly when a live title rewrite lands (auto-title,
// rename); static on first paint. No native `title` attr — the metadata
// hover card carries the full title (a browser tooltip would double up).
/* The row's keyboard stop: Enter opens the thread, and Shift+F10 or the Menu
   key opens the row's menu. The title takes it, not the row, so no control
   sits inside a button (the row holds the pin and archive buttons). */
function ThreadRowTitle({ tid, title, active, onActivate }: {
  tid: string; title: string; active: boolean; onActivate: () => void;
}) {
  const fading = useTitleFade(title);
  const draft = useWaitingDraft(draftKeys.thread(tid));
  return (
    <span
      data-nav-key={`thread:${tid}:title`}
      role="button"
      tabIndex={0}
      onKeyDown={(e) => {
        if (e.key !== 'Enter' && e.key !== ' ') return;
        e.preventDefault();
        onActivate();
      }}
      className={cn('text-sm truncate', fading && 'animate-fade-in', active && 'rail-prompt')}
      style={{ color: active ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
    >
      {draft !== null && <><DraftMark prefix />{' '}</>}
      {title}
    </span>
  );
}

// Compact metadata card shown after hovering a thread row: full title plus
// the cheap facts the list row already carries. With a handle it takes the
// pointer, so the person can move onto it and copy the handle; the strip before
// it bridges the gap from the row, or the card would close on the way over.
// Without one it is metadata only and never captures the pointer.
function ThreadMetaCard({ thread, title, t }: {
  thread: ThreadEntry;
  title: string;
  t: (key: string) => string;
}) {
  const handle = thread.handle?.trim() ?? '';
  return (
    <HoverCardContent
      side="right"
      align="start"
      sideOffset={12}
      className={cn(
        'relative w-60 p-3 select-none',
        handle ? "before:absolute before:inset-y-0 before:-left-3 before:w-3 before:content-['']" : 'pointer-events-none',
      )}
    >
      <div className="text-[0.8125rem] font-medium leading-snug" style={{ color: 'var(--color-text-primary)' }}>
        {title}
      </div>
      {/* The handle an agent calls it by, so the row's thread can be told
          from the handle in a reply. A click copies it. */}
      {handle && <ThreadHandleCopy handle={handle} className="mt-0.5 w-fit" />}
      <ThreadMetaRows thread={thread} t={t} />
      <ThreadDraftLine tid={thread.thread_id} />
    </HoverCardContent>
  );
}

// Mounted only while the card is open, so a closed row holds no clock.
function ThreadMetaRows({ thread, t }: { thread: ThreadEntry; t: (key: string) => string }) {
  const locale = useLocale();
  const now = useNow();
  const rows: Array<[string, string]> = [];
  if (thread.updated_at) rows.push([t('nav.threadUpdated'), relativeTime(thread.updated_at, locale, now)]);
  if (thread.created_at) rows.push([t('nav.threadCreated'), mediumDate(new Date(thread.created_at), locale)]);
  if (typeof thread.turn_count === 'number') rows.push([t('nav.threadTurns'), String(thread.turn_count)]);
  if (rows.length === 0) return null;
  return (
    <div className="mt-2 flex flex-col gap-1">
      {rows.map(([label, value]) => (
        <div key={label} className="flex items-baseline justify-between gap-3 text-xs">
          <span style={{ color: 'var(--color-text-tertiary)' }}>{label}</span>
          <span className="text-right" style={{ color: 'var(--color-text-secondary)' }}>{value}</span>
        </div>
      ))}
    </div>
  );
}

export interface ThreadTreeRowProps {
  wsId: string;
  thread: ThreadEntry;
  isCurrentThread: boolean;
  isMobile: boolean;
  /** Where the title starts, in px from the row's edge; the run-state glyph
   *  sits in the 16px column ending 4px before it. A workspace's threads
   *  start at 28, under the folder; a bot's, under its name. */
  indent?: number;
  onNavigateThread: (wsId: string, threadId: string) => void;
  onPinThread?: (wsId: string, threadId: string, pinned: boolean) => void;
  onArchiveThread?: (wsId: string, threadId: string) => void;
  onRenameThread?: (wsId: string, threadId: string, title: string, previousTitle: string) => void;
  onShareThread?: (wsId: string, threadId: string) => void;
  onDeleteThread?: (wsId: string, threadId: string, title: string) => void;
}

/** The thread's own address in the app, for a new tab or the clipboard. */
function threadHref(threadId: string): string {
  return new URL(threadPath(threadId), window.location.origin).href;
}

interface ThreadRowMenuProps {
  isPinned: boolean;
  onCloseAutoFocus: (event: Event) => void;
  /** The thread's path in the app, for opening it in a new tab where one can open (useOpenInNewTab). */
  threadPath: string;
  onCopyLink: () => void;
  /** Copies the thread's handle; absent for a thread without one. */
  onCopyHandle?: () => void;
  onTogglePin?: () => void;
  onRename?: () => void;
  onShare?: () => void;
  onArchive?: () => void;
  onDelete?: () => void;
}

// A thread row's right-click menu. Mounted only while open.
function ThreadRowMenu({
  isPinned, onCloseAutoFocus, threadPath, onCopyLink, onCopyHandle, onTogglePin, onRename, onShare, onArchive, onDelete,
}: ThreadRowMenuProps) {
  const { t } = useTranslation();
  const openInNewTab = useOpenInNewTab();
  const onOpenInNewTab = openInNewTab ? () => openInNewTab(threadPath) : undefined;
  return (
    <ContextMenuContent className="min-w-44" onCloseAutoFocus={onCloseAutoFocus}>
      {onOpenInNewTab && (
        <ContextMenuItem onSelect={onOpenInNewTab}>
          <ExternalLink className="h-4 w-4" />
          {t('nav.openInNewTab')}
        </ContextMenuItem>
      )}
      {onOpenInNewTab && (onTogglePin || onRename) && <ContextMenuSeparator />}
      {onTogglePin && (
        <ContextMenuItem onSelect={onTogglePin}>
          <Pin className="h-4 w-4" />
          {isPinned ? t('nav.unpinThread') : t('nav.pinToTop')}
        </ContextMenuItem>
      )}
      {onRename && (
        <ContextMenuItem onSelect={onRename}>
          <Pencil className="h-4 w-4" />
          {t('nav.renameThread')}
        </ContextMenuItem>
      )}
      {(onOpenInNewTab || onTogglePin || onRename) && <ContextMenuSeparator />}
      {onShare && (
        <ContextMenuItem onSelect={onShare}>
          <Share2 className="h-4 w-4" />
          {t('nav.shareThread')}
        </ContextMenuItem>
      )}
      <ContextMenuItem onSelect={onCopyLink}>
        <Link2 className="h-4 w-4" />
        {t('share.copyLink')}
      </ContextMenuItem>
      {onCopyHandle && (
        <ContextMenuItem onSelect={onCopyHandle}>
          <Copy className="h-4 w-4" />
          {t('chat.threadHandle.copy')}
        </ContextMenuItem>
      )}
      {(onArchive || onDelete) && <ContextMenuSeparator />}
      {onArchive && (
        <ContextMenuItem onSelect={onArchive}>
          <Archive className="h-4 w-4" />
          {t('nav.archiveThread')}
        </ContextMenuItem>
      )}
      {onDelete && (
        <ContextMenuItem variant="destructive" onSelect={onDelete}>
          <Trash2 className="h-4 w-4" />
          {t('common.delete')}
        </ContextMenuItem>
      )}
    </ContextMenuContent>
  );
}

function ThreadTreeRowImpl({
  wsId,
  thread,
  isCurrentThread,
  isMobile,
  indent = THREAD_INDENT,
  onNavigateThread,
  onPinThread,
  onArchiveThread,
  onRenameThread,
  onShareThread,
  onDeleteThread,
}: ThreadTreeRowProps) {
  const { t } = useTranslation();
  const { kit } = useNavTree();
  const tid = thread.thread_id;
  // Only a shared workspace's thread carries `shared`.
  const colleague = colleagueName(thread.shared, useUser().user?.user_id ?? null, t('sharedWorkspace.someone'));
  const sharedMark = !!thread.shared?.shared_with_workspace;
  const seedTitle = thread.title || thread.first_query_content?.slice(0, 40) || '';
  const title = seedTitle || t('nav.untitledThread');
  const isPinned = Boolean(thread.is_pinned);

  // The metadata card is held shut while the right-click menu is up, so the
  // two never stack; it opens again on the next hover.
  const [menuOpen, setMenuOpen] = useState(false);
  const [cardOpen, setCardOpen] = useState(false);
  const handleMenuOpenChange = useCallback((open: boolean) => {
    setMenuOpen(open);
    if (open) setCardOpen(false);
  }, []);

  // Inline rename, as the workspace row does it: the title becomes a field.
  // The ref makes Enter and the blur that follows it commit once; the seed is
  // what the field opened with, so leaving it untouched writes nothing.
  // Rename starts only once the menu has gone: until then a pointer crossing
  // its items moves focus into the menu, which would blur and close the field.
  const [renaming, setRenaming] = useState(false);
  const [draft, setDraft] = useState('');
  const renameInputRef = useRef<HTMLInputElement>(null);
  const renameSeedRef = useRef('');
  const renameOpenRef = useRef(false);
  const renameAfterMenuRef = useRef(false);
  const startRename = () => {
    renameSeedRef.current = seedTitle;
    renameOpenRef.current = true;
    setDraft(seedTitle);
    setRenaming(true);
  };
  const endRename = (commit: boolean) => {
    if (!renameOpenRef.current) return;
    renameOpenRef.current = false;
    setRenaming(false);
    // The field's focus opened the card underneath, and a focused element
    // that unmounts sends no blur to close it.
    setCardOpen(false);
    const next = draft.trim();
    if (commit && next && next !== renameSeedRef.current) onRenameThread?.(wsId, tid, next, thread.title || '');
  };
  const handleMenuCloseAutoFocus = (event: Event) => {
    if (!renameAfterMenuRef.current) return;
    renameAfterMenuRef.current = false;
    event.preventDefault();
    startRename();
  };
  useEffect(() => {
    if (!renaming) return;
    const raf = requestAnimationFrame(() => {
      renameInputRef.current?.focus();
      renameInputRef.current?.select();
    });
    return () => cancelAnimationFrame(raf);
  }, [renaming]);

  const activateRow = () => {
    // A touch long-press opens the menu; the tap that ends it is not a navigation.
    if (renaming || menuOpen) return;
    onNavigateThread(wsId, tid);
  };

  const copyLink = () => {
    copyWithToast(threadHref(tid), t('nav.linkCopied'), t('nav.copyLinkFailed'));
  };
  const handle = thread.handle?.trim() ?? '';
  const copyHandle = () => {
    copyWithToast(handle, t('chat.threadHandle.copied'), t('chat.threadHandle.copyFailed'));
  };

  return (
    <ContextMenu onOpenChange={handleMenuOpenChange}>
      <HoverCard openDelay={500} closeDelay={100} open={cardOpen && !menuOpen && !renaming} onOpenChange={setCardOpen}>
        <HoverCardTrigger asChild>
          <ContextMenuTrigger asChild disabled={renaming}>
            <div
              className={`nav-panel-row group relative ${isCurrentThread ? 'nav-panel-row-active' : ''}${menuOpen ? ' is-menu-open' : ''}`}
              style={{ paddingLeft: indent }}
              onClick={activateRow}
            >
              {/* Run-state glyph in the indent gutter (absolute, under the
                  workspace folder icon) so every title stays flush at the
                  same x whether or not the row is flagged: ascii spinner =
                  running (amber = live agent work), hollow ring = waiting on
                  input (shown even on the current thread), dot = finished
                  off-screen, unseen until opened. Subscribed per thread: a
                  run event re-renders just this gutter span, never the
                  panel tree. */}
              <ThreadStateMark
                tid={tid}
                isCurrentThread={isCurrentThread}
                className="absolute top-1/2 flex h-4 w-4 -translate-y-1/2 items-center justify-center"
                style={{ left: indent - GLYPH_GAP - GLYPH_SIZE }}
              />
              {renaming ? (
                <input
                  data-nav-key={`thread:${tid}:rename`}
                  ref={renameInputRef}
                  className="text-sm bg-transparent border-b flex-1 min-w-0"
                  style={{ color: 'var(--color-text-primary)', borderColor: 'var(--color-border-muted)' }}
                  value={draft}
                  maxLength={255}
                  onChange={(e) => setDraft(e.target.value)}
                  onClick={(e) => e.stopPropagation()}
                  onKeyDown={(e) => {
                    if (isImeComposing(e)) return;
                    if (e.key === 'Enter') { e.preventDefault(); endRename(true); }
                    else if (e.key === 'Escape') { e.preventDefault(); endRename(false); }
                  }}
                  onBlur={() => endRename(true)}
                  aria-label={t('nav.threadTitle')}
                />
              ) : (<>
                <ThreadRowTitle tid={tid} title={title} active={isCurrentThread} onActivate={activateRow} />
                {(colleague || sharedMark) && (
                  <SharedThreadTrailing tid={tid} isCurrentThread={isCurrentThread} name={colleague} sharedMark={sharedMark} />
                )}
                {/* Resting pinned marker — fades (never display-toggles, which
                    would reflow the title) while the hover overlay carries the
                    interactive pin (desktop; mobile shows the in-flow cluster,
                    whose Pin fill carries state). */}
                {isPinned && !isMobile && (
                  <Pin
                    aria-hidden
                    className={`h-3 w-3 ${colleague || sharedMark ? '' : 'ml-auto '}shrink-0 transition-opacity group-hover:opacity-0`}
                    fill="currentColor"
                    style={{ color: 'var(--color-text-quaternary)' }}
                  />
                )}
                {(onPinThread || onArchiveThread) && (
                  <div className={isMobile ? 'flex items-center gap-0.5 ml-auto shrink-0' : 'nav-panel-row-actions'}>
                    {onPinThread && (
                      <button
                        type="button"
                        data-nav-key={`thread:${tid}:pin`}
                        onClick={(e) => { e.stopPropagation(); onPinThread(wsId, tid, !isPinned); }}
                        className="flex items-center justify-center p-0.5 rounded bg-transparent border-none cursor-pointer hover:bg-(--color-bg-hover) press"
                        title={isPinned ? t('nav.unpinThread') : t('nav.pinThread')}
                        aria-label={isPinned ? t('nav.unpinThread') : t('nav.pinThread')}
                      >
                        <kit.PinGlyph pinned={isPinned}>
                          <Pin
                            className="h-3.5 w-3.5"
                            fill={isPinned ? 'currentColor' : 'none'}
                            style={{ color: 'var(--color-text-tertiary)' }}
                          />
                        </kit.PinGlyph>
                      </button>
                    )}
                    {onArchiveThread && (
                      <button
                        type="button"
                        data-nav-key={`thread:${tid}:archive`}
                        onClick={(e) => { e.stopPropagation(); onArchiveThread(wsId, tid); }}
                        className="flex items-center justify-center p-0.5 rounded bg-transparent border-none cursor-pointer hover:bg-(--color-bg-hover) press"
                        title={t('nav.archiveThread')}
                        aria-label={t('nav.archiveThread')}
                      >
                        <Archive className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
                      </button>
                    )}
                  </div>
                )}
              </>)}
            </div>
          </ContextMenuTrigger>
        </HoverCardTrigger>
        <ThreadMetaCard thread={thread} title={title} t={t} />
      </HoverCard>
      <ThreadRowMenu
        isPinned={isPinned}
        onCloseAutoFocus={handleMenuCloseAutoFocus}
        threadPath={threadPath(tid)}
        onCopyLink={copyLink}
        onCopyHandle={handle ? copyHandle : undefined}
        onTogglePin={onPinThread ? () => onPinThread(wsId, tid, !isPinned) : undefined}
        onRename={onRenameThread ? () => { renameAfterMenuRef.current = true; } : undefined}
        onShare={onShareThread ? () => onShareThread(wsId, tid) : undefined}
        onArchive={onArchiveThread ? () => onArchiveThread(wsId, tid) : undefined}
        onDelete={onDeleteThread ? () => onDeleteThread(wsId, tid, title) : undefined}
      />
    </ContextMenu>
  );
}

// Memoized for the reason WorkspaceTreeRow is (NavigationRows): the sidebar
// commits on every streamed token, and unchanged rows should cost nothing.
export const ThreadTreeRow = memo(ThreadTreeRowImpl);
