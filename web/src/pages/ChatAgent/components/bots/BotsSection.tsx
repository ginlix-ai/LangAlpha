/**
 * The sidebar's Bots section, above the workspaces: a row per bot that opens
 * its conversation, and under it the threads it handed work to (the newest
 * three, then "Show N more"), which its chevron folds away. Its hosts mount
 * it only with the `bots` feature on (`useBotsLead`), so off, the sidebar is
 * as it always was.
 */
import { lazy, memo, useCallback, useEffect, useId, useLayoutEffect, useRef, useState } from 'react';
import { useMatch, useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { ChevronRight, ChevronsDown, MoreHorizontal, Plus, Settings2 } from 'lucide-react';
import { useBotConversation, useBots, useBotThreads } from '@/hooks/useBots';
import { useIsMobile } from '@/hooks/useIsMobile';
import { withCopy } from '@/i18n';
import { cn } from '@/lib/utils';
import { MountOnceOpen } from '@/components/MountOnceOpen';
import { DropdownMenu, DropdownMenuContent, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { ContextMenu, ContextMenuContent, ContextMenuTrigger } from '@/components/ui/context-menu';
import type { Bot } from '@/types/bots';
import type { ThreadsResponse } from '@/types/api';
import { useNavPrefs } from '../../utils/navPrefs';
import { botSettingsPath } from '../../utils/chatRoutes';
import { useLiveThread } from '../../utils/threadQueries';
import { useRemoveThread } from '../../hooks/useRemoveThread';
import { keepFoldedBots, toggleBotFold, unfoldBot, useBotFolded } from '../navExpansionStore';
import { CHEVRON_CLASS, GLYPH_GAP, GLYPH_SIZE, ThreadStateMark } from '../navRowMarks';
import { NAV_MENU_PARTS, type NavMenu } from '../navMenuParts';
import { NavTreeContext, useNavTree, useNavTreeKit } from '../navTreeKit';
import { ThreadHoverCard, ThreadTreeRow } from '../navThreadRow';
import { BotAvatar } from './BotAvatar';
import '@/components/Sidebar/Sidebar.css';
import '../NavigationPanel.css';

// Off first load: it opens only from the section's "+" or its empty row.
const CreateBotDialog = lazy(withCopy(() => import('./CreateBotDialog'), ['bots', 'chatView', 'models', 'org', 'settings', 'workspaces']));

/** Handed-off threads shown under a bot before "Show N more". */
export const BOT_THREADS_SHOWN = 3;
/** How many more each "Show more" brings. */
export const BOT_THREADS_PAGE = 10;

// A bot row: its avatar, then its name. The threads under it start their
// titles where its name starts, their run-state glyphs in the column before.
const ROW_PAD = 10;
const AVATAR_SIZE = 20;
const AVATAR_GAP = 8;
/** Where a bot's name starts in its row, and so its threads' titles. */
const BOT_NESTED_INDENT = ROW_PAD + AVATAR_SIZE + AVATAR_GAP;
const GLYPH_COLUMN = BOT_NESTED_INDENT - GLYPH_GAP - GLYPH_SIZE;
/** The most the server lists in one read. */
const BOT_THREADS_MAX = 100;
/** A finger's box for the chevron and the options, kept to the room they
 *  have: 39px between their centres, and the row's 30px pitch. */
const TAP_ROOM = '[--tap-target-w:38px] [--tap-target-h:30px]';

interface BotsSectionProps {
  currentThreadId: string | null;
  /** Called after a row opens something: the phone's drawer closes on it. */
  onPicked?: () => void;
}

/**
 * The section. It folds its bots' threads with the workspace tree's own kit,
 * which it holds for its rows from where it mounts, so the kit's swap starts
 * on a section that is there to watch.
 */
export function BotsSection({ currentThreadId, onPicked }: BotsSectionProps) {
  const { t } = useTranslation();
  const { data: bots, isError, refetch } = useBots();
  const rootRef = useRef<HTMLElement>(null);
  const navTree = useNavTreeKit(rootRef);
  const { groupBotThreads } = useNavPrefs();
  const [creating, setCreating] = useState(false);
  const titleId = useId();
  // A bot's settings page selects its row as its conversation does.
  const settingsBotId = useMatch('/chat/bots/:botId')?.params.botId ?? null;
  const { openThread } = useRemoveThread(currentThreadId);
  const openThreadAndClose = useCallback((wsId: string, threadId: string) => {
    openThread(wsId, threadId);
    onPicked?.();
  }, [openThread, onPicked]);

  // Opening a thread a bot handed work to shows that bot's threads, as
  // opening a thread opens its workspace's folder: once per bot it comes to,
  // so a fold made while its threads stay open holds. A thread still being
  // read names no bot yet, and changes nothing.
  const current = useLiveThread(currentThreadId);
  const owner = current === undefined ? undefined
    : current.bot_role === 'work' ? current.bot_id ?? null : null;
  const ownerRef = useRef<string | null>(null);
  useLayoutEffect(() => {
    if (owner === undefined || owner === ownerRef.current) return;
    ownerRef.current = owner;
    if (owner) unfoldBot(owner);
  }, [owner]);

  // The list is whole, so a fold of a bot no longer in it is of a deleted bot.
  useEffect(() => {
    if (bots) keepFoldedBots(bots.map((bot) => bot.bot_id));
  }, [bots]);

  const openCreate = () => setCreating(true);

  return (
    <NavTreeContext.Provider value={navTree}>
      <section
        ref={rootRef}
        aria-labelledby={titleId}
        data-testid="sidebar-bots"
      >
        <div className="sidebar-section-header">
          <h2 id={titleId} className="sidebar-section-title is-static">{t('nav.bots.title')}</h2>
          <div className="sidebar-section-actions">
            <button
              type="button"
              className="nav-panel-dismiss-btn sidebar-section-action-btn"
              onClick={openCreate}
              aria-label={t('nav.bots.new')}
              title={t('nav.bots.new')}
            >
              <Plus className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
            </button>
          </div>
        </div>
        {/* It leads the workspace tree's own scroll (NavigationPanel's
            `lead`), in the sidebar as in the phone's drawer, so its rows sit
            on that panel's surface and scroll with the workspaces. */}
        <div className="pt-1 pb-1">
          {isError && !bots ? (
            <button type="button" className="nav-panel-row" style={{ paddingLeft: 10 }} onClick={() => void refetch()}>
              <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t('nav.bots.loadFailed')}</span>
            </button>
          ) : bots?.length === 0 ? (
            <button type="button" data-testid="bots-empty-new" className="nav-panel-row" style={{ paddingLeft: 10 }} onClick={openCreate}>
              <Plus aria-hidden="true" className="h-4 w-4 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
              <span className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>{t('nav.bots.new')}</span>
            </button>
          ) : (
            bots?.map((bot) => (
              <BotRow
                key={bot.bot_id}
                bot={bot}
                isCurrent={(!!bot.thread_id && bot.thread_id === currentThreadId) || bot.bot_id === settingsBotId}
                currentThreadId={currentThreadId}
                grouped={groupBotThreads}
                onOpenThread={openThreadAndClose}
                onPicked={onPicked}
              />
            ))
          )}
        </div>
        <MountOnceOpen open={creating}>
          <CreateBotDialog open={creating} onOpenChange={setCreating} onCreated={onPicked} />
        </MountOnceOpen>
      </section>
    </NavTreeContext.Provider>
  );
}

interface BotRowProps {
  bot: Bot;
  isCurrent: boolean;
  currentThreadId: string | null;
  grouped: boolean;
  onOpenThread: (wsId: string, threadId: string) => void;
  onPicked?: () => void;
}

const BotRow = memo(function BotRow({ bot, isCurrent, currentThreadId, grouped, onOpenThread, onPicked }: BotRowProps) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const isMobile = useIsMobile();
  const { kit } = useNavTree();
  const conversation = useBotConversation(bot.thread_id);
  const [menuOpen, setMenuOpen] = useState(false);
  const openSettings = () => {
    navigate(botSettingsPath(bot.bot_id));
    onPicked?.();
  };
  const optionsLabel = t('nav.bots.options', { name: bot.name });
  const menuItems = (menu: NavMenu) => {
    const { Item } = NAV_MENU_PARTS[menu];
    return (
      <Item onSelect={openSettings}>
        <Settings2 className="h-4 w-4" />
        {t('nav.bots.settings')}
      </Item>
    );
  };

  // The row and its list read one query. Folded, it keeps to the first
  // three, which it shows again when it opens: already read, so the chevron
  // and the focus on it stay put as it opens.
  const folded = useBotFolded(bot.bot_id);
  const [limit, setLimit] = useState(BOT_THREADS_SHOWN);
  if (folded && limit !== BOT_THREADS_SHOWN) setLimit(BOT_THREADS_SHOWN);
  const { data, isFetching } = useBotThreads(bot.bot_id, limit, grouped);
  // Only a list with something in it folds; a folded one can always open.
  const foldable = grouped && (folded || !!data?.threads.length);
  const listId = useId();
  const listRef = useRef<HTMLDivElement>(null);
  const chevronRef = useRef<HTMLButtonElement>(null);
  const foldLabel = t(folded ? 'nav.bots.showThreads' : 'nav.bots.hideThreads', { name: bot.name });
  const toggleFold = () => {
    // Focus in the rows would leave with them.
    if (!folded && listRef.current?.contains(document.activeElement)) chevronRef.current?.focus();
    toggleBotFold(bot.bot_id);
  };

  return (
    <div role="group" aria-label={bot.name} data-bot-id={bot.bot_id}>
      <ContextMenu onOpenChange={setMenuOpen}>
        <ThreadHoverCard thread={conversation} title={bot.name} disabled={menuOpen}>
          <ContextMenuTrigger asChild>
            <div className={cn('nav-panel-row relative', isCurrent && 'nav-panel-row-active', menuOpen && 'is-menu-open')} style={{ paddingLeft: ROW_PAD }}>
              <button
                type="button"
                data-testid="bot-row"
                data-thread-title=""
                data-nav-key={`bot:${bot.bot_id}`}
                className="flex min-w-0 flex-1 items-center self-stretch text-left"
                style={{ gap: AVATAR_GAP }}
                aria-current={isCurrent ? 'page' : undefined}
                onClick={() => (bot.thread_id && bot.thread_workspace_id ? onOpenThread(bot.thread_workspace_id, bot.thread_id) : openSettings())}
              >
                <BotAvatar name={bot.name} size={AVATAR_SIZE} filled={isCurrent} />
                <span
                  className="text-sm font-medium truncate"
                  style={{ color: isCurrent ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
                >
                  {bot.name}
                </span>
              </button>
              {bot.thread_id && (
                <ThreadStateMark
                  tid={bot.thread_id}
                  isCurrentThread={bot.thread_id === currentThreadId}
                  className="flex h-4 w-4 shrink-0 items-center justify-center"
                />
              )}
              {/* The chevron and options float over the name's tail on hover, as
                  a workspace row's do, in the same columns: the empty slot is
                  where a workspace row has its new-thread button. */}
              <div className={isMobile ? 'flex shrink-0 items-center gap-0.5' : 'nav-panel-row-actions'}>
                {foldable && (
                  <button
                    ref={chevronRef}
                    type="button"
                    data-testid="bot-fold"
                    data-nav-key={`bot:${bot.bot_id}:fold`}
                    className={cn('tap-target flex shrink-0 items-center rounded hover:bg-(--color-border-muted)', TAP_ROOM)}
                    aria-expanded={!folded}
                    aria-controls={listId}
                    aria-label={foldLabel}
                    title={foldLabel}
                    onClick={toggleFold}
                  >
                    <ChevronRight className={cn(CHEVRON_CLASS, !folded && 'rotate-90')} style={{ color: 'var(--color-text-tertiary)' }} />
                  </button>
                )}
                <div className="flex shrink-0 items-center gap-0.5">
                  <span aria-hidden="true" className="h-[18px] w-[18px] shrink-0" />
                  <DropdownMenu modal={false} onOpenChange={setMenuOpen}>
                    <DropdownMenuTrigger asChild>
                      <button
                        type="button"
                        data-nav-key={`bot:${bot.bot_id}:options`}
                        className={cn('tap-target flex shrink-0 items-center justify-center rounded p-0.5 hover:bg-(--color-border-muted)', TAP_ROOM)}
                        title={optionsLabel}
                        aria-label={optionsLabel}
                      >
                        <MoreHorizontal className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
                      </button>
                    </DropdownMenuTrigger>
                    <DropdownMenuContent align="start" sideOffset={4}>
                      {menuItems('dropdown')}
                    </DropdownMenuContent>
                  </DropdownMenu>
                </div>
              </div>
            </div>
          </ContextMenuTrigger>
        </ThreadHoverCard>
        <ContextMenuContent>
          {menuItems('context')}
        </ContextMenuContent>
      </ContextMenu>
      {grouped && (
        <div id={listId} ref={listRef}>
          <kit.Collapse show={!folded}>
            <BotThreads
              botId={bot.bot_id}
              page={data}
              isFetching={isFetching}
              onMore={setLimit}
              currentThreadId={currentThreadId}
              isMobile={isMobile}
              onOpenThread={onOpenThread}
            />
          </kit.Collapse>
        </div>
      )}
    </div>
  );
});

/** The threads a bot handed work to, newest first, each an ordinary thread row. */
function BotThreads({ botId, page, isFetching, onMore, currentThreadId, isMobile, onOpenThread }: {
  botId: string;
  /** Its bot row's read of them. */
  page: ThreadsResponse | undefined;
  isFetching: boolean;
  /** Asks for the newest this many. */
  onMore: (limit: number) => void;
  currentThreadId: string | null;
  isMobile: boolean;
  onOpenThread: (wsId: string, threadId: string) => void;
}) {
  const { t } = useTranslation();
  const threads = page?.threads ?? [];
  const more = Math.max(0, (page?.total ?? 0) - threads.length);
  if (!threads.length) return null;
  return (
    <div data-testid="bot-threads">
      {threads.map((thread) => (
        <ThreadTreeRow
          key={thread.thread_id}
          wsId={thread.workspace_id}
          thread={thread}
          isCurrentThread={thread.thread_id === currentThreadId}
          isMobile={isMobile}
          indent={BOT_NESTED_INDENT}
          onNavigateThread={onOpenThread}
        />
      ))}
      {/* Past the server's one-read most, the rest are in their workspaces. */}
      {more > 0 && threads.length < BOT_THREADS_MAX && (
        <button
          type="button"
          data-nav-key={`bot:${botId}:more`}
          className="nav-panel-row"
          style={{ paddingLeft: GLYPH_COLUMN, gap: GLYPH_GAP }}
          disabled={isFetching}
          onClick={() => onMore(Math.min(threads.length + BOT_THREADS_PAGE, BOT_THREADS_MAX))}
        >
          <span aria-hidden="true" className="flex h-4 w-4 shrink-0 items-center justify-center">
            <ChevronsDown className="h-3.5 w-3.5" style={{ color: 'var(--color-text-tertiary)' }} />
          </span>
          <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('nav.bots.showMore', { count: more })}
          </span>
        </button>
      )}
    </div>
  );
}
