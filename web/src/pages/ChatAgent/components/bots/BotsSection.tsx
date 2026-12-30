/**
 * The sidebar's Bots section, above the workspaces: a row per bot that opens
 * its conversation, its name over the last words of its chat, and under it
 * the threads it handed work to (the first three, then "Show N more"), which
 * its chevron folds away. How those are ordered, and whether they start open,
 * are display options. The bots come latest active first, the first few
 * listed and the rest behind "Show N more", but the bot open and any bot at
 * work or waiting on its person always listed. A bot of a shared workspace
 * the person reaches is a row like their own, its avatar marked with its
 * workspace and its name followed by where it lives, opening the person's
 * private chat with it (made on the first open), with no threads of the
 * person's under it and its settings only for those who may change it. Its
 * hosts mount it only with the `bots` feature on (`useNavLead`), so off, the
 * sidebar is as it always was.
 */
import { lazy, memo, useCallback, useEffect, useId, useRef, useState, type CSSProperties } from 'react';
import { useMatch, useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { ChevronRight, ChevronsDown, MoreHorizontal, Plus, Settings2 } from 'lucide-react';
import { useBotConversation, useBots, useBotsAtWork, useBotThreads } from '@/hooks/useBots';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { clockOrDate } from '@/lib/format';
import { withCopy } from '@/i18n';
import { cn } from '@/lib/utils';
import { MountOnceOpen } from '@/components/MountOnceOpen';
import { DropdownMenu, DropdownMenuContent, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { ContextMenu, ContextMenuContent, ContextMenuTrigger } from '@/components/ui/context-menu';
import type { Bot } from '@/types/bots';
import type { ThreadsResponse } from '@/types/api';
import { setSectionFolded, useNavPrefs } from '../../utils/navPrefs';
import { botSettingsPathOf } from '../../utils/chatRoutes';
import { conversationBotId } from '@/lib/bots';
import { useSettledThread } from '../../utils/threadQueries';
import { useRemoveThread } from '../../hooks/useRemoveThread';
import {
  keepBotFolds, revealInWorkspace, setAllBotsShown, setBotFolded, useAllBotsShown, useBotFolded,
} from '../navExpansionStore';
import { CHEVRON_CLASS, ThreadStateMark } from '../navRowMarks';
import { NAV_MENU_PARTS, type NavMenu } from '../navMenuParts';
import { NavTreeContext, useNavTree, useNavTreeKit } from '../navTreeKit';
import { BotDisplayOptions } from '../NavDisplayOptions';
import { NavSectionAction, NavSectionFold, NavSectionHeader } from '../NavSection';
import { ThreadHoverCard, ThreadTreeRow } from '../navThreadRow';
import { useNavThreadActions } from '../navThreadActions';
import { OwnedBotAvatar } from './OwnedBotAvatar';
import { BOT_WAKE_ATTR, preloadBotAvatar } from './botAvatarLoad';
import { useBotTurnState } from './useBotTurnState';
import { useOpenBotChat } from './useOpenBotChat';
import type { BotCharacterState } from '@/components/botCharacter/look';
import '../NavigationPanel.css';

// Off first load: it opens only from the section's "+" or its empty row.
const CreateBotDialog = lazy(withCopy(() => import('./CreateBotDialog'), ['bots', 'chatView', 'models', 'org', 'settings', 'workspaces']));

/** Bots listed before "Show N more", the latest active first. */
export const BOTS_SHOWN = 5;
/** Handed-off threads shown under a bot before "Show N more". */
export const BOT_THREADS_SHOWN = 3;
/** How many more each "Show more" brings. */
export const BOT_THREADS_PAGE = 10;

// A bot row: its avatar, then its name over the last words of its chat, two
// lines a person reads as a conversation. Its threads hang from the avatar as
// a tree: a line down from its centre in a gutter of its own, and a short
// branch to each thread, whose row starts just past it with its title under
// the bot's name. A thread's run state sits at its row's end, as the bot's
// does, since the gutter is the line's.
const ROW_PAD = 10;
const AVATAR_SIZE = 36;
const AVATAR_GAP = 10;
/** The row's height: the avatar and 6px above and below it. */
const ROW_HEIGHT = AVATAR_SIZE + 12;
/** The row that shows the rest of the bots: between a bot row and a thread row. */
const MORE_HEIGHT = 32;
/** Where a bot's name starts in its row. */
const NAME_START = ROW_PAD + AVATAR_SIZE + AVATAR_GAP;
/** Where the tree's line runs, from a row's edge: under the avatar's centre. */
const TREE_SPINE = ROW_PAD + AVATAR_SIZE / 2;
/** Where a thread's row starts, past the line and its branch. */
const TREE_ROW_START = TREE_SPINE + 12;
/** Where a thread's title starts in its row: under the bot's name. */
const BOT_THREAD_INDENT = NAME_START - TREE_ROW_START;
/** The tree's geometry from a row's edge, which follows from the avatar.
 *  NavigationPanel.css adds the row's own inset (`--nav-row-inset`). */
const TREE_STYLE = {
  '--bot-tree-spine': `${TREE_SPINE}px`,
  '--bot-tree-row-start': `${TREE_ROW_START}px`,
} as CSSProperties;
/** The sidebar row wakes its avatar, not only the button holding it. */
const WAKES = { [BOT_WAKE_ATTR]: '' };
/** The most the server lists in one read. */
const BOT_THREADS_MAX = 100;
/** A finger's box for the chevron and the options, kept to the room they
 *  have: 39px between their centres. The row is taller than a finger. */
const TAP_ROOM = '[--tap-target-w:38px]';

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
  const { botThreadsIn } = useNavPrefs();
  const grouped = botThreadsIn !== 'workspace';
  const [creating, setCreating] = useState(false);
  const titleId = useId();
  // A bot's settings page and its calls select its row as its conversation does.
  const ownSettingsId = useMatch('/chat/bots/:botId')?.params.botId;
  const sharedSettingsId = useMatch('/chat/workspace-bots/:botId')?.params.botId;
  const callsBotId = useMatch('/chat/bots/:botId/calls')?.params.botId;
  const pageBotId = ownSettingsId ?? sharedSettingsId ?? callsBotId ?? null;
  const routeWorkspaceId = useMatch('/chat/:workspaceId')?.params.workspaceId;
  const { openThread } = useRemoveThread(currentThreadId);
  const openThreadAndClose = useCallback((wsId: string, threadId: string) => {
    openThread(wsId, threadId);
    onPicked?.();
  }, [openThread, onPicked]);

  const current = useSettledThread(currentThreadId);
  const owner = current === undefined ? undefined
    : current?.bot_role === 'work' ? current.bot_id ?? null : null;
  const { revealedBot, foldedByHand } = useRevealedBot(currentThreadId, owner);
  // The open thread its bot's list pages to. The list holds active threads
  // only, so an archived one is not: paging would read up to 100 for nothing.
  const revealThreadId = owner && !current?.archived_at ? currentThreadId : null;

  // The avatars' drawing loads while the list does, not after it.
  useEffect(preloadBotAvatar, []);

  // The list is whole, so a fold of a bot no longer in it is of a deleted bot.
  useEffect(() => {
    if (bots) keepBotFolds(bots.map((bot) => bot.bot_id));
  }, [bots]);

  // The first few, and past them the bot open (or the one whose handed-off
  // thread is), any at work or waiting, and any the list has yet to catch up
  // with: a turn's end reaches the run states before the list puts it first.
  const allShown = useAllBotsShown();
  const { busy, behind } = useBotsAtWork(bots);
  const isCurrentBot = (bot: Bot) =>
    (!!bot.thread_id && bot.thread_id === currentThreadId)
    // The work behind a call to it, open as a thread.
    || (!!current?.bot_chat && conversationBotId(current) === bot.bot_id)
    || bot.bot_id === pageBotId;
  const kept = (bot: Bot) => isCurrentBot(bot)
    || (grouped && bot.bot_id === owner)
    || (!!bot.thread_id && (busy.has(bot.thread_id) || behind.has(bot.thread_id)));
  const listedFirst = (bots ?? []).filter((bot, i) => i < BOTS_SHOWN || kept(bot));
  const listed = allShown ? bots ?? [] : listedFirst;
  const unlisted = (bots?.length ?? 0) - listed.length;
  const canShowFewer = allShown && listedFirst.length < (bots?.length ?? 0);

  const openCreate = () => setCreating(true);
  const showCreated = () => {
    setSectionFolded('bots', false);
    onPicked?.();
  };

  return (
    <NavTreeContext.Provider value={navTree}>
      <section
        ref={rootRef}
        aria-labelledby={titleId}
        data-testid="sidebar-bots"
      >
        <NavSectionHeader section="bots" title={t('nav.bots.title')} titleId={titleId} showsWaiting>
          <NavSectionAction icon={Plus} label={t('nav.bots.new')} onClick={openCreate} />
          {!!bots?.length && <BotDisplayOptions />}
        </NavSectionHeader>
        {/* It leads the workspace tree's own scroll (NavigationPanel's
            `lead`), in the sidebar as in the phone's drawer, so its rows sit
            on that panel's surface and scroll with the workspaces. */}
        <NavSectionFold section="bots">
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
            <>
              {listed.map((bot) => (
                <BotRow
                  key={bot.bot_id}
                  bot={bot}
                  isCurrent={isCurrentBot(bot)}
                  behind={!!bot.thread_id && behind.has(bot.thread_id)}
                  currentThreadId={currentThreadId}
                  revealThreadId={owner === bot.bot_id ? revealThreadId : null}
                  revealed={revealedBot === bot.bot_id}
                  onFolded={foldedByHand}
                  grouped={grouped}
                  onOpenThread={openThreadAndClose}
                  onPicked={onPicked}
                />
              ))}
              {/* The list's own control keeps to the avatars' column, so it
                  reads apart from a bot's "Show N more", which ends its threads
                  in the names' column. */}
              {(unlisted > 0 || canShowFewer) && (
                <button
                  type="button"
                  data-testid="bots-more"
                  data-nav-key="show-more"
                  className="nav-panel-row"
                  style={{ paddingLeft: ROW_PAD, gap: AVATAR_GAP, minHeight: MORE_HEIGHT }}
                  aria-expanded={allShown}
                  onClick={() => setAllBotsShown(!allShown)}
                >
                  <span className="flex shrink-0 justify-center" style={{ width: AVATAR_SIZE }}>
                    <ChevronsDown className={cn('h-3.5 w-3.5', allShown && 'rotate-180')} style={{ color: 'var(--color-text-tertiary)' }} />
                  </span>
                  <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                    {allShown ? t('nav.bots.showFewer') : t('nav.bots.moreBots', { count: unlisted })}
                  </span>
                </button>
              )}
            </>
          )}
        </NavSectionFold>
        <MountOnceOpen open={creating}>
          <CreateBotDialog
            open={creating}
            onOpenChange={setCreating}
            onCreated={showCreated}
            // A bot made from inside a shared workspace starts out as that workspace's.
            workspaceId={current?.workspace_id ?? routeWorkspaceId ?? null}
          />
        </MountOnceOpen>
      </section>
    </NavTreeContext.Provider>
  );
}

/**
 * The bot whose threads show over its fold, since the person opened one of
 * them: until they open something else, or fold it (`foldedByHand`), which
 * holds through its other threads. The thread already open as the section
 * mounts (a reload, the phone's drawer) was not opened now, so it reveals
 * nothing. `owner` is the open thread's bot, null for none, and undefined
 * while the thread is still read, which changes nothing.
 */
function useRevealedBot(threadId: string | null, owner: string | null | undefined) {
  const [mountedOn] = useState(threadId);
  const [seen, setSeen] = useState<{ owner: string | null; opened: boolean; folded: boolean }>({ owner: null, opened: false, folded: false });
  const opened = seen.opened || threadId !== mountedOn;
  if (owner !== undefined && (owner !== seen.owner || opened !== seen.opened)) {
    setSeen({ owner, opened, folded: owner === seen.owner && seen.folded });
  }
  const foldedByHand = useCallback((botId: string) => {
    setSeen((was) => (was.owner === botId ? { ...was, folded: true } : was));
  }, []);
  return { revealedBot: seen.opened && !seen.folded ? seen.owner : null, foldedByHand };
}

interface BotRowProps {
  bot: Bot;
  isCurrent: boolean;
  /** Its turn has ended and the list has not caught up: it reads as at work. */
  behind: boolean;
  currentThreadId: string | null;
  /** The open thread, when it is one this bot handed work to: its list pages
   *  until it shows. */
  revealThreadId: string | null;
  /** Shown open for that thread, whatever its fold. */
  revealed: boolean;
  /** The person folded it. */
  onFolded: (botId: string) => void;
  grouped: boolean;
  onOpenThread: (wsId: string, threadId: string) => void;
  onPicked?: () => void;
}

const BotRow = memo(function BotRow({ bot, isCurrent, behind, currentThreadId, revealThreadId, revealed, onFolded, grouped, onOpenThread, onPicked }: BotRowProps) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const isMobile = useIsMobile();
  const { kit } = useNavTree();
  const conversation = useBotConversation(bot.thread_id);
  const runState = useBotTurnState(bot.thread_id);
  const turnState = behind && runState === 'idle' ? 'working' : runState;
  const locale = useLocale();
  const now = useNow();
  const lastAt = bot.last_message?.at ? Date.parse(bot.last_message.at) : NaN;
  const when = Number.isNaN(lastAt) ? '' : clockOrDate(lastAt, locale, now);
  const [menuOpen, setMenuOpen] = useState(false);
  // A workspace's bot: its avatar carries its workspace, and only those who
  // may change it have its settings. Its chat here is the person's own with
  // it, and the work it hands off is nobody's here.
  const shared = bot.shared ?? null;
  const ownerFace = shared ? { name: shared.workspace_name, avatarUrl: null } : null;
  const livesIn = shared && (shared.workspace_name ?? t('nav.bots.unnamedWorkspace'));
  const label = livesIn ? t('nav.bots.sharedTitle', { name: bot.name, workspace: livesIn }) : bot.name;
  const openChat = useOpenBotChat(onOpenThread);
  const settingsPath = botSettingsPathOf(bot);
  const openSettings = () => {
    if (!settingsPath) return;
    navigate(settingsPath);
    onPicked?.();
  };
  const optionsLabel = t('nav.bots.options', { name: bot.name });
  const listsThreads = grouped && !shared;

  // The row and its list read one query. Folded, it keeps to the first
  // three, which it shows again when it opens: already read, so the chevron
  // and the focus on it stay put as it opens.
  const folded = useBotFolded(bot.bot_id) && !revealed;
  const [limit, setLimit] = useState(BOT_THREADS_SHOWN);
  if (folded && limit !== BOT_THREADS_SHOWN) setLimit(BOT_THREADS_SHOWN);
  const { botThreadsOrder } = useNavPrefs();
  const { data, isFetching } = useBotThreads(
    bot.bot_id, limit, botThreadsOrder === 'activity' ? 'updated_at' : 'created_at', listsThreads,
  );
  // The open thread, past the first few, pages the list until it shows, as
  // a workspace's folder does for its threads; the server lists 100 at most.
  // One step per page landed: a page still on its way shows the shorter
  // previous one.
  if (
    revealThreadId && listsThreads && !folded && data && !isFetching
    && data.threads.length === limit && data.total > limit && limit < BOT_THREADS_MAX
    && !data.threads.some((thread) => thread.thread_id === revealThreadId)
  ) {
    setLimit(Math.min(limit + BOT_THREADS_PAGE, BOT_THREADS_MAX));
  }
  // Only a list with something in it folds; a folded one can always open.
  const foldable = listsThreads && (folded || !!data?.threads.length);
  const listId = useId();
  const listRef = useRef<HTMLDivElement>(null);
  const chevronRef = useRef<HTMLButtonElement>(null);
  const foldLabel = t(folded ? 'nav.bots.showThreads' : 'nav.bots.hideThreads', { name: bot.name });
  const toggleFold = () => {
    // Focus in the rows would leave with them.
    if (!folded && listRef.current?.contains(document.activeElement)) chevronRef.current?.focus();
    setBotFolded(bot.bot_id, !folded);
    if (!folded) onFolded(bot.bot_id);
  };
  // The name opens the bot's chat and leaves its threads folded or not, as
  // the person set them; on the chat already open, there is nothing to open,
  // so it folds and unfolds them as a workspace's name does.
  const nameFolds = !!bot.thread_id && !!bot.thread_workspace_id && bot.thread_id === currentThreadId && foldable;
  const openRow = () => {
    // A touch long-press opens the menu; the tap that ends it opens nothing.
    if (menuOpen) return;
    // A workspace bot the person has no chat with yet gets one now.
    if (!bot.thread_id || !bot.thread_workspace_id) {
      if (!openChat(bot)) openSettings();
      else onPicked?.();
      return;
    }
    if (nameFolds) return toggleFold();
    onOpenThread(bot.thread_workspace_id, bot.thread_id);
  };
  // A phone's row carries no buttons, so a long press holds what the chevron
  // and the options do elsewhere. A row with nothing to offer has no menu.
  const hasMenu = !!settingsPath || (isMobile && foldable);
  const menuItems = (menu: NavMenu) => {
    const { Item } = NAV_MENU_PARTS[menu];
    return (<>
      {isMobile && foldable && (
        <Item onSelect={toggleFold}>
          <ChevronRight className={cn('h-4 w-4', !folded && 'rotate-90')} />
          {foldLabel}
        </Item>
      )}
      {settingsPath && (
        <Item onSelect={openSettings}>
          <Settings2 className="h-4 w-4" />
          {t('nav.bots.settings')}
        </Item>
      )}
    </>);
  };

  return (
    <div role="group" aria-label={label} data-bot-id={bot.bot_id} data-shared={shared ? 'workspace' : undefined}>
      <ContextMenu onOpenChange={setMenuOpen}>
        <ThreadHoverCard thread={conversation} title={label} disabled={menuOpen}>
          <ContextMenuTrigger asChild disabled={!hasMenu}>
            <div className={cn('nav-panel-row relative', isCurrent && 'nav-panel-row-active', menuOpen && 'is-menu-open')} style={{ paddingLeft: ROW_PAD, minHeight: ROW_HEIGHT }} {...WAKES}>
              <button
                type="button"
                data-testid="bot-row"
                data-thread-title=""
                data-nav-key={`bot:${bot.bot_id}`}
                className="flex min-w-0 flex-1 items-center self-stretch text-left"
                style={{ gap: AVATAR_GAP }}
                aria-current={isCurrent ? 'page' : undefined}
                aria-expanded={nameFolds ? !folded : undefined}
                onClick={openRow}
              >
                <OwnedBotAvatar name={bot.name} owner={ownerFace} mine={!shared} size={AVATAR_SIZE} look={bot.settings?.avatar} state={turnState} />
                <span className="flex min-w-0 flex-1 flex-col">
                  <span className="flex min-w-0 items-baseline gap-2">
                    <span
                      className="text-sm font-medium truncate"
                      style={{ color: isCurrent ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
                    >
                      {bot.name}
                    </span>
                    {livesIn && (
                      <span data-testid="bot-row-workspace" className="min-w-0 shrink-[3] truncate text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                        {t('nav.bots.livesIn', { workspace: livesIn })}
                      </span>
                    )}
                    {when && (
                      <span className="ml-auto shrink-0 text-xs tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>
                        {when}
                      </span>
                    )}
                  </span>
                  <BotRowLine bot={bot} state={turnState} />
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
                  a workspace row's do; a bot has no new-thread button, so the
                  chevron sits beside the options. A phone has no hover: its
                  row keeps the room for the last words, a long press opens
                  the same menu, and the buttons stay for a screen reader. */}
              <div className={isMobile ? 'sr-only' : 'nav-panel-row-actions'}>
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
                {hasMenu && <div className="flex shrink-0 items-center gap-0.5">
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
                </div>}
              </div>
            </div>
          </ContextMenuTrigger>
        </ThreadHoverCard>
        <ContextMenuContent>
          {menuItems('context')}
        </ContextMenuContent>
      </ContextMenu>
      {listsThreads && (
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

/**
 * A bot row's second line: what its turn is doing while one runs or waits on
 * the person, else the last words of its chat, the person's marked as theirs,
 * else what the bot does, else that it has nothing yet. A workspace bot's row
 * reads the person's own chat with it, so it reads as their own bot's does.
 */
function BotRowLine({ bot, state }: { bot: Bot; state: BotCharacterState }) {
  const { t } = useTranslation();
  const last = bot.last_message;
  const text = state === 'working' ? t('nav.bots.working')
    : state === 'waiting' ? t('nav.bots.waiting')
    : last ? (last.author === 'user' ? t('nav.bots.you', { text: last.text }) : last.text)
    : bot.description || t('nav.bots.noMessages');
  return (
    <span data-testid="bot-row-line" className="truncate text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
      {text}
    </span>
  );
}

/** The threads a bot handed work to, newest first, each an ordinary thread row. */
function BotThreads({ botId, page, isFetching, onMore, currentThreadId, isMobile, onOpenThread }: {
  botId: string;
  /** Its bot row's read of them. */
  page: ThreadsResponse | undefined;
  isFetching: boolean;
  /** Asks for the first this many. */
  onMore: (limit: number) => void;
  currentThreadId: string | null;
  isMobile: boolean;
  onOpenThread: (wsId: string, threadId: string) => void;
}) {
  const { t } = useTranslation();
  const threads = page?.threads ?? [];
  const more = Math.max(0, (page?.total ?? 0) - threads.length);
  const actions = useNavThreadActions();
  if (!threads.length) return null;
  return (
    <div data-testid="bot-threads" className="bot-tree" style={TREE_STYLE}>
      {threads.map((thread) => (
        <div key={thread.thread_id} className="bot-tree-item">
          <ThreadTreeRow
            wsId={thread.workspace_id}
            thread={thread}
            isCurrentThread={thread.thread_id === currentThreadId}
            isMobile={isMobile}
            indent={BOT_THREAD_INDENT}
            statePlacement="end"
            onNavigateThread={onOpenThread}
            onShowInWorkspace={revealInWorkspace}
            onArchiveThread={actions.onArchiveThread}
            onRenameThread={actions.onRenameThread}
            onShareThread={actions.onShareThread}
            onDeleteThread={actions.onDeleteThread}
          />
        </div>
      ))}
      {/* Up to the server's one-read most. Older ones are reached from search,
          or from their workspace where its list holds them (Workspace or Both). */}
      {more > 0 && threads.length < BOT_THREADS_MAX && (
        <div className="bot-tree-item">
          <button
            type="button"
            data-nav-key={`bot:${botId}:more`}
            className="nav-panel-row"
            style={{ paddingLeft: BOT_THREAD_INDENT }}
            disabled={isFetching}
            onClick={() => onMore(Math.min(threads.length + BOT_THREADS_PAGE, BOT_THREADS_MAX))}
          >
            <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('nav.bots.showMore', { count: more })}
            </span>
          </button>
        </div>
      )}
    </div>
  );
}
