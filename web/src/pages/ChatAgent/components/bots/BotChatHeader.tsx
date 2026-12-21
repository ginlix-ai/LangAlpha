import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link, useNavigate } from 'react-router';
import { AtSign, Check, ChevronDown, Copy, Lock, MessageCircle, MoreHorizontal, Settings2, Share2 } from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { copyWithToast } from '@/lib/clipboard';
import { Popover, PopoverAnchor, PopoverClose, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { ThreadSharePopoverContent } from '../ShareButton';
import { botCallsPath, botSettingsPathOf } from '../../utils/chatRoutes';
import { BotAvatar, type BotAvatarProps } from './BotAvatar';
import { useBotReachLine } from './useBotReachLine';
import { useBotChatMotion, type BotMotionTurn } from './useBotChatMotion';
import { mayShareBotChat } from '@/lib/bots';
import type { Bot } from '@/types/bots';
import { useOpenBotChat } from './useOpenBotChat';

/** What of a bot is on screen: the viewer's chat with it, the calls to a
 *  workspace's, or the work behind some of those calls. */
export type BotSide = 'chat' | 'calls' | 'work';

/** One side of a workspace bot's switch. */
interface BotSideChoice {
  key: 'chat' | 'calls';
  label: string;
  icon: typeof AtSign;
  /** The side open now; neither is while the work behind a call is. */
  current: boolean;
  open: () => void;
}

/**
 * The switch between a workspace bot's two sides that every member of its
 * workspace has: their own chat with it (made on the first ask) and the calls
 * to it from group chats. Nothing for a person's own bot, nor while the bot
 * is unknown.
 */
function useSideSwitch(bot: Bot | undefined, side: BotSide): BotSideChoice[] | null {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const openChat = useOpenBotChat();
  if (!bot?.shared) return null;
  return [
    { key: 'chat', label: t('bots:chat.yourChat'), icon: MessageCircle, current: side === 'chat', open: () => { if (side !== 'chat') openChat(bot); } },
    { key: 'calls', label: t('bots:chat.calls'), icon: AtSign, current: side === 'calls', open: () => { if (side !== 'calls') navigate(botCallsPath(bot.bot_id)); } },
  ];
}

/**
 * The middle column yields to the controls on narrow chat panes. For a
 * workspace's bot, its workspace takes the place of where it works, settings
 * show only to those who may change it, and everyone moves between their
 * own chat with it and the calls to it here (`side`).
 */
export function BotChatTitle({ bot, name, isMobile, onScrollToTop, playArea, side = 'chat', ...turn }: BotMotionTurn & {
  playArea?: BotAvatarProps['playArea'];
  bot: Bot | undefined;
  name: string;
  isMobile: boolean;
  onScrollToTop: () => void;
  side?: BotSide;
}) {
  const { t } = useTranslation();
  const reachLine = useBotReachLine(bot);
  const shared = bot?.shared ?? null;
  const ownerLine = shared ? t('bots:chat.inWorkspace', { workspace: shared.workspace_name ?? t('bots:shared.thisWorkspace') }) : null;
  const reach = ownerLine ?? reachLine;
  const settingsPath = bot ? botSettingsPathOf(bot) : null;
  const sides = useSideSwitch(bot, side);
  const state = useBotChatMotion(turn);
  const action = 'tap-target flex w-full pointer-coarse:min-h-[44px] items-center gap-2 rounded-sm px-2.5 row-inset text-sm hover:bg-(--color-border-muted) focus-visible:bg-(--color-border-muted)';
  return (
    <Popover>
      <PopoverAnchor asChild>
        <div
          data-bot-title=""
          className="flex h-11 min-w-0 max-w-full items-center justify-self-center gap-2 rounded-full border border-(--color-border-muted) bg-card pl-2 pr-3"
        >
          <BotAvatar
            name={name}
            size={32}
            look={bot?.settings?.avatar}
            liveLabels={{ pat: t('bots:chat.pat', { name }), recall: t('bots:chat.recall', { name }) }}
            playArea={playArea}
            state={state}
          />
          <div className="min-w-0">
            <h1 className="title-font truncate text-sm font-semibold leading-5 text-(--color-text-primary)">
              {isMobile ? (
                <button type="button" className="block max-w-full truncate text-left" title={t('chatView:chat.scrollToTop')} onClick={onScrollToTop}>
                  {name}
                </button>
              ) : bot ? (
                <PopoverTrigger asChild>
                  <button type="button" className="tap-target flex max-w-full items-center gap-1.5 pointer-coarse:min-h-[44px] pointer-coarse:min-w-[44px]">
                    <span className="truncate">{name}</span>
                    <ChevronDown className="size-3.5 shrink-0 text-(--color-text-tertiary)" />
                  </button>
                </PopoverTrigger>
              ) : name}
            </h1>
            {bot && isMobile && (
              <div className="truncate text-xs leading-4 text-(--color-text-tertiary)">
                @{bot.handle}
                {ownerLine && <span data-testid="bot-chat-owner"><span aria-hidden="true"> · </span>{ownerLine}</span>}
              </div>
            )}
          </div>
        </div>
      </PopoverAnchor>
      {bot && !isMobile && (
        <PopoverContent
          aria-label={t('nav.bots.options', { name })}
          className="w-56 p-1"
          sideOffset={6}
        >
          <div className="mb-1 border-b border-(--color-border-muted) px-2.5 py-2">
            <div className="truncate text-sm font-medium">@{bot.handle}</div>
            {reach && <div className="text-xs text-(--color-text-tertiary)" data-testid={ownerLine ? 'bot-chat-owner' : undefined}>{reach}</div>}
          </div>
          {sides && (
            <div role="group" aria-label={t('bots:chat.threadSwitch')} data-testid="bot-thread-switch" className="mb-1 border-b border-(--color-border-muted) pb-1">
              {sides.map((choice) => (
                <PopoverClose asChild key={choice.key}>
                  <button
                    type="button"
                    className={action}
                    aria-current={choice.current ? 'page' : undefined}
                    data-testid={`bot-thread-${choice.key}`}
                    onClick={choice.open}
                  >
                    <choice.icon className="size-4" />
                    <span className="min-w-0 flex-1 truncate text-left">{choice.label}</span>
                    {choice.current && <Check aria-hidden="true" className="size-4 text-(--color-text-tertiary)" />}
                  </button>
                </PopoverClose>
              ))}
            </div>
          )}
          {settingsPath && (
            <PopoverClose asChild>
              <Link className={action} to={settingsPath}>
                <Settings2 className="size-4" />
                {t('bots:settings.open')}
              </Link>
            </PopoverClose>
          )}
          <PopoverClose asChild>
            <button
              type="button"
              className={action}
              onClick={() => copyWithToast(`@${bot.handle}`, t('chat.threadHandle.copied'), t('chat.threadHandle.copyFailed'))}
            >
              <Copy className="size-4" />
              {t('chat.threadHandle.copy')}
            </button>
          </PopoverClose>
        </PopoverContent>
      )}
    </Popover>
  );
}

/**
 * A phone's header for a bot's chat holds its two actions of its own, the
 * bot's settings and sharing, in one menu, so it carries as many buttons as an
 * ordinary thread's and the name keeps the room it needs. Share opens its
 * popover from the menu's button, as the button of its own would. A
 * workspace bot's settings are for those who may change it
 * (`botSettingsPathOf`); every member goes between their chat with it and the
 * calls to it here; it is never shared by link. With none of these there is
 * no menu.
 */
export function BotHeaderMenu({ bot, name, threadId, workspaceId, side = 'chat' }: {
  /** Unknown until the bots list has it: then it offers nothing but sharing
   *  a thread that turns out to be the person's own bot's. */
  bot: Bot | undefined;
  name: string;
  threadId: string | null;
  workspaceId: string | null;
  side?: BotSide;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const [sharing, setSharing] = useState(false);
  const settingsPath = bot ? botSettingsPathOf(bot) : null;
  const shareId = mayShareBotChat({ bot }) ? threadId : null;
  const sides = useSideSwitch(bot, side);
  // The menu hands focus back to its button as it closes; the share popover
  // opening from it takes focus instead.
  const toShare = useRef(false);
  const label = t('nav.bots.options', { name });
  if (!settingsPath && !shareId && !sides) return null;
  const trigger = (
    <DropdownMenuTrigger asChild>
      <button
        type="button"
        className="p-2 rounded-md transition-colors hover:bg-(--color-border-muted)"
        style={{ color: 'var(--color-text-primary)', backgroundColor: sharing ? 'var(--color-border-muted)' : undefined }}
        title={label}
        aria-label={label}
      >
        <MoreHorizontal className="h-5 w-5" />
      </button>
    </DropdownMenuTrigger>
  );
  return (
    <DropdownMenu modal={false}>
      {shareId ? (
        <Popover open={sharing} onOpenChange={setSharing}>
          <PopoverAnchor asChild>{trigger}</PopoverAnchor>
          <ThreadSharePopoverContent threadId={shareId} workspaceId={workspaceId} botConversation />
        </Popover>
      ) : trigger}
      <DropdownMenuContent
        align="end"
        sideOffset={4}
        onCloseAutoFocus={(event) => {
          if (!toShare.current) return;
          toShare.current = false;
          event.preventDefault();
          setSharing(true);
        }}
      >
        {sides?.map((choice) => (
          <DropdownMenuItem
            key={choice.key}
            onSelect={choice.open}
            aria-current={choice.current ? 'page' : undefined}
            data-testid={`bot-thread-${choice.key}`}
          >
            <choice.icon className="h-4 w-4" />
            <span className="min-w-0 flex-1 truncate">{choice.label}</span>
            {choice.current && <Check aria-hidden="true" className="h-4 w-4 text-(--color-text-tertiary)" />}
          </DropdownMenuItem>
        ))}
        {sides && (settingsPath || shareId) && <DropdownMenuSeparator />}
        {settingsPath && (
          <DropdownMenuItem onSelect={() => navigate(settingsPath)}>
            <Settings2 className="h-4 w-4" />
            {t('bots:settings.open')}
          </DropdownMenuItem>
        )}
        {shareId && (
          <DropdownMenuItem onSelect={() => { toShare.current = true; }}>
            <Share2 className="h-4 w-4" />
            {t('filePanel:share.shareConversation')}
          </DropdownMenuItem>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/** Opens the bot's settings page, from its chat's header on a desktop: a
 *  phone's reaches it through `BotHeaderMenu`. None for a workspace bot the
 *  reader may not change, and none until the bots list says whose it is. */
export function BotSettingsButton({ bot }: { bot: Bot | undefined }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const label = t('bots:settings.open');
  const path = bot ? botSettingsPathOf(bot) : null;
  if (!path) return null;
  return (
    <button
      type="button"
      onClick={() => navigate(path)}
      className="p-1.5 rounded-[4px] transition-colors hover:bg-(--color-border-muted)"
      style={{ color: 'var(--color-text-primary)' }}
      title={label}
      aria-label={label}
    >
      <Settings2 className="h-4 w-4" />
    </button>
  );
}

/**
 * Under a workspace bot's composer, where the computer would be: the
 * person's own chat with it is theirs alone and runs on their credits, with
 * the files and memory it saves belonging to the workspace.
 */
export function SharedBotChatNote({ workspace }: { workspace: string | null }) {
  const { t } = useTranslation();
  const text = t('bots:chat.privateNote', { workspace: workspace ?? t('bots:shared.thisWorkspace') });
  return (
    <span className="flex min-w-0 items-center gap-1.5 px-1.5 py-0.5" data-testid="shared-bot-chat-note">
      <Lock aria-hidden="true" className="size-3.5 flex-none" />
      <span className="min-w-0 truncate" title={text}>{text}</span>
    </span>
  );
}
