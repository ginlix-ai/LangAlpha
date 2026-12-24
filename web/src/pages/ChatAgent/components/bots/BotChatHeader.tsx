import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link, useNavigate } from 'react-router';
import { ChevronDown, Copy, MoreHorizontal, Settings2, Share2 } from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { copyWithToast } from '@/lib/clipboard';
import { Popover, PopoverAnchor, PopoverClose, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { ThreadSharePopoverContent } from '../ShareButton';
import { botSettingsPath } from '../../utils/chatRoutes';
import { BotAvatar, type BotAvatarProps } from './BotAvatar';
import { useBotReachLine } from './useBotReachLine';
import { useBotChatMotion, type BotMotionTurn } from './useBotChatMotion';
import type { Bot } from '@/types/bots';

/** The middle column yields to the controls on narrow chat panes. */
export function BotChatTitle({ bot, name, isMobile, onScrollToTop, playArea, ...turn }: BotMotionTurn & {
  playArea?: BotAvatarProps['playArea'];
  bot: Bot | undefined;
  name: string;
  isMobile: boolean;
  onScrollToTop: () => void;
}) {
  const { t } = useTranslation();
  const reach = useBotReachLine(bot);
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
              <div className="truncate text-xs leading-4 text-(--color-text-tertiary)">@{bot.handle}</div>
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
            {reach && <div className="text-xs text-(--color-text-tertiary)">{reach}</div>}
          </div>
          <PopoverClose asChild>
            <Link className={action} to={botSettingsPath(bot.bot_id)}>
              <Settings2 className="size-4" />
              {t('bots:settings.open')}
            </Link>
          </PopoverClose>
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
 * popover from the menu's button, as the button of its own would.
 */
export function BotHeaderMenu({ botId, name, threadId, workspaceId }: {
  botId: string;
  name: string;
  threadId: string | null;
  workspaceId: string | null;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const [sharing, setSharing] = useState(false);
  // The menu hands focus back to its button as it closes; the share popover
  // opening from it takes focus instead.
  const toShare = useRef(false);
  const label = t('nav.bots.options', { name });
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
      {threadId ? (
        <Popover open={sharing} onOpenChange={setSharing}>
          <PopoverAnchor asChild>{trigger}</PopoverAnchor>
          <ThreadSharePopoverContent threadId={threadId} workspaceId={workspaceId} botConversation />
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
        <DropdownMenuItem onSelect={() => navigate(botSettingsPath(botId))}>
          <Settings2 className="h-4 w-4" />
          {t('bots:settings.open')}
        </DropdownMenuItem>
        {threadId && (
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
 *  phone's reaches it through `BotHeaderMenu`. */
export function BotSettingsButton({ botId }: { botId: string }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const label = t('bots:settings.open');
  return (
    <button
      type="button"
      onClick={() => navigate(botSettingsPath(botId))}
      className="p-1.5 rounded-[4px] transition-colors hover:bg-(--color-border-muted)"
      style={{ color: 'var(--color-text-primary)' }}
      title={label}
      aria-label={label}
    >
      <Settings2 className="h-4 w-4" />
    </button>
  );
}
