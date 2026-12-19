import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { MoreHorizontal, Settings2, Share2 } from 'lucide-react';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { Popover, PopoverAnchor } from '@/components/ui/popover';
import { ThreadSharePopoverContent } from '../ShareButton';
import { botSettingsPath } from '../../utils/chatRoutes';
import { BotAvatar } from './BotAvatar';
import { useBotReachLine } from './useBotReachLine';
import { useBotTurnState } from './useBotTurnState';
import { cn } from '@/lib/utils';
import type { Bot } from '@/types/bots';

const MONO = "'JetBrains Mono', 'Menlo', monospace";

/**
 * The chat header's title for a bot's conversation: its avatar, its name, its
 * handle and where it works. On a phone, as an ordinary thread's title there,
 * the name over the handle, the name scrolling the chat to its top; the avatar
 * gives its room to the name, which the header's actions leave little of.
 */
export function BotChatTitle({ bot, name, isMobile, onScrollToTop }: {
  bot: Bot | undefined;
  name: string;
  isMobile: boolean;
  onScrollToTop: () => void;
}) {
  const { t } = useTranslation();
  const reach = useBotReachLine(bot);
  const turnState = useBotTurnState(bot?.thread_id);
  const nameClass = 'min-w-0 max-w-full title-font text-[length:var(--cs-text-heading,1rem)] font-semibold tracking-[var(--cs-title-track,-0.01em)] whitespace-nowrap truncate';
  if (isMobile) {
    return (
      <div className="flex min-w-0 flex-col items-start">
        <h1 className={cn(nameClass, 'leading-5')} style={{ color: 'var(--color-text-primary)' }}>
          <button type="button" className="block max-w-full truncate text-left" title={t('chatView:chat.scrollToTop')} onClick={onScrollToTop}>
            {name}
          </button>
        </h1>
        {bot && (
          <span className="max-w-full truncate text-xs leading-4" style={{ fontFamily: MONO, color: 'var(--color-text-tertiary)' }}>
            @{bot.handle}
          </span>
        )}
      </div>
    );
  }
  return (
    <div className="flex min-w-0 items-center gap-2.5">
      <BotAvatar name={name} size={32} look={bot?.settings?.avatar} motion="live" state={turnState} />
      <h1 className={cn(nameClass, 'leading-6')} style={{ color: 'var(--color-text-primary)' }}>
        {name}
      </h1>
      {bot && (
        <span className="shrink-0 text-[0.8125rem]" style={{ fontFamily: MONO, color: 'var(--color-text-secondary)' }}>
          @{bot.handle}
        </span>
      )}
      {reach && (
        <span className="min-w-0 truncate text-[0.8125rem]" style={{ color: 'var(--color-text-tertiary)' }}>
          {reach}
        </span>
      )}
    </div>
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
