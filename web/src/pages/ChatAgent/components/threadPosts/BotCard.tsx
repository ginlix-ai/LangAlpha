/**
 * Who a bot in a shared chat is. Another person's: its name and handle, its
 * owner (picture, full name, and email where the workspace's member list gives
 * it, which tells apart two people of one name), who can call it and where it
 * is. A workspace's has no person behind it: one line says which workspace
 * it lives in, whose credits a call spends and whose memory it works with,
 * then where it is, or why it cannot be called here, with a link to the viewer's own chat with it for a viewer its
 * workspace reaches. The
 * viewer's own needs none of that: its name and handle and a link to its own
 * chat. A bot's description and settings are its owner's instructions to it,
 * so the card never shows them.
 *
 * Opened by hover and by keyboard focus, as a hover card is, and by a tap on
 * a touch screen, which has no hover: a tap toggles it, a tap elsewhere
 * closes it, and a scroll that starts on the trigger is no tap.
 */
import { useContext, useRef, useState, type ReactElement } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import { HoverCard, HoverCardContent, HoverCardTrigger } from '@/components/ui/hover-card';
import { PersonAvatar } from '@/components/organization/PersonAvatar';
import { BotAvatar } from '../bots/BotAvatar';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { botChatPath } from '../../utils/chatRoutes';
import { useOpenBotChat } from '../bots/useOpenBotChat';
import { unavailableKey } from './botUnavailable';
import { botWhere, ChatBotsContext, currentRef, isWorkspaceBot, type BotRef, type BotWhere } from './chatBots';

const OPEN_DELAY_MS = 350;
const CLOSE_DELAY_MS = 120;
/** A tap that lands this soon after the card was dismissed is the tap that
 *  dismissed it, on the trigger: it closes the card rather than opening it again. */
const TAP_AFTER_DISMISS_MS = 400;

const WHERE_KEY: Record<Exclude<BotWhere, null>, string> = {
  chat: 'bots:threadPost.card.inThisChat',
  workspace: 'bots:threadPost.card.inWorkspace',
  gone: 'bots:threadPost.card.notHere',
  deleted: 'bots:threadPost.card.deleted',
};


const OPEN_CHAT = 'tap-target w-fit rounded-sm text-xs font-medium text-(--color-text-primary) underline decoration-(--color-text-quaternary) underline-offset-[3px] outline-hidden hover:decoration-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-ring';

/** The card's contents, apart so they can be read without a pointer. */
export function BotCardBody({ bot, onOpenChat }: { bot: BotRef; onOpenChat?: () => void }) {
  const { t } = useTranslation();
  const view = useContext(SharedThreadContext);
  const dir = useContext(ChatBotsContext);
  const now = currentRef(dir, bot);
  const where = botWhere(dir, bot);
  const ownerId = bot.owner.userId;
  const yours = !!view && view.me.userId === ownerId;
  const shared = isWorkspaceBot(now) || isWorkspaceBot(bot);
  const ownerName = bot.owner.name ?? now.owner.name ?? view?.names[ownerId] ?? null;
  const email = view?.emails?.[ownerId] ?? null;
  const seated = bot.botId ? dir?.seated.get(bot.botId) : undefined;
  // A workspace's bot listed here that this chat may not reach, and why.
  const unavailable = !!shared && !!seated && !seated.callable;
  // The viewer's own, or a workspace's bot they reach, which their bots list holds too.
  const own = (yours || shared) && bot.botId ? dir?.mine?.get(bot.botId) : undefined;
  const deleted = where === 'deleted';
  const openChat = useOpenBotChat();
  return (
    <div className="flex min-w-0 flex-col gap-3" data-testid="bot-card">
      <div className="flex min-w-0 items-center gap-2.5">
        <BotAvatar name={now.name} size={32} look={now.avatar} />
        <div className="flex min-w-0 flex-col">
          <span className="truncate text-sm font-medium leading-5 text-(--color-text-primary)" data-testid="bot-card-name">{now.name}</span>
          {now.handle && <span className="truncate font-mono text-xs leading-4 text-(--color-text-tertiary)">@{now.handle}</span>}
        </div>
      </div>
      {shared ? !deleted && (
        <p className="border-t border-(--color-border-muted) pt-3 text-xs leading-4 text-(--color-text-secondary)" data-testid="bot-card-shared">
          {t('bots:threadPost.card.shared', { workspace: ownerName || t('sharedWorkspace.someone') })}
        </p>
      ) : !yours && (
        <div className="flex min-w-0 items-center gap-2.5 border-t border-(--color-border-muted) pt-3" data-testid="bot-card-owner">
          <PersonAvatar name={ownerName} email={email} avatarUrl={view?.avatars[ownerId] ?? null} size={24} />
          <div className="flex min-w-0 flex-col">
            <span className="truncate text-[0.8125rem] leading-5 text-(--color-text-primary)">{ownerName || t('sharedWorkspace.someone')}</span>
            {email && <span className="truncate text-xs leading-4 text-(--color-text-tertiary)" data-testid="bot-card-email">{email}</span>}
          </div>
        </div>
      )}
      {(!yours || deleted) && (
        <ul className="flex flex-col gap-1 text-xs leading-4 text-(--color-text-secondary)">
          {/* Who calls it, while it can be called here; a workspace bot's line said so. */}
          {!shared && where !== 'deleted' && where !== 'gone' && (
            <li data-testid="bot-card-callers">
              {t(
                seated?.callable ? 'bots:threadPost.card.othersMayCall' : 'bots:threadPost.card.onlyOwner',
                { owner: ownerName || t('sharedWorkspace.someone') },
              )}
            </li>
          )}
          {/* A workspace's bot missing from the chat's list is one for others: a workspace the viewer is not in. */}
          {where && !unavailable && (
            <li data-testid="bot-card-where">
              {shared && where === 'gone'
                ? t('bots:threadPost.card.sharedForOthers', { workspace: ownerName || t('sharedWorkspace.someone') })
                : t(WHERE_KEY[where])}
            </li>
          )}
          {unavailable && (
            <li data-testid="bot-card-unavailable">
              {t(unavailableKey(seated?.unavailable), { workspace: ownerName || t('sharedWorkspace.someone') })}
            </li>
          )}
        </ul>
      )}
      {own && !deleted && (own.thread_id || !own.shared ? (
        <Link
          to={botChatPath(own)}
          state={{ workspaceId: own.thread_workspace_id }}
          onClick={onOpenChat}
          className={OPEN_CHAT}
          data-testid="bot-card-open-chat"
        >
          {t('bots:threadPost.card.openChat')}
        </Link>
      ) : (
        // A workspace bot the viewer has no chat with yet: opening makes one.
        <button
          type="button"
          onClick={() => { onOpenChat?.(); openChat(own); }}
          className={OPEN_CHAT}
          data-testid="bot-card-open-chat"
        >
          {t('bots:threadPost.card.openChat')}
        </button>
      ))}
    </div>
  );
}

/** The card around its trigger: `children`, one element that takes a ref and
 *  the trigger's props (a button). */
export function BotCard({ bot, children, align = 'start' }: {
  bot: BotRef;
  children: ReactElement;
  align?: 'start' | 'center' | 'end';
}) {
  const [open, setOpen] = useState(false);
  const touch = useRef(false);
  const dismissedAt = useRef(-Infinity);
  return (
    <HoverCard
      open={open}
      onOpenChange={(next) => {
        if (!next) dismissedAt.current = performance.now();
        setOpen(next);
      }}
      openDelay={OPEN_DELAY_MS}
      closeDelay={CLOSE_DELAY_MS}
    >
      <HoverCardTrigger
        asChild
        onPointerDown={(e) => { touch.current = e.pointerType === 'touch'; }}
        // A tap focuses the trigger on some phones; the tap's click decides.
        onFocus={(e) => { if (touch.current) e.preventDefault(); }}
        onClick={() => {
          if (!touch.current) return;
          if (!open && performance.now() - dismissedAt.current < TAP_AFTER_DISMISS_MS) return;
          setOpen(!open);
        }}
      >
        {children}
      </HoverCardTrigger>
      <HoverCardContent
        side="bottom"
        align={align}
        sideOffset={6}
        collisionPadding={8}
        className="w-72 max-w-[calc(100vw-16px)] rounded-xl border-(--color-border-muted) p-3 shadow-(--shadow-card)"
      >
        <BotCardBody bot={bot} onOpenChat={() => setOpen(false)} />
      </HoverCardContent>
    </HoverCard>
  );
}
