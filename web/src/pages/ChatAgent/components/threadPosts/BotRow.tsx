/**
 * A bot among the people of a group chat, as each place there draws one: its
 * avatar and name (and whose it is) on one line over what it said (`BotRow`), or flat, as comments are listed (`BotCommentFace`,
 * `BotCommentName`). Avatar and name each open its card; the name is the
 * keyboard's way there. `BotAtWork` is the row of a called bot still at work
 * on its answer, which lands in the same place.
 */
import { useContext, type HTMLAttributes, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Circle } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import { cn } from '@/lib/utils';
import type { ThreadPostCall } from '@/types/bots';
import { OwnedBotAvatar } from '../bots/OwnedBotAvatar';
import { ElapsedClock } from '../messageList/runCard';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { SENDER_GAP, SENDER_LINE, SENDER_NAME, SENDER_PICTURE_PX, useSenderPicturePx } from '../messageList/senderLayout';
import { BotCard } from './BotCard';
import { avatarNameOf, ChatBotsContext, currentRef, ownNameTwin, type BotRef } from './chatBots';
import '../bots/botSurface.css';
import '../bots/BotTurn.css';

export const TRIGGER = 'tap-target rounded-md outline-hidden focus-visible:ring-2 focus-visible:ring-ring';

/** A bot as the chat names it: its name and whose it is. */
function useNamedBot(bot: BotRef) {
  const { t } = useTranslation();
  const view = useContext(SharedThreadContext);
  const dir = useContext(ChatBotsContext);
  // As it was named when it posted; the card gives it as it is now.
  const name = bot.name || t('bots:threadPost.aBot');
  const yours = !!view && view.me.userId === bot.owner.userId;
  const face = {
    name: bot.owner.name ?? view?.names[bot.owner.userId] ?? null,
    avatarUrl: view?.avatars[bot.owner.userId] ?? null,
  };
  // Said for another person's bot; the viewer's own is told by carrying no
  // owner's badge, and in words to a screen reader.
  const owner = yours ? null : face.name ? t('bots:threadPost.ownersBot', { owner: face.name }) : null;
  // One person's two bots of one name: the handle tells which.
  const handle = bot.handle && ownNameTwin(dir, bot) ? bot.handle : null;
  const label = [name, handle && `@${handle}`, yours ? t('bots:threadPost.yourBot') : owner].filter(Boolean).join(', ');
  // Its look as it is now, the same for every viewer.
  const look = currentRef(dir, bot).avatar;
  // The character drawn from the name is drawn from the current one.
  const avatarName = avatarNameOf(dir, bot) || name;
  return { name, avatarName, yours, face, owner, handle, label, look };
}

/** Its avatar, the pointer's way to its card. */
export function BotCommentFace({ bot, size }: {
  bot: BotRef;
  /** A comment's picture, unless given. */
  size?: number;
}) {
  const { avatarName, yours, face, look } = useNamedBot(bot);
  const flat = useSenderPicturePx();
  const px = size ?? flat;
  return (
    <BotCard bot={bot}>
      <button
        type="button"
        tabIndex={-1}
        aria-hidden="true"
        className="shrink-0 cursor-default rounded-full outline-hidden"
        style={{ width: px, height: px }}
        data-testid="bot-post-avatar"
      >
        <OwnedBotAvatar name={avatarName} owner={face} mine={yours} size={px} look={look} />
      </button>
    </BotCard>
  );
}

export function BotCommentName({ bot }: { bot: BotRef }) {
  const { name, yours, owner, handle, label } = useNamedBot(bot);
  return (
    <BotCard bot={bot}>
      <button
        type="button"
        aria-label={label}
        className={cn(TRIGGER, 'flex max-w-full min-w-0 cursor-default items-baseline gap-2 text-start')}
        data-testid="bot-post-header"
      >
        <span className={cn(SENDER_NAME, name.length > 3 && 'min-w-[3ch]')} data-testid="bot-post-name" data-mine={yours || undefined}>{name}</span>
        {handle && <span className="min-w-0 shrink-[0.5] truncate font-mono text-xs text-(--color-text-tertiary)" data-testid="bot-post-handle">@{handle}</span>}
        {/* Gives way after the bot's name does: whose it is matters most here. */}
        {owner && <span className="min-w-0 shrink-[0.15] truncate text-xs text-(--color-text-tertiary)" data-testid="bot-post-owner">{owner}</span>}
      </button>
    </BotCard>
  );
}

/** A bot's row in the chat. One that `continues` its run has no line
 *  of its own and says its name to a screen reader only. */
export function BotRow({ bot, continues, children, ...rest }: {
  bot: BotRef;
  continues: boolean;
  children: ReactNode;
} & HTMLAttributes<HTMLDivElement> & { 'data-post-id'?: string; 'data-message-role'?: string; 'data-bot-post'?: string }) {
  const { label } = useNamedBot(bot);
  return (
    <div {...rest} className="flex items-start justify-start">
      <div className="flex max-w-[80%] min-w-0 flex-col items-start">
        {continues ? <span className="sr-only">{label}</span> : <div className={cn(SENDER_LINE, 'pb-1.5')}><BotCommentFace bot={bot} size={SENDER_PICTURE_PX} /><BotCommentName bot={bot} /></div>}
        {children}
      </div>
    </div>
  );
}

const refOf = ({ bot }: ThreadPostCall): BotRef => ({
  botId: bot.bot_id,
  name: bot.name,
  handle: bot.handle,
  owner: { userId: bot.owner?.user_id ?? '', name: bot.owner?.name ?? null, ...(bot.owner?.kind ? { kind: bot.owner.kind } : {}) },
  avatar: bot.avatar,
});

/** What a bot still at work says: that it works, or whom it waits for. */
function useWorkLabel(call: ThreadPostCall): string {
  const { t } = useTranslation();
  const { yours, face } = useNamedBot(refOf(call));
  if (call.state === 'working') return t('bots:live.working');
  if (yours) return t('bots:live.waiting');
  return t('bots:threadPost.waitingFor', { owner: face.name || t('sharedWorkspace.someone') });
}

/**
 * A called bot's sign of work, drawn as the live bubble of a bot's own chat
 * (`BotLiveBubble`) and never opened: the turn runs in the bot's chat, so
 * there are no steps here to list.
 */
function WorkBubble({ call }: { call: ThreadPostCall }) {
  const since = Date.parse(call.since);
  const waiting = call.state === 'waiting';
  const label = useWorkLabel(call);
  return (
    <div className="bot-live" data-bot-live="">
      <div className="bot-live-head" role="status">
        {waiting
          ? <Circle size={9} strokeWidth={2} aria-hidden className="shrink-0 text-(--color-text-quaternary)" />
          : <Loader size={12} className="shrink-0" style={{ color: 'var(--color-accent-primary)' }} />}
        <span className="min-w-0 flex-1 truncate">{label}</span>
        {Number.isFinite(since) && !waiting && (
          <span className="bot-live-meta" aria-hidden>
            {/* The clock in the meta's own size and ink (`.bot-live-meta`). */}
            <ElapsedClock startedAt={since} className="text-[0.65625rem] text-(--color-text-quaternary)" />
          </span>
        )}
      </div>
    </div>
  );
}

/** A called bot at work on its answer, where that answer will land. */
export function BotAtWork({ call, continues = false, flat = false }: {
  call: ThreadPostCall;
  /** The message over it is the same bot's. */
  continues?: boolean;
  /** As comments are drawn. */
  flat?: boolean;
}) {
  const bot = refOf(call);
  if (!flat) return <BotRow bot={bot} continues={continues} data-bot-at-work={bot.botId ?? ''}><WorkBubble call={call} /></BotRow>;
  return (
    <div className={cn('flex items-start', SENDER_GAP)} data-bot-at-work={bot.botId ?? ''}>
      <BotCommentFace bot={bot} />
      <div className="flex min-w-0 flex-1 flex-col items-start gap-1">
        <BotCommentName bot={bot} />
        <WorkBubble call={call} />
      </div>
    </div>
  );
}

/** Under a message, a bot at work on an answer in its comments; opens them. */
export function CommentAtWork({ call, onOpen }: { call: ThreadPostCall; onOpen: (from: HTMLElement) => void }) {
  const { avatarName, yours, face, label, look } = useNamedBot(refOf(call));
  const work = useWorkLabel(call);
  return (
    <button
      type="button"
      onClick={(e) => onOpen(e.currentTarget)}
      className="tap-target flex max-w-full min-w-0 -translate-x-1 items-center gap-2 rounded-md px-1 py-0.5 text-start transition-colors hover:bg-(--color-bg-hover)"
      aria-label={`${label}, ${work}`}
      data-testid="comment-at-work"
    >
      <span aria-hidden className="flex shrink-0"><OwnedBotAvatar name={avatarName} owner={face} mine={yours} size={20} look={look} state={call.state === 'refused' ? undefined : call.state} /></span>
      <span aria-hidden className="min-w-0 truncate text-sm text-(--color-text-tertiary)">{work}</span>
      {call.state === 'working' && <Loader size={12} className="shrink-0" style={{ color: 'var(--color-accent-primary)' }} />}
    </button>
  );
}
