/**
 * Comments in a group chat: one level under a message. The chat never lists
 * them; the message carries a line (faces, count, the last time) that opens
 * them in the message's tab of the workspace panel (`PostTabBody`). New
 * comments nobody is looking at are named by a quiet pill in the chat until
 * they are opened.
 */
import { useContext } from 'react';
import { useTranslation } from 'react-i18next';
import { MessageSquare } from 'lucide-react';
import { PersonAvatar } from '@/components/organization/PersonAvatar';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { chatTime } from '@/lib/format';
import type { ThreadPostAuthor, ThreadPostComments } from '@/types/bots';
import { OwnedBotAvatar } from '../bots/OwnedBotAvatar';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { ChatBotsContext, currentRef } from '../threadPosts/chatBots';

/** A writer's face on a message's comment line. */
function Face({ author }: { author: ThreadPostAuthor }) {
  const view = useContext(SharedThreadContext);
  const dir = useContext(ChatBotsContext);
  const size = 20;
  const mine = author.kind === 'bot' && view?.me.userId === author.user_id;
  if (author.kind === 'bot') {
    const owner = { name: author.owner_name ?? view?.names[author.user_id] ?? null, avatarUrl: view?.avatars[author.user_id] ?? null };
    const named = author.bot_name || author.bot_handle || '';
    const now = currentRef(dir, { botId: author.bot_id ?? null, name: named, handle: author.bot_handle ?? '', owner: { userId: author.user_id, name: null }, avatar: author.bot_avatar });
    return <OwnedBotAvatar name={now.name || named} owner={owner} mine={mine} size={size} look={now.avatar} />;
  }
  return <PersonAvatar name={author.name ?? view?.names[author.user_id] ?? null} avatarUrl={view?.avatars[author.user_id] ?? null} size={size} />;
}

/** The line under a message with comments, which opens them. */
export function CommentsLine({ comments, onOpen }: { comments: ThreadPostComments; onOpen: (from: HTMLElement) => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow(60_000);
  const at = Date.parse(comments.last_at);
  const last = Number.isFinite(at) ? t('bots:groupChat.comments.last', { time: chatTime(at, locale, now) }) : null;
  const count = t('bots:groupChat.comments.count', { count: comments.count });
  return (
    <button
      type="button"
      onClick={(e) => onOpen(e.currentTarget)}
      className="tap-target flex max-w-full min-w-0 -translate-x-1 items-center gap-2 rounded-md px-1 py-0.5 text-start transition-colors hover:bg-(--color-bg-hover)"
      aria-label={[count, last].filter(Boolean).join(', ')}
      data-testid="comments-line"
    >
      <span aria-hidden className="flex shrink-0 items-center gap-1">
        {comments.people.slice(0, 3).map((p) => (
          <Face key={`${p.kind}:${p.user_id}:${p.bot_id ?? ''}`} author={p} />
        ))}
      </span>
      <span aria-hidden className="shrink-0 text-sm font-medium text-(--color-text-primary)">{count}</span>
      {last && <span aria-hidden className="min-w-0 truncate text-sm text-(--color-text-tertiary)">{last}</span>}
    </button>
  );
}

/** The chat's pill naming comments nobody here has opened; it opens the oldest. */
export function NewCommentsPill({ count, onOpen }: { count: number; onOpen: () => void }) {
  const { t } = useTranslation();
  if (count <= 0) return null;
  return (
    <button
      type="button"
      onClick={onOpen}
      className="pop-in absolute top-3 left-1/2 z-10 inline-flex -translate-x-1/2 items-center gap-1.5 rounded-full border border-(--color-border-muted) bg-(--color-bg-elevated) px-3 py-1 text-xs font-medium text-(--color-text-secondary) shadow-(--shadow-card) transition-colors hover:text-(--color-text-primary)"
      data-testid="new-comments-pill"
    >
      <MessageSquare aria-hidden className="h-3.5 w-3.5" />
      {t('bots:groupChat.comments.new', { count })}
    </button>
  );
}
