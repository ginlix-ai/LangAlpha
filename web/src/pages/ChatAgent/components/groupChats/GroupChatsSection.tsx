/**
 * A shared workspace's group chats on its page, above its tasks: each with
 * its newest message and how many bots it holds, and "New group chat" for
 * someone who may make one. The person's own bots there ("Bots N") sit with
 * it, since group chats are where they answer. It follows the page's Archived
 * switch, as the tasks below it do, and reaches every chat a page at a time:
 * no other list holds them.
 */
import { lazy, Suspense, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Archive, ArchiveRestore, Bot, ChevronsDown, Edit2, ExternalLink, Paperclip, Plus, Trash2, Users } from 'lucide-react';
import { useOpenInNewTab } from '@/components/PageTabs/useOpenInNewTab';
import { WorkspaceBotsButton } from '@/components/sharedWorkspaces/BotsPanelButton';
import { MountOnceOpen } from '@/components/MountOnceOpen';
import { Button } from '@/components/ui/button';
import { DraftMark } from '@/components/ui/draft-mark';
import { Loader } from '@/components/ui/loader';
import { SkeletonBar } from '@/components/ui/skeleton';
import { useLocale } from '@/hooks/useLocale';
import { draftKeys, useWaitingDraft } from '@/lib/composerDrafts';
import { cn } from '@/lib/utils';
import type { GroupChat } from '@/types/groupChats';
import { threadPath } from '../../utils/chatRoutes';
import { fileNamesLine } from '../threadPosts/postFileLinks';
import { GALLERY_ROW, GALLERY_ROW_ACTIONS } from '../galleryRow';
import { useThreadRowActions } from '../useThreadRowActions';
import { useGroupChatPages } from './useGroupChatPages';
import { useGroupChatAccess, useGroupChatUnread } from './useGroupChats';

const NewGroupChatDialog = lazy(() => import('./NewGroupChatDialog'));

const ACTION = 'tap-target rounded-md p-1.5 transition-colors hover:bg-foreground/10';

export function GroupChatsSection({ workspaceId, workspaceName, archived, onOpen }: {
  workspaceId: string;
  workspaceName: string;
  /** The page shows its archived threads, and so this its archived chats. */
  archived: boolean;
  onOpen: (threadId: string) => void;
}) {
  const { t } = useTranslation();
  const access = useGroupChatAccess(workspaceId);
  const { chats, isPending, hasMore, loadingMore, loadMore } = useGroupChatPages(workspaceId, { archived });
  const actions = useThreadRowActions(workspaceId, { kind: 'groupChat' });
  const [making, setMaking] = useState(false);
  if (!access.read) return null;
  const canMake = access.create && !archived;
  // Shown with chats to read, or to someone who may make the first.
  if (!isPending && !chats.length && !canMake) return null;

  return (
    <section className="flex w-full flex-col gap-3" aria-labelledby={`group-chats-${workspaceId}`} data-testid="group-chats-section">
      <div className="flex min-h-8 flex-wrap items-center justify-between gap-2">
        <h2 id={`group-chats-${workspaceId}`} className="text-base font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {archived ? t('bots:groupChat.archivedTitle') : t('bots:groupChat.sectionTitle')}
        </h2>
        <div className="flex items-center gap-2">
          {!archived && <WorkspaceBotsButton workspaceId={workspaceId} />}
          {canMake && (
            <Button variant="outline" size="compact" onClick={() => setMaking(true)} data-testid="new-group-chat">
              <Plus className="h-3.5 w-3.5" aria-hidden />
              {t('bots:groupChat.new')}
            </Button>
          )}
        </div>
      </div>
      {isPending ? (
        <div className="flex items-center gap-3 py-3" aria-busy="true">
          <SkeletonBar className="h-9! w-9 shrink-0 rounded-lg" />
          <div className="min-w-0 flex-1">
            <div className="text-sm"><SkeletonBar className="w-40" /></div>
            <div className="mt-0.5 text-xs"><SkeletonBar className="w-64" /></div>
          </div>
        </div>
      ) : chats.length === 0 ? (
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t('bots:groupChat.none')}</p>
      ) : (<>
        <ul className="flex flex-col" aria-labelledby={`group-chats-${workspaceId}`}>
          {chats.map((chat) => (
            <GroupChatRow
              key={chat.thread_id}
              chat={chat}
              onOpen={onOpen}
              onRename={actions.rename}
              onArchive={archived ? undefined : actions.archive}
              onUnarchive={archived ? actions.unarchive : undefined}
              onDelete={actions.canDelete(chat) ? actions.remove : undefined}
            />
          ))}
        </ul>
        {/* A press, not the gallery's scroll sentinel: the tasks sit below,
            and scrolling down to them must not keep pulling in chats. It
            stays while the page loads, so focus stays on it. */}
        {hasMore && (
          <button
            type="button"
            onClick={loadingMore ? undefined : loadMore}
            aria-disabled={loadingMore || undefined}
            aria-busy={loadingMore || undefined}
            className="tap-target flex items-center gap-1.5 self-start -ml-3 rounded-md px-3 py-1 text-xs transition-colors hover:bg-foreground/5"
            style={{ color: 'var(--color-text-tertiary)' }}
            data-testid="group-chats-more"
          >
            {loadingMore
              ? <span aria-hidden className="flex h-3.5 w-3.5 items-center justify-center"><Loader size={14} className="text-(--color-accent-primary)" /></span>
              : <ChevronsDown className="h-3.5 w-3.5" aria-hidden />}
            {t('nav.showMore')}
          </button>
        )}
      </>)}
      {actions.dialogs}
      <MountOnceOpen open={making}>
        <Suspense fallback={null}>
          <NewGroupChatDialog
            open={making}
            workspaceId={workspaceId}
            workspaceName={workspaceName}
            onClose={() => setMaking(false)}
            onCreated={(threadId) => { setMaking(false); onOpen(threadId); }}
          />
        </Suspense>
      </MountOnceOpen>
    </section>
  );
}

/** Stands for the paperclip in the line's words, wherever the language puts them. */
const CLIP = '\u0000';

/** The row's second line: who wrote last and a piece of it (said as a
 *  comment where it is one), clipped to fit, and how many bots are in the
 *  chat, which stands at the row's end. Files alone read as their names after
 *  a paperclip. */
function useLastLine(chat: GroupChat): { message: ReactNode; bots: string | null } {
  const { t } = useTranslation();
  const locale = useLocale();
  const last = chat.last_post;
  const who = !last ? null
    : last.author_kind === 'member' && last.mine ? t('bots:groupChat.you')
      : last.author_name || (last.author_kind === 'bot' ? t('bots:threadPost.aBot') : t('sharedWorkspace.someone'));
  const words = last?.text.replace(/\s+/g, ' ').trim() ?? '';
  const names = last?.file_names ?? [];
  const filesAlone = !words && names.length > 0;
  const text = filesAlone ? `${CLIP}${fileNamesLine(names, Math.max(last?.file_count ?? 0, names.length), t, locale)}` : words;
  const line = !last ? t('bots:groupChat.noMessages')
    : t(last.comment ? 'bots:groupChat.lastComment' : 'bots:groupChat.lastPost', { name: who, text });
  const bots = chat.bot_count ? t('bots:groupChat.botCount', { count: chat.bot_count }) : null;
  if (!filesAlone) return { message: line, bots };
  const [before, after = ''] = line.split(CLIP);
  return {
    message: <>{before}<Paperclip aria-hidden className="mx-0.5 inline h-3 w-3 align-[-0.125em]" data-testid="group-chat-row-clip" />{after}</>,
    bots,
  };
}

function GroupChatRow({ chat, onOpen, onRename, onArchive, onUnarchive, onDelete }: {
  chat: GroupChat;
  onOpen: (threadId: string) => void;
  onRename: (chat: GroupChat) => void;
  onArchive?: (chat: GroupChat) => void;
  onUnarchive?: (chat: GroupChat) => void;
  onDelete?: (chat: GroupChat) => void;
}) {
  const { t } = useTranslation();
  const openInNewTab = useOpenInNewTab();
  const unread = useGroupChatUnread(chat);
  const draft = useWaitingDraft(draftKeys.thread(chat.thread_id)) !== null;
  const title = chat.title || t('bots:groupChat.untitled');
  const { message, bots } = useLastLine(chat);
  const stop = (fn: () => void) => (e: React.MouseEvent) => { e.stopPropagation(); fn(); };
  return (
    <li
      className={GALLERY_ROW}
      onClick={() => onOpen(chat.thread_id)}
      data-testid="group-chat-row"
    >
      <span
        aria-hidden
        className="flex h-9 w-9 shrink-0 items-center justify-center rounded-lg"
        style={{ backgroundColor: 'var(--color-border-muted)', color: 'var(--color-text-secondary)' }}
      >
        <Users className="h-4 w-4" />
      </span>
      <div className="min-w-0 flex-1">
        {/* The row takes the pointer; its title is its button for the keyboard. */}
        <button type="button" className={cn('block max-w-full truncate text-left text-sm', unread ? 'font-semibold' : 'font-normal')} style={{ color: 'var(--color-text-primary)' }}>
          {title}
          {unread && <span className="sr-only">, {t('chat.groupChat.unread')}</span>}
        </button>
        <p className="mt-0.5 flex min-w-0 items-center gap-1 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {draft && <><DraftMark /> ·</>}
          <span className="min-w-0 truncate">{message}</span>
        </p>
      </div>
      {bots && (
        <span className="flex shrink-0 items-center gap-1 text-xs tabular-nums text-(--color-text-tertiary)" title={bots} data-testid="group-chat-bot-count">
          <Bot className="h-3.5 w-3.5" aria-hidden />
          <span aria-hidden>{chat.bot_count}</span>
          <span className="sr-only">{bots}</span>
        </span>
      )}
      {/* A phone leaves these to the chat's own menu, which leaves the row its
          words; an archived chat has only its row to be put back from. */}
      <div className={cn(onUnarchive ? 'flex' : 'hidden md:flex', GALLERY_ROW_ACTIONS)}>
        {openInNewTab && (
          <button type="button" onClick={stop(() => openInNewTab(threadPath(chat.thread_id)))} className={ACTION} style={{ color: 'var(--color-text-tertiary)' }} title={t('nav.openInNewTab')} aria-label={t('nav.openInNewTab')}>
            <ExternalLink className="h-3.5 w-3.5" />
          </button>
        )}
        <button type="button" onClick={stop(() => onRename(chat))} className={ACTION} style={{ color: 'var(--color-text-tertiary)' }} title={t('bots:groupChat.rename')} aria-label={t('bots:groupChat.rename')}>
          <Edit2 className="h-3.5 w-3.5" />
        </button>
        {onArchive && (
          <button type="button" onClick={stop(() => onArchive(chat))} className={ACTION} style={{ color: 'var(--color-text-tertiary)' }} title={t('thread.archive')} aria-label={t('thread.archive')}>
            <Archive className="h-3.5 w-3.5" />
          </button>
        )}
        {onUnarchive && (
          <button type="button" onClick={stop(() => onUnarchive(chat))} className={ACTION} style={{ color: 'var(--color-text-tertiary)' }} title={t('thread.unarchive')} aria-label={t('thread.unarchive')}>
            <ArchiveRestore className="h-3.5 w-3.5" />
          </button>
        )}
        {onDelete && (
          <button type="button" onClick={stop(() => onDelete(chat))} className={cn(ACTION, 'hover:bg-(--color-danger-hover-bg)')} style={{ color: 'var(--color-loss)' }} title={t('bots:groupChat.delete')} aria-label={t('bots:groupChat.delete')}>
            <Trash2 className="h-3.5 w-3.5" />
          </button>
        )}
      </div>
      {unread && (
        <span aria-hidden className="h-2 w-2 shrink-0 rounded-full" style={{ backgroundColor: 'var(--color-accent-primary)' }} data-testid="group-chat-unread" />
      )}
    </li>
  );
}
