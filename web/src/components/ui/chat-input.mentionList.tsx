import type { Ref } from 'react';
import { useTranslation } from 'react-i18next';
import { FileText, MessagesSquare } from 'lucide-react';
import { useAllWorkspaces } from '@/hooks/useAllWorkspaces';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import { motion, useIsPresent } from '@/lib/framer';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { cn } from '@/lib/utils';
import { BotAvatar } from '@/pages/ChatAgent/components/bots/BotAvatar';
import { MENU_PRESENCE, MENU_PRESENCE_BELOW } from './chat-input.helpers';
import type { MentionGroup, MentionRow } from './chat-input.mentionMenu';

/** The composer's `@` menu: threads and bots, grouped by where they belong
 *  (`mentionGroups`), or files, which need a
 *  heading only beside those. Presentation only; `useMentions` runs it. Inert while it
 *  closes, as the slash menu is (`SlashCommandList`). */
export function MentionList({ listId, listRef, groups, pending, query, listsFiles, inBotChat, activeKey, below = false, onSelect, onHover }: {
  /** The list's id; an option's adds its place in it, which the text box points at. */
  listId: string;
  listRef: Ref<HTMLDivElement>;
  groups: readonly MentionGroup[];
  /** More rows may still come. */
  pending: boolean;
  query: string;
  listsFiles: boolean;
  /** The bot whose chat the composer is in, by name. */
  inBotChat: string | null;
  activeKey: string | null;
  /** Opens under the composer, for one high on its page. */
  below?: boolean;
  onSelect: (row: MentionRow) => void;
  onHover: (key: string) => void;
}) {
  const { t } = useTranslation();
  const present = useIsPresent();
  const labels = {
    here: inBotChat ? t('chatView:chat.mention.botThreads', { name: inBotChat }) : t('chatView:chat.mention.workspaceThreads'),
    recent: t('chatView:chat.mention.recentThreads'),
    bots: t('chatView:chat.mention.bots'),
    files: t('chatView:chat.mention.files'),
  };
  const empty = listsFiles
    ? { matching: t('chatView:chat.mention.noMatchingFiles'), none: t('chatView:chat.mention.noFiles') }
    : { matching: t('chatView:chat.mention.noMatching'), none: t('chatView:chat.mention.nothing') };
  const rows = groups.flatMap((group) => group.rows);
  return (
    <motion.div
      id={listId}
      role={rows.length > 0 ? 'listbox' : 'status'}
      aria-label={rows.length > 0 ? t('chatView:chat.composer.suggestions') : undefined}
      data-slot="menu"
      className={cn('mention-autocomplete mention-autocomplete-threads', below && 'mention-autocomplete-below')}
      ref={listRef}
      inert={!present}
      {...(below ? MENU_PRESENCE_BELOW : MENU_PRESENCE)}
    >
      {groups.map(({ id, rows: listed }) => (
        <div key={id} role="group" aria-label={labels[id]}>
          {(id !== 'files' || groups.length > 1) && <div className="mention-autocomplete-group" aria-hidden>{labels[id]}</div>}
          {listed.map((row) => (
            <div
              key={row.key}
              id={`${listId}-${rows.indexOf(row)}`}
              role="option"
              aria-selected={row.key === activeKey}
              data-slot="menu-item"
              className={cn('mention-autocomplete-item', row.key === activeKey && 'is-active')}
              onMouseDown={(e) => { e.preventDefault(); onSelect(row); }}
              onMouseMove={() => onHover(row.key)}
            >
              {row.kind === 'bot' ? <BotRowBody bot={row.bot} />
                : row.kind === 'file' ? <FileRowBody path={row.path} />
                  : <ThreadRowBody thread={row.thread} placed={id === 'recent'} />}
            </div>
          ))}
        </div>
      ))}
      {groups.length === 0 && (
        <div className="mention-autocomplete-empty">
          {pending ? t('chatView:chat.mention.searching') : query ? empty.matching : empty.none}
        </div>
      )}
    </motion.div>
  );
}

function FileRowBody({ path }: { path: string }) {
  const nameAt = path.lastIndexOf('/') + 1;
  return (
    <>
      <span className="flex w-5 shrink-0 justify-center"><FileText className="h-4 w-4 text-(--color-icon-muted)" /></span>
      <span className="file-name">{path.slice(nameAt)}</span>
      {nameAt > 0 && <span className="file-path">{path.slice(0, nameAt)}</span>}
    </>
  );
}

function BotRowBody({ bot }: { bot: Extract<MentionRow, { kind: 'bot' }>['bot'] }) {
  return (
    <>
      <BotAvatar name={bot.name} size={20} look={bot.avatar} />
      <span className="bot-name">
        <span className="file-name">{bot.name}</span>
        <span className="bot-handle">@{bot.handle}</span>
      </span>
    </>
  );
}

/** A thread's title, and at the end when it last moved, after its workspace
 *  where the group does not say it (`placed`). */
function ThreadRowBody({ thread, placed }: { thread: Extract<MentionRow, { kind: 'thread' }>['thread']; placed: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { data } = useAllWorkspaces({ sortBy: 'activity', includeHome: true });
  const workspace = placed ? data?.workspaces.find((ws) => ws.workspace_id === thread.workspaceId) : undefined;
  const where = isHomeWorkspace(workspace) ? t('agents.chiefOfStaff') : workspace?.name;
  return (
    <>
      <span className="flex w-5 shrink-0 justify-center"><MessagesSquare className="h-4 w-4 text-(--color-icon-muted)" /></span>
      <span className="file-name">{thread.title || t('chatView:chat.threadHandle.untitled')}</span>
      <span className="thread-place">
        {where && <span className="truncate">{where}</span>}
        <span className="shrink-0">{where && '· '}{relativeTime(thread.updatedAt, locale, now)}</span>
      </span>
    </>
  );
}
