/**
 * The Status panel's Linked section: the threads this one is tied to beyond
 * the work it handed out. The one that started it, the ones it messaged or
 * heard from, and the automations saved from it, which report here. An
 * Analyst it handed work to keeps its row in Working and Done, so nothing is
 * listed twice. Each row opens what it names; a section with none is left out.
 * The tray's Linked chip lists the same rows (`LinkedItemRow`).
 */
import type { ReactElement, ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { ArrowUpRight, Bot, Clock, Mail } from 'lucide-react';
import type { StatusSectionProps } from '@/packs/slots/chatStatus';
import type { TFn } from '@/lib/elapsed';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { threadDetailQuery } from '../../utils/threadQueries';
import { agentMessageSender } from '../agentMessages/sender';
import { BotAvatar } from '../bots/BotAvatar';
import { StatusSection } from '../StatusSection';
import { linkedItemKey, linkedThreadFallback, linkedTitle, type LinkedItem, type LinkedThread } from './linkedThreads';
import { RowClose, TRAY_ROW } from './statusRows';
import { useOpenLinkedItem } from './useOpenLinkedItem';

const PRIMARY = { color: 'var(--color-text-primary)' as const };
const TERTIARY = { color: 'var(--color-text-tertiary)' as const };

/** A row: the kind's glyph, what it names, and how it is tied here. */
function LinkedRow({ icon, title, detail, onOpen }: {
  icon: ReactNode;
  title: string;
  detail: string;
  onOpen: () => void;
}): ReactElement {
  return (
    <RowClose>
      <button type="button" className={TRAY_ROW} onClick={onOpen}>
        <span
          aria-hidden="true"
          className="flex h-6 w-6 shrink-0 items-center justify-center rounded-md"
          style={{ background: 'var(--color-bg-hover)', color: 'var(--color-text-tertiary)' }}
        >
          {icon}
        </span>
        <span className="flex min-w-0 flex-1 flex-col gap-0.5">
          <span className="truncate text-[0.8125rem]" style={PRIMARY} title={title}>{title}</span>
          <span className="truncate text-xs" style={TERTIARY}>{detail}</span>
        </span>
        <ArrowUpRight aria-hidden="true" className="h-3 w-3 shrink-0" style={{ color: 'var(--color-text-quaternary)' }} />
      </button>
    </RowClose>
  );
}

/** How many messages went each way, or nothing when none did. */
function exchanged(row: Pick<LinkedThread, 'sent' | 'received'> | null | undefined, t: TFn): string | null {
  if (!row || (row.sent === 0 && row.received === 0)) return null;
  if (row.received === 0) return t('chatView:chat.status.messagesSent', { sent: row.sent });
  if (row.sent === 0) return t('chatView:chat.status.messagesReceived', { received: row.received });
  return t('chatView:chat.status.messagesBoth', { sent: row.sent, received: row.received });
}

/**
 * A thread's row, named by the title it is known by, else its own record's,
 * else `fallback`. Its record is read only when no title is known.
 */
function ThreadRow({ threadId, workspaceId, knownTitle, fallback, detail, agent, face }: {
  threadId: string;
  workspaceId: string | null;
  knownTitle: string | null;
  fallback: string;
  detail: string;
  /** Who sent from there: a Bot for an agent, a clock for an automation. */
  agent: 'agent' | 'automation' | 'message';
  /** What stands in the glyph's place: a bot's face. */
  face?: ReactNode;
}): ReactElement {
  const openThread = useOpenLinkedThread();
  const { data: thread } = useQuery({ ...threadDetailQuery(threadId), enabled: !knownTitle });
  const title = knownTitle ?? thread?.title ?? fallback;
  const Icon = agent === 'automation' ? Clock : agent === 'agent' ? Bot : Mail;
  return (
    <LinkedRow
      icon={face ?? <Icon className="h-3 w-3" />}
      title={title}
      detail={detail}
      onOpen={() => openThread(threadId, workspaceId ?? thread?.workspace_id)}
    />
  );
}

const joined = (...parts: (string | null | undefined)[]): string => parts.filter(Boolean).join(' · ');

/** A link's row, in the Status panel's section and in the tray chip's list alike. */
export function LinkedItemRow({ item }: { item: LinkedItem }): ReactElement {
  const { t } = useTranslation();
  const open = useOpenLinkedItem();
  switch (item.kind) {
    case 'startedBy':
      return (
        <ThreadRow
          threadId={item.threadId}
          workspaceId={null}
          knownTitle={item.title}
          fallback={linkedThreadFallback(item, t)}
          detail={joined(t('chatView:chat.status.startedBy'), item.chief && !item.bot ? t('agents.home') : null, exchanged(item.exchange, t))}
          agent="agent"
          face={item.bot && <BotAvatar name={item.bot.name} look={item.bot.look} size={18} />}
        />
      );
    case 'messaged': {
      const { row, bot } = item;
      const sender = row.senderKind
        ? agentMessageSender({ senderKind: row.senderKind, senderName: row.senderName, workspaceName: row.workspaceName }, t, bot)
        : null;
      // A bot is placed by its handle, as its messages place it.
      const place = bot ? (bot.handle ? `@${bot.handle}` : null) : row.home ? t('agents.home') : row.workspaceName;
      return (
        <ThreadRow
          threadId={row.threadId}
          workspaceId={row.workspaceId}
          knownTitle={linkedTitle(item)}
          fallback={linkedThreadFallback(item, t)}
          detail={joined(t('chatView:chat.status.messaged'), exchanged(row, t), place !== sender ? place : null)}
          agent={row.senderKind === 'automation' ? 'automation' : 'message'}
          face={bot && <BotAvatar name={bot.name} look={bot.look} size={18} />}
        />
      );
    }
    case 'startedByAutomation':
      return (
        <LinkedRow
          icon={<Clock className="h-3 w-3" />}
          title={item.name ? t('chatView:chat.provenance.automationNamed', { name: item.name }) : t('chatView:chat.provenance.automation')}
          detail={t('chatView:chat.status.startedBy')}
          onOpen={() => open(item)}
        />
      );
    case 'reports':
      return (
        <LinkedRow
          icon={<Clock className="h-3 w-3" />}
          title={t('chatView:chat.provenance.automationNamed', { name: item.name })}
          detail={t('chatView:chat.status.reportsHere')}
          onOpen={() => open(item)}
        />
      );
  }
}

export function LinkedSection({ status }: StatusSectionProps): ReactElement | null {
  const { t } = useTranslation();
  const items = status.contents?.linked;
  if (!items?.length) return null;
  return (
    <StatusSection id="linked" title={t('chatView:chat.status.linked')} live={false}>
      <ul className="-mx-2.5 flex flex-col gap-0.5">
        {items.map((item) => (
          <li key={linkedItemKey(item)}>
            <LinkedItemRow item={item} />
          </li>
        ))}
      </ul>
    </StatusSection>
  );
}
