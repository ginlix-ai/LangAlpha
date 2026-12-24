import type { TFunction } from 'i18next';
import type { DriveModifiedBy } from '@/types/drive';
import { threadPath } from '@/pages/ChatAgent/utils/chatRoutes';

/** Who acted: an actor on a change, or a person alone (who deleted a trash item), who has no `agent`. */
type Maker = Pick<DriveModifiedBy, 'kind' | 'user_name' | 'yours'> & { agent?: string | null };

/**
 * Whether the server says the caller is behind it. A missing flag is an older
 * server, which has only personal spaces, where every change is the owner's.
 * The one place that default lives.
 */
function isYours(yours: boolean | undefined): boolean {
  return yours !== false;
}

/** Whether the change was the signed-in person's own hand: theirs, and not their agent's. */
export function isViewer(by: Pick<DriveModifiedBy, 'kind' | 'yours'> | null | undefined): boolean {
  return !!by && by.kind === 'person' && isYours(by.yours);
}

/**
 * Who made a change, as the page names them. A person is "You" when they are
 * the signed-in person, else their name; the agent is "Agent", or a subagent
 * by its name, when it acted for the signed-in person, and that person's
 * agent ("Dana's agent") when it acted for someone else in a shared space.
 */
export function whoLabel(t: TFunction, by: Maker | null | undefined): string {
  if (!by) return '';
  if (by.kind === 'system') return t('drive:who.system');
  const yours = isYours(by.yours);
  const name = by.user_name?.trim() || t('drive:who.someone');
  if (by.kind === 'person') return yours ? t('drive:who.you') : name;
  const sub = by.agent && by.agent !== 'main' ? by.agent : null;
  if (yours) return sub ? t('drive:who.subagent', { name: sub }) : t('drive:who.agent');
  return sub ? t('drive:who.subagentOf', { owner: name, name: sub }) : t('drive:who.agentOf', { owner: name });
}

/** Where the thread a change was made in opens. */
export function threadHref(threadId: string): string {
  return threadPath(encodeURIComponent(threadId));
}
