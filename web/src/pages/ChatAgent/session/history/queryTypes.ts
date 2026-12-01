/**
 * How a replayed turn's query type is drawn. The replay names the type only
 * for a turn nobody typed, but a thread can outlive the code that drew one of
 * its kinds (a pack no longer installed, a newer server), so a type this
 * build does not know is drawn as a notice, never as the person's message.
 */

/** The types a person's own message is stored under. */
export const USER_QUERY_TYPES = ['initial', 'follow_up', 'resume_feedback', 'regenerate', 'steering'] as const;

/** The types posted by the server that this build draws a row of its own for. */
export const NOTIFICATION_QUERY_TYPES = ['system', 'market_target', 'wakeup'] as const;

export type HistoryQueryKind = 'user' | 'report' | 'wake' | 'notice';

export function historyQueryKind(queryType: unknown): HistoryQueryKind {
  if (queryType === undefined || queryType === null || queryType === '') return 'user';
  if ((USER_QUERY_TYPES as readonly unknown[]).includes(queryType)) return 'user';
  if (queryType === 'system') return 'report';
  if (queryType === 'market_target' || queryType === 'wakeup') return 'wake';
  return 'notice';
}

const NOTICE_LABEL_MAX = 120;

/** A notice's divider holds one line, so a longer text keeps its first line
 *  there and the whole text behind the divider's expander. */
export function noticeText(text: string): { content: string; detail?: string } {
  const firstLine = text.split('\n').find((line) => line.trim())?.trim() ?? '';
  const clipped = firstLine.length > NOTICE_LABEL_MAX
    ? `${firstLine.slice(0, NOTICE_LABEL_MAX - 1).trimEnd()}…`
    : firstLine;
  return clipped === text ? { content: clipped } : { content: clipped, detail: text };
}
