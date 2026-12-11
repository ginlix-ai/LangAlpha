import type { BrowserNavigation } from '../../utils/api/sandbox';
import { isBlankPage } from './browserPhase';
import type { BrowserTab } from './browserProtocol';

/** A tab as the person's switches and closes still on their way leave it. */
export interface PendingTab extends BrowserTab {
  /** The tab the panel shows: the last switch asked for, until it lands. */
  shown: boolean;
  /** A close is on its way. */
  closing: boolean;
  /** Its page loads, or the person's switch to it or close of it is on its way. */
  busy: boolean;
}

/** The stream's *tabs* as the *pending* navigations will leave them, so a
 *  switch or close shows at once, before the computer has done it. */
export function pendingTabs(tabs: BrowserTab[], pending: BrowserNavigation[]): PendingTab[] {
  const closing = new Set(pending.flatMap((one) => (one.action === 'close_tab' ? [one.tab] : [])));
  const switching = pending.flatMap((one) => (one.action === 'show_tab' ? [one.tab] : [])).at(-1) ?? null;
  const open = tabs.filter((tab) => !closing.has(tab.id));
  const shown = (switching !== null && open.some((tab) => tab.id === switching) ? switching : null)
    ?? open.find((tab) => tab.active)?.id
    ?? null;
  return tabs.map((tab) => ({
    ...tab,
    shown: tab.id === shown,
    closing: closing.has(tab.id),
    busy: tab.loading || closing.has(tab.id) || (tab.id === switching && !tab.active),
  }));
}

/** A new tab the person asked for is on its way. */
export function opensTab(pending: BrowserNavigation[]): boolean {
  return pending.some((one) => one.action === 'new_tab');
}

/** Whether the stream's *tabs* show *navigation* done; anything but a tab's is
 *  done once the computer answers, the page then saying it loads. A new tab
 *  is done once a blank one is shown, which the computer answers only after. */
export function landed(navigation: BrowserNavigation, tabs: BrowserTab[]): boolean {
  if (navigation.action === 'show_tab') return tabs.some((tab) => tab.id === navigation.tab && tab.active);
  if (navigation.action === 'close_tab') return !tabs.some((tab) => tab.id === navigation.tab);
  if (navigation.action === 'new_tab') return tabs.some((tab) => tab.active && isBlankPage(tab.url));
  return true;
}
