import { createContext, useContext } from 'react';

/** The query and fragment a link carries to the thread it opens, each with its own `?` or `#`. */
export interface LinkedPlace {
  search?: string;
  hash?: string;
}

/** What a chat does with a link in rendered markdown beyond opening it in a new tab. */
export interface LinkActions {
  /** Opens an `/a/` link in place, answering whether it took the click. Null
   *  outside a chat, where such a link stays a new-tab link. */
  openShareLink: ((href: string) => boolean) | null;
  /** Opens a page of this app beside the chat where the panel can show it (a
   *  Drive file), answering whether it took the click. Null outside a chat,
   *  where the link goes to the page. */
  openAppRoute: ((route: string) => boolean) | null;
  /** Opens a web address in the computer's browser, in the panel's Browser tab.
   *  Null where there is none to open it in: outside a chat, on a phone, or on a
   *  computer with no browser. */
  openInBrowser: ((url: string) => void) | null;
  /** Whether the reader has a Drive. Without one a Drive link is text, since
   *  there is nothing for it to open. Outside a chat the link goes to the Drive
   *  page, which answers for itself. */
  drive: boolean;
  /** Opens another of the user's threads from this chat, past its leave guard
   *  and linked back to it, as a hand-off's thread opens. Null outside a chat,
   *  where a thread link goes to the page. `focusTurn` opens it at that turn;
   *  `place` carries the link's own query and fragment to the opened route. */
  openThread: ((threadId: string, workspaceId?: string | null, focusTurn?: number, place?: LinkedPlace) => void) | null;
  /** Whether a link to a thread opens it. A share's reader cannot open the
   *  sharer's threads, so there it is text. */
  threads: boolean;
}

export const NO_LINK_ACTIONS: LinkActions = {
  openShareLink: null, openAppRoute: null, openInBrowser: null, drive: true, openThread: null, threads: true,
};

/** A share's: its links to the sharer's threads are text. */
export const SHARE_LINK_ACTIONS: LinkActions = { ...NO_LINK_ACTIONS, threads: false };

export const LinkActionsContext = createContext<LinkActions>(NO_LINK_ACTIONS);

export function useLinkActions(): LinkActions {
  return useContext(LinkActionsContext);
}
