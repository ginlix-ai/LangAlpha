/**
 * A share link opened inside the app. `/s/<code>` and `/a/<code>` are public
 * pages with none of the shell; `/shared/<code>` shows the same thing in it,
 * beside the sidebar. The codes are one namespace, so one page takes both.
 */

import type { LinkOpens, LinkPlace } from '@/api/linkOpens';
import { fileParams, threadPath, workspaceFilePath } from '@/pages/ChatAgent/utils/chatRoutes';
import { DRIVE_ROUTE, driveHref, readDriveLocation, sectionOf } from './driveLinks';

const PUBLIC_PAGE = /^\/[sa]\/([\w-]+)\/?$/;
const APP_PAGE = /^\/shared\/([\w-]+)\/?$/;

/** What a link names within what it shares, as its address has it: a file of a chat (`?file=`), a section (`#costs`). */
export interface LinkWithin {
  search: string;
  hash: string;
}

export interface SharedLink {
  code: string;
  /** The link as a person reads it: no scheme, no query. */
  label: string;
  /** The app page that shows it, with the query (an app's page) and fragment it carried. */
  route: string;
  /** What in it the link names. */
  within: LinkWithin;
}

/**
 * The share link `text` is, when that is all it is and it is one of this
 * site's; null for anything else. The scheme may be missing, as an address
 * bar shows it.
 */
export function readSharedLink(text: string, host = window.location.host): SharedLink | null {
  const typed = text.trim();
  if (!typed || /\s/.test(typed)) return null;
  let url: URL;
  try {
    url = new URL(/^https?:\/\//i.test(typed) ? typed : `https://${typed}`);
  } catch {
    return null;
  }
  const code = url.host === host ? PUBLIC_PAGE.exec(url.pathname)?.[1] : undefined;
  if (!code) return null;
  return { code, label: `${url.host}${url.pathname}`, route: `/shared/${code}${url.search}${url.hash}`, within: { search: url.search, hash: url.hash } };
}

/** A place in the app that holds what a link shares: where the person reaches it themselves, or among the files shared with them. */
export type SharedLinkPlace = LinkPlace | { kind: 'shared'; code: string };

/**
 * Where a share link opens in the app, the one rule for every way there. Null
 * for what no place holds (a chat or an app only shown to the person, or a
 * file for someone with no Drive), which opens as its page at `/shared/<code>`.
 */
export function sharedLinkPlace(code: string, opens: LinkOpens, hasDrive: boolean): SharedLinkPlace | null {
  return opens.place ?? (opens.kind === 'file' && hasDrive ? { kind: 'shared', code } : null);
}

/** Where `place` is, at what the link names `within` it; a published version is shown whole, as its public page shows it. */
export function placeHref(place: SharedLinkPlace, within?: LinkWithin): string {
  const fragment = within?.hash.slice(1) ?? '';
  switch (place.kind) {
    case 'drive':
      return driveHref({ space: place.space, file: place.path, section: sectionOf(fragment) });
    case 'shared':
      return driveHref({ shared: true, link: place.code });
    case 'workspace':
      return workspaceFilePath(place.workspace_id, place.path, fragment);
    case 'thread': {
      const file = new URLSearchParams(within?.search).get('file');
      return threadPath(place.thread_id) + (file ? `?${fileParams(file, fragment)}` : '');
    }
  }
}

/**
 * The public page of a share link shown in the app, for a visitor with no app
 * to show it in: from its own app page, with the query and fragment it
 * carried, or from the Drive, open beside the files shared with the person.
 * Null for any other address.
 */
export function publicSharePath({ pathname, search, hash }: { pathname: string; search: string; hash: string }): string | null {
  const code = APP_PAGE.exec(pathname)?.[1];
  if (code) return `/a/${code}${search}${hash}`;
  const inDrive = pathname === DRIVE_ROUTE ? readDriveLocation(new URLSearchParams(search)).link : null;
  return inDrive ? `/a/${encodeURIComponent(inDrive)}` : null;
}
