import { PLATFORM_URL } from '@/config/supportLinks';
import { inAppPath } from '@/lib/inAppPath';

/**
 * The account portal's pages are sections of Settings:
 * `/settings?tab=console&page=integrations` shows the portal's `/integrations`.
 * `tab=console` is not one of the native sections, so a build with no portal
 * reads it as no section at all.
 */
export const PORTAL_TAB = 'console';

/** A portal path as the app keeps it, or null for one that would leave the
 *  portal. Without the fragment, which never reaches the address it is
 *  compared with. An encoded slash, backslash or dot is refused too: a proxy
 *  that decodes before it routes would read `a%2F..%2F..%2Fx` as a step out
 *  of the portal's base. */
export function portalPathOf(raw: string): string | null {
  const path = inAppPath(raw)?.split('#')[0];
  if (!path || /%(2f|5c|2e)/i.test(path.split('?')[0])) return null;
  return path;
}

/** The Settings address showing the portal's `portalPath`. */
export function portalSettingsPath(portalPath: string): string {
  return `/settings?tab=${PORTAL_TAB}&page=${encodeURIComponent(portalPath.slice(1))}`;
}

/** The portal path Settings' address names, or null when it names a section of its own. */
export function readPortalPage(params: URLSearchParams): string | null {
  if (!PLATFORM_URL || params.get('tab') !== PORTAL_TAB) return null;
  return portalPathOf(`/${params.get('page') ?? ''}`) ?? '/';
}

/** The portal page at `portalPath`, at top level. */
export function portalUrl(portalPath: string): string {
  return `${PLATFORM_URL ?? ''}${portalPath}`;
}

/** `href` and the portal's base path, or null for one on another origin or with a fragment. */
function onPortalOrigin(href: string, page: string): { url: URL; base: string } | null {
  if (!PLATFORM_URL) return null;
  try {
    const url = new URL(href, page);
    const root = new URL(PLATFORM_URL, page);
    if (url.origin !== root.origin || url.hash) return null;
    return { url, base: root.pathname.replace(/\/$/, '') };
  } catch {
    return null;
  }
}

/**
 * The portal path a link's resolved `href` points at, or null for a URL
 * outside the portal. Compared as URLs, so a portal on a path of this origin
 * and one on its own origin read the same, and `/account-x` is not under
 * `/account`. Null too for a link with a fragment: the Settings address
 * cannot carry one, and a page that reads its fragment (an invitation's
 * token) would open without it.
 */
export function portalPathOfHref(href: string, page: string = window.location.href): string | null {
  const at = onPortalOrigin(href, page);
  if (!at) return null;
  const { url, base } = at;
  if (url.pathname !== base && !url.pathname.startsWith(`${base}/`)) return null;
  return portalPathOf(`${url.pathname.slice(base.length) || '/'}${url.search}`);
}

// The console pages a return from the browser lands on, the only ones the
// desktop app's links name: a payment page's, and a chat app's sign-in or install.
const RETURN_PAGE = /^\/(desktop\/return|integrations\/(login|install)\/[a-z][a-z0-9-]{0,31}\/callback)$/;

/**
 * The portal path a console return the shell hands back names, its query
 * whole (the portal takes it by message, never the address), or null for any
 * other URL.
 */
export function portalReturnPath(href: string, page: string = window.location.href): string | null {
  const at = onPortalOrigin(href, page);
  if (!at) return null;
  const { url, base } = at;
  const path = base && url.pathname.startsWith(`${base}/`) ? url.pathname.slice(base.length) : url.pathname;
  return RETURN_PAGE.test(path) ? path + url.search : null;
}

/** Of `paths`, the one `page` is under, the longest where several are: an
 *  organization's overview is the prefix of each of its pages. On a segment
 *  boundary, so `/usage-export` is not under `/usage`. */
export function activePortalPath(paths: readonly string[], page: string): string | null {
  const at = page.split('?')[0];
  let best: string | null = null;
  for (const path of paths) {
    const base = path.split('?')[0];
    const under = at === base || at.startsWith(base.endsWith('/') ? base : `${base}/`);
    if (under && (best === null || base.length > best.split('?')[0].length)) best = path;
  }
  return best;
}
