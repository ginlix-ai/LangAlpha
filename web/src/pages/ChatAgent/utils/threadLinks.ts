/**
 * Which thread a link names, read once for the thread chip in rendered
 * markdown, the agent's replies and the user's own messages alike.
 */
import { appRoutePath } from '@/lib/appRoutes';
import { isThreadHandle } from './threadHandleShape';

const THREAD_ROUTE = /^\/chat\/t\/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\/?$/i;

/**
 * The thread an app route opens, or null: `/chat/t/<uuid>`, with nothing
 * after the id but a query or fragment. A task's route (`/chat/t/<id>/<task>`)
 * opens more than the thread, so it stays a plain link.
 */
export function threadIdOfRoute(route: string | null): string | null {
  if (!route) return null;
  return THREAD_ROUTE.exec(route.split(/[?#]/, 1)[0])?.[1] ?? null;
}

const HANDLE_ROUTE = /^\/chat\/t\/([^/]+)\/?$/;

/**
 * The handle an app route names its thread by, or null: `/chat/t/<handle>`,
 * as an agent links a thread it knows by its handle. The route itself opens
 * it (`ThreadHandleRoute`); this lets a link draw as the thread's chip.
 */
export function threadHandleOfRoute(route: string | null): string | null {
  if (!route) return null;
  const segment = HANDLE_ROUTE.exec(route.split(/[?#]/, 1)[0])?.[1];
  return segment && isThreadHandle(segment) ? segment : null;
}

/**
 * The thread a link's destination opens in this app, relative or absolute on
 * this origin (the "Copy link" form), or null for anything else.
 */
export function threadLinkId(href: string | undefined, origin?: string): string | null {
  return threadIdOfRoute(origin === undefined ? appRoutePath(href) : appRoutePath(href, origin));
}
