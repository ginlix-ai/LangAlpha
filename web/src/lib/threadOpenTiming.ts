/**
 * How long a thread took to open, as the reader saw it: from the navigation
 * that named it (the page's own load, when the thread is where the page
 * opened) to its transcript painted. `useThreadOpenShown` posts it to the
 * server, which records it as the metric `langalpha.chat.thread_open.duration_ms`.
 * It says nothing of which thread it was or what it held.
 *
 * One open is timed at a time, and most navigations end in no reading. Only a
 * replay the server answered with `rebuild` is reported, which it sends when
 * it exports metrics, so a deployment without them gets no request. A view
 * still mounted from before replays nothing and is dropped, as is an open the
 * page was hidden during, whose paint waited on the reader's return. A replay
 * answers the open it started under (`threadOpening`), so one left behind by
 * an earlier visit never labels this one.
 */
import { APP_ENTRY_PATH } from '@/config/hostMode';
import { isThreadHandle } from '@/pages/ChatAgent/utils/threadHandleShape';

/** What the server found when it built the page (`ReplayRebuild`). */
export type ReplayRebuild = 'none' | 'stale' | 'unstored';
type OpenStart = 'page_load' | 'in_app';

/** A navigation, and when it began on the page's clock. */
export interface RouteStart {
  pathname: string | null;
  at: number;
  start: OpenStart;
}

/** One reading, as `/client-timings/thread-open` takes it. */
export interface ThreadOpenTiming {
  duration_ms: number;
  start: OpenStart;
  rebuild: ReplayRebuild;
}

/** One open being timed. */
export interface ThreadOpening {
  threadId: string;
  at: number;
  start: OpenStart;
  rebuild: ReplayRebuild | null;
}

let opening: ThreadOpening | null = null;

// Whether the page was out of sight at any point since it loaded, which a
// reading counted from its load would include.
let hiddenSinceLoad = false;

/** The page went out of sight: what paints now waits on the reader's return. */
export function pageHidden(): void {
  hiddenSinceLoad = true;
  opening = null;
}

/** The page's first route, whose clock started with the page. Signed out
 *  (`null`), what follows waits on a person, so it starts a clock of its own. */
export function firstRoute(pathname: string | null): RouteStart {
  return { pathname, at: 0, start: 'page_load' };
}

/** Whether an address only looks up another and forwards to it: the app's
 *  entry, or a thread's handle. */
function forwards(pathname: string | null): boolean {
  if (pathname === APP_ENTRY_PATH) return true;
  const named = pathname?.match(/^\/chat\/t\/([^/]+)\/?$/)?.[1];
  return !!named && isThreadHandle(named);
}

/** The route after `from`. One an address that only forwards was replaced by
 *  keeps the clock that address started: the lookup is part of the wait. A
 *  reader who leaves mid-lookup pushes a route, which starts its own. */
export function nextRoute(pathname: string | null, from: RouteStart, replaced: boolean): RouteStart {
  if (pathname && replaced && forwards(from.pathname)) return { ...from, pathname };
  return { pathname, at: performance.now(), start: 'in_app' };
}

// A thread's own page. A subagent's (`/chat/t/:id/:taskId`) opens on another
// transcript, and a new chat or a handle names no thread to replay yet.
const THREAD_PATH = /^\/chat\/t\/([0-9a-f-]{36})\/?$/i;

export function routeStarted({ pathname, at, start }: RouteStart): void {
  const threadId = pathname ? THREAD_PATH.exec(pathname)?.[1] : undefined;
  // StrictMode runs the effect twice, and a replay may hold this open already.
  if (opening && opening.threadId === threadId && opening.at === at) return;
  const unseen = document.hidden || (start === 'page_load' && hiddenSinceLoad);
  opening = threadId && !unseen ? { threadId, at, start, rebuild: null } : null;
}

/** The open a replay of the thread's newest page starts under, to hand back
 *  with its answer (`threadReplayed`). */
export function threadOpening(threadId: string): ThreadOpening | null {
  return opening?.threadId === threadId ? opening : null;
}

/** That page arrived whole; `rebuild` is as the wire has it. */
export function threadReplayed(open: ThreadOpening | null, rebuild: unknown): void {
  if (!open) return;
  open.rebuild = rebuild === 'none' || rebuild === 'stale' || rebuild === 'unstored' ? rebuild : null;
}

/** The thread's view is on screen and painted, with a transcript or without.
 *  Answers the reading to report, if this open has one. */
export function threadShown(threadId: string, hasTranscript: boolean): ThreadOpenTiming | null {
  if (opening?.threadId !== threadId) return null;
  const { at, start, rebuild } = opening;
  opening = null;
  if (!rebuild || !hasTranscript) return null;
  return { duration_ms: Math.round(performance.now() - at), start, rebuild };
}
