import type { BrowserViewAnswer } from '../../utils/api/sandbox';
import type { BrowserInput } from './browserProtocol';
import type { BrowserServer, BrowserViewState } from './browserStream';

/** The server's answer for a browser that is open. */
export type RunningAnswer = Extract<BrowserViewAnswer, { state: 'running' }>;

/**
 * How a view shows the page: frames streamed onto a canvas, or the desktop app
 * drawing it natively. The session is the same over both, the server's calls,
 * the hold and the visits, and picks one where an answer says the browser is
 * open, so nothing past that point asks which it has.
 */
export interface PageSurface {
  /** Show the browser `answer` says is open, on `server`'s watch. */
  show(server: BrowserServer, answer: RunningAnswer): void;
  /** Stop showing it; a later answer may show it again. */
  stop(): void;
  /** The other surface shows the page from now on. */
  leave(): void;
  /** What a hand-back lets go of: what the person still has down, and what an
   *  earlier hand-back could not deliver. */
  takeUps(): BrowserInput[];
  /** Ups a hand-back could not deliver, for the next connection to send. */
  keep(ups: BrowserInput[]): void;
  /** The person's hold ended. */
  letGo(): void;
  /** The person was granted the page. */
  held(): void;
  /** Whether this view hears the person use the page, so a hold that hears
   *  nothing for a while counts as idle. */
  readonly seesInput: boolean;
}

/** What a surface needs of the session it shows the page for. */
export interface SurfaceOwner {
  readonly holder: string;
  /** The watch now, or null between watches. */
  watching(): BrowserServer | null;
  getSnapshot(): BrowserViewState;
  update(patch: Partial<BrowserViewState>): void;
}
