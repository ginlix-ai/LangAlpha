import type { NativeBrowserHost } from '@/lib/desktop';
import { randomUUID } from '@/lib/randomUUID';
import type {
  BrowserCloseRefusal,
  BrowserControlAction,
  BrowserFit,
  BrowserFitAnswer,
  BrowserNavigated,
  BrowserNavigateRefusal,
  BrowserNavigation,
  BrowserViewAnswer,
  BrowserViewWant,
  XvfbInstaller,
} from '../../utils/api/sandbox';
import { isClosed, isTransient, type BrowserPhase } from './browserPhase';
import type { BrowserUse } from '../../session/stream/browserUse';
import {
  describeBrowserCommand,
  MAX_RELEASES,
  releaseOf,
  type BrowserDoing,
  type BrowserInput,
  type BrowserRelease,
  type BrowserTab,
} from './browserProtocol';
import { NativeSurface, type NativeView } from './browserNativeSurface';
import { StreamSurface } from './browserStreamSurface';
import { landed, opensTab } from './browserTabs';
import type { PageSurface } from './browserSurface';

/**
 * One workspace's view of its computer's browser, with no React in it: what to do
 * when the socket ends is the whole of this, and it is easier to read and to test
 * as a plain machine. React reads its state as an external store.
 *
 * The server is the truth about whether a browser is open. A socket that ends
 * says only that this socket ended: a daemon restart or a pause closes it and the
 * same URL reconnects, a revoked capability closes it and no retry can help, and
 * from here a refused handshake looks the same whatever refused it. So a few
 * quick retries cover the first case, and past them, or at a revocation, the
 * server is asked again, which either hands over a new URL or says the browser
 * is gone. A browser that restarts slower than the retries reads as gone, so for
 * as long as its bridge stays up the old URL keeps being tried behind that answer.
 * Nothing polls the server: past that, a closed browser stays closed on screen
 * until someone opens it or the agent is seen using it, because asking runs a
 * command on the machine, and a tab left open must not keep a computer from stopping.
 * The one exception is bounded: just after the agent was seen using the browser,
 * an answer of closed is asked again a few times, since the command that opens
 * the browser may not have got that far yet.
 *
 * The page itself is shown by a surface (`browserSurface.ts`): the stream, or
 * the desktop app drawing it natively where the server says the browser is the
 * app's. Everything here holds for both.
 */

/** Whether the person holds the page. The agent is refused while they do. */
export type BrowserControl = 'none' | 'taking' | 'held';

/** What a frame's own metadata says of the page it shows. */
export interface FrameGeometry {
  /** The frame's pixels, a uniformly scaled copy of the page. */
  width: number;
  height: number;
  /** The page's width, the space input coordinates are in. Its height is the frame's
   *  shape at that width: a frame's `deviceHeight` is the window's, taller than the
   *  page by the toolbar headless Chrome never draws, and scaling by it lands clicks low. */
  pageWidth: number;
}

/** Revoked: a new capability is the only way back. */
const CLOSE_REVOKED = 1008;
const RETRY_DELAYS_MS: readonly number[] = [500, 1500, 3000];
/** Asks in a row that led to no stream before the view stops and offers a button. */
const MAX_ASKS_WITHOUT_STREAM = 2;
/** Tries of the old URL behind a closed answer, spanning the 45 seconds a bridge
 *  outlives its stream. Past that it has gone, and any new one has a new token. */
const LINGER_DELAYS_MS: readonly number[] = Array.from({ length: 9 }, () => 5000);
/** Well inside the minute a hold lasts on the machine, which lapses by itself for a
 *  viewer that vanishes. */
const CONTROL_RENEW_MS = 20000;
/** Renewals with no input before a hold is handed back: someone who walked away
 *  must not keep the agent out. */
const CONTROL_IDLE_RENEWALS = 6;
/** Waits before a hand-back the machine did not answer goes again. Few, since a
 *  try past the minute the hold could stand lets go of nothing. */
const RELEASE_RETRY_MS: readonly number[] = [1000, 3000];
/** How long after the agent was seen using the browser a closed answer is asked
 *  again, and how often: long enough for `agent-browser open` to bring Chrome up. */
const POKE_WINDOW_MS = 15000;
const POKE_RECHECK_MS = 4000;
/** How often a view of a machine downloading Chrome for Testing looks again. */
const INSTALL_RECHECK_MS = 5_000;
/** How long the caption stays once the agent's last call ends, so a quick one is
 *  readable, and the most it stays on a call whose end a dropped stream never told. */
const CAPTION_LINGER_MS = 1500;
const CAPTION_MAX_MS = 60000;
/** How long a visit waits for someone to watch: a panel opening for it watches
 *  within a moment, and one remounting watches again as fast. */
const WATCH_WAIT_MS = 10000;
/** How long a tab switch, close or new tab the computer did stays shown as on
 *  its way, waiting for the stream to list the tabs so: the two reach the app apart. */
const LAND_WAIT_MS = 2000;

/** What the panel shows of the browser. It outlives a watch, as what was on screen does. */
export interface BrowserViewState {
  phase: BrowserPhase;
  /** The page the browser is on, as the stream or the app last said. */
  pageUrl: string | null;
  /** The page shown is loading, as the stream last said: a click that opens a
   *  page shows nothing new until it draws, which a far site holds back. */
  pageLoading: boolean;
  /** The browser's tabs, as the stream last listed them. */
  tabs: BrowserTab[];
  /** How many tabs the computer has closed to leave room for new ones, as the
   *  stream last said; it only rises while one browser stays open. */
  closedForRoom: number | null;
  /** The person's navigations on their way to the computer, oldest first, which
   *  the panel shows as taken before the page says so. */
  pending: BrowserNavigation[];
  /** The tab the person opened, from when it shows until its start page takes
   *  their keys or another tab shows. */
  openedTab: string | null;
  control: BrowserControl;
  /** The frame on the canvas; input is mapped through it. */
  frame: FrameGeometry | null;
  /** What the agent is doing on the page, while a call of its runs. */
  agent: BrowserDoing | null;
  /** What the person typed or clicked for the visit on its way there, which may
   *  start the computer and open the browser first. */
  visiting: string | null;
  /** Set while the desktop app draws the page natively over the view, so there
   *  is no stream, no frame and no input of this view's own. */
  native: NativeView | null;
  /** The package manager of a machine that lacks Xvfb, so its browser runs
   *  headless; set from the last view answer, null where there is nothing to say. */
  noXvfb: XvfbInstaller | null;
}

/** The server's side of one watch, bound to its workspace. Each may reject; the
 *  session reads a failure where it lands. */
export interface BrowserServer {
  /** `chrome`: a machine of the user's own with no browser starts downloading
   *  Chrome for Testing. */
  ask: (want: BrowserViewWant) => Promise<BrowserViewAnswer>;
  /** Act on `holder`'s hold on the page; resolves to whether it holds it now. */
  control: (holder: string, action: BrowserControlAction, releases?: BrowserRelease[]) => Promise<boolean>;
  /** Size the page to `viewer`'s view; resolves to what the page did with it. */
  fit: (viewer: string, size: BrowserFit) => Promise<BrowserFitAnswer>;
  /** Close the browser for `viewer`; resolves to why it is still open, or null. */
  close: (viewer: string) => Promise<BrowserCloseRefusal | null>;
  /** Take the page somewhere for `holder`; resolves to why nothing was done,
   *  or, once it was, the tab a `new_tab` opened, or null. */
  navigate: (holder: string, navigation: BrowserNavigation) => Promise<BrowserNavigateRefusal | BrowserNavigated | null>;
  /** The view runs on the computer itself, as the desktop app on this Mac does,
   *  so it opens the stream on the computer's loopback rather than through the
   *  server, and through the server only if that never comes up. */
  local: boolean;
  /** The computer the workspace is on, which the server's calls reach; null
   *  where the view does not know it yet. */
  computer: string | null;
  /** The desktop app on this Mac, where it can host the browser natively; the
   *  view goes native only where the server says this browser is the app's. */
  native?: NativeBrowserHost | null;
}

/** Whether two watches are of one browser. Every watch of a view is of its
 *  workspace's browser, on the same computer unless the workspace moved; one
 *  whose computer is not known yet is taken to be the same. */
function sameBrowser(a: BrowserServer, b: BrowserServer): boolean {
  return a === b || a.computer === null || b.computer === null || a.computer === b.computer;
}

/** Why a visit opened nothing: the browser could not be opened, or someone else
 *  holds the page. */
export type BrowserVisitRefusal = BrowserNavigateRefusal | 'no_answer';

/** One stream URL dialled again on a schedule. Behind a reconnecting phase the
 *  schedule running out asks the server; behind a closed answer it gives up. */
interface Redial {
  url: string;
  delays: readonly number[];
}

/** Why the server is asked: to look, to open the browser, or to look again just
 *  after the agent used it, which leaves on screen what is there meanwhile. */
type Ask = 'look' | 'start' | 'recheck' | 'chrome';

/** How a take ended; `gone` is a take its watch, or the hold's state, moved past. */
type Take = 'held' | 'refused' | 'failed' | 'gone';
type TabNavigation = Extract<BrowserNavigation, { action: 'show_tab' | 'close_tab' | 'new_tab' }>;

export class BrowserViewSession {
  /** Whose hold this view's is, for its whole life: a renewal or a release from
   *  it never touches a hold another viewer took. */
  readonly holder = randomUUID();
  private state: BrowserViewState = {
    phase: 'checking', pageUrl: null, pageLoading: false, tabs: [], closedForRoom: null, pending: [], openedTab: null, control: 'none', frame: null, agent: null, visiting: null, native: null, noXvfb: null,
  };
  private readonly listeners = new Set<() => void>();
  /** What a visit waits on, rechecked on every change. */
  private readonly waiters = new Set<() => void>();
  /** Set only while someone watches. Each watch has its own, so a reply that
   *  lands after its watch ended can tell. */
  private server: BrowserServer | null = null;
  private asksWithoutStream = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private askSeq = 0;
  private redial: Redial | null = null;
  private controlTimer: ReturnType<typeof setTimeout> | null = null;
  private idleRenewals = 0;
  /** The close under way, the watch it was sent on, and its answer, which a
   *  second close of the same browser shares. The stream it ends is not lost. */
  private closing: { server: BrowserServer; answer: Promise<BrowserCloseRefusal | null> } | null = null;
  /** When the agent was last seen using the browser. */
  private pokedAt = -Infinity;
  /** The person asked to open the browser, or to get Chrome for it, and it was
   *  still installing: the look that finds it installed opens it. */
  private opensWhenInstalled = false;
  /** Counts visits, so a newer one supersedes the last. */
  private visits = 0;
  /** The last navigation, which the next one waits out, so the page ends where
   *  the person, or a visit, asked last. */
  private going: Promise<unknown> = Promise.resolve();
  /** Counts holds, so a renewal's or a navigation's reply touches only the hold
   *  it was sent under. */
  private holds = 0;
  /** Counts takes, so a take's reply touches only the take that sent it. */
  private takes = 0;
  /** This view's last hand-back, which its next take waits out: the two reach
   *  the machine on separate requests, and a release landing after the take
   *  would end the hold the take just granted. */
  private releasing: Promise<void> | null = null;
  /** Counts the person handing the page back, which has the last word over a
   *  visit they asked for before it. */
  private handBacks = 0;
  private captionTimer: ReturnType<typeof setTimeout> | null = null;

  /** The page as streamed frames: the canvas, the view's size and the person's input. */
  readonly stream = new StreamSurface({
    holder: this.holder,
    watching: () => this.server,
    getSnapshot: () => this.state,
    update: (patch) => this.update(patch),
    dialing: () => {
      // A reconnect keeps saying so, and behind a closed answer the phase stays
      // until the stream says otherwise.
      if (this.redial === null && this.state.phase !== 'reconnecting') this.update({ phase: 'connecting' });
    },
    up: (patch) => {
      this.asksWithoutStream = 0;
      this.redial = null;
      this.update({ ...patch, phase: 'live' });
    },
    closed: (code, url) => this.closed(code, url),
  });

  /** The page as the desktop app draws it natively, where it hosts the browser. */
  readonly native = new NativeSurface({
    holder: this.holder,
    watching: () => this.server,
    getSnapshot: () => this.state,
    update: (patch) => this.update(patch),
    takeControl: () => this.takeControl(),
    releaseControl: () => this.releaseControl(),
    active: () => { this.idleRenewals = 0; },
    lost: () => this.check(),
    elsewhere: () => {
      this.nativeElsewhere = this.server;
      this.check();
    },
    holdFor: async () => {
      const server = this.server;
      return server !== null && (await this.held(server)) === 'held';
    },
  });

  /** The watch on which the app said another run of it hosts the browser. */
  private nativeElsewhere: BrowserServer | null = null;

  /** The surface showing the page now. */
  private surface: PageSurface = this.stream;

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  };

  getSnapshot = (): BrowserViewState => this.state;

  /** The one way the state changes: one new state and one notice, however many
   *  fields moved, so nobody reads a half-applied change. */
  private update(patch: Partial<BrowserViewState>): void {
    const next = { ...this.state, ...patch };
    if (next.openedTab !== null && !next.tabs.some((tab) => tab.active && tab.id === next.openedTab)) next.openedTab = null;
    const keys = Object.keys(patch) as (keyof BrowserViewState)[];
    if (keys.every((key) => next[key] === this.state[key])) return;
    if (this.state.control !== 'none' && next.control === 'none') this.surface.letGo();
    this.state = next;
    if (next.control !== 'held') this.stopRenewing();
    for (const listener of this.listeners) listener();
    this.wake();
  }

  private wake(): void {
    for (const waiter of [...this.waiters]) waiter();
  }

  /** What `read` finds once it finds anything, read again on every change; undefined
   *  once `ms` pass first. */
  private until<T>(read: () => T | undefined, ms?: number): Promise<T | undefined> {
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | null = null;
      const finish = (value: T | undefined) => {
        this.waiters.delete(check);
        if (timer !== null) clearTimeout(timer);
        resolve(value);
      };
      const check = () => {
        const value = read();
        if (value !== undefined) finish(value);
      };
      this.waiters.add(check);
      if (ms !== undefined) timer = setTimeout(() => finish(undefined), ms);
      check();
    });
  }

  /**
   * Hold the stream until the returned stop, which closes the socket and hands
   * back the page. A watch starts as a new viewer would, from checking and with no
   * frame, keeping only the page address the last one saw.
   */
  watch(server: BrowserServer): () => void {
    this.server = server;
    this.asksWithoutStream = 0;
    this.stream.watched();
    this.update({ frame: null, phase: 'checking' });
    this.check();
    // A visit waits on the watch itself, which the state may not show.
    this.wake();
    return () => {
      if (this.server !== server) return;
      this.letControlGo();
      this.update(this.showOn(this.stream));
      this.stream.unwatched();
      this.server = null;
      this.askSeq += 1;
      this.redial = null;
      this.dropSocket();
      this.wake();
    };
  }

  /** Look again; to `start`, open the browser, and its computer, if they are not up.
   *  `dropped` is the URL whose socket just ended, tried a while longer behind an
   *  answer that says closed. */
  private check(why: Ask = 'look', dropped: string | null = null): void {
    const server = this.server;
    if (!server) return;
    this.dropSocket();
    this.redial = dropped === null ? null : { url: dropped, delays: LINGER_DELAYS_MS };
    const start = why === 'start';
    if (start) this.asksWithoutStream = 0;
    const seq = ++this.askSeq;
    if (start) this.update({ phase: 'starting' });
    else if (why === 'chrome') this.update({ phase: 'installing' });
    else if (why === 'look' && this.state.phase !== 'reconnecting') this.update({ phase: 'checking' });
    server.ask(why === 'recheck' ? 'look' : why).then(
      (answer) => { if (seq === this.askSeq) this.land(answer, why); },
      () => {
        if (seq !== this.askSeq) return;
        this.redial = null;
        this.fail();
      },
    );
  }

  open(): void {
    this.check('start');
  }

  /** Download Chrome for Testing to a machine of the user's own that has no
   *  browser, asked for by them: it is several hundred MB on their machine. */
  getChrome(): void {
    this.check('chrome');
  }

  /** The agent was seen using the browser: only a view not already showing it has
   *  anything to learn, and one nobody watches looks anyway when it is next watched.
   *  A look that finds it closed in the moments after looks again (`land`). */
  poke(): void {
    this.pokedAt = Date.now();
    if (isClosed(this.state.phase)) this.check();
  }

  /** A browser call of the agent's started or ended: the view is poked, and the
   *  caption says the latest call still running, until a moment past the last. */
  agentUsed(use: BrowserUse): void {
    this.poke();
    if (this.captionTimer !== null) clearTimeout(this.captionTimer);
    const doing = use.running === null ? null : describeBrowserCommand(use.running);
    if (doing) this.update({ agent: doing });
    this.captionTimer = setTimeout(() => {
      this.captionTimer = null;
      this.update({ agent: null });
    }, doing ? CAPTION_MAX_MS : CAPTION_LINGER_MS);
  }

  /** Reconnect by hand, which also gives a stopped view a fresh run at it. */
  retry(): void {
    this.asksWithoutStream = 0;
    this.check();
  }

  /** What the person does on the page. It goes nowhere unless they hold it. */
  input(input: BrowserInput): void {
    if (this.state.control !== 'held') return;
    if (this.stream.input(input)) this.idleRenewals = 0;
  }

  /** Close the browser for the person, held or not; resolves to why it is still
   *  open, or null. The stream the close ends is not dialed again: once closed,
   *  the view shows the browser closed, with their hold gone with it, and a
   *  close that left it open looks again if its stream ended meanwhile. */
  closeBrowser(): Promise<BrowserCloseRefusal | null> {
    const server = this.server;
    if (!server) return Promise.resolve('failed');
    // A visit still under way would open the browser again behind the close.
    this.visits += 1;
    this.update({ visiting: null });
    // One at a time, whichever watch asked: a second, sent while the first waits
    // out the agent's command, could land after a visit opened the browser
    // again and close it.
    const pending = this.closingFor(server);
    if (pending) return pending;
    const closing = { server, answer: this.closeOn(server) };
    this.closing = closing;
    void closing.answer.then(() => { if (this.closing === closing) this.closing = null; });
    return closing.answer;
  }

  /** The answer of a close under way on *server*'s browser. */
  private closingFor(server: BrowserServer | null): Promise<BrowserCloseRefusal | null> | null {
    const closing = this.closing;
    return closing && server && sameBrowser(closing.server, server) ? closing.answer : null;
  }

  private async closeOn(server: BrowserServer): Promise<BrowserCloseRefusal | null> {
    const refusal = await server.close(this.holder).catch(() => 'failed' as const);
    // Shown on the watch there now, which a rebind leaves on the same browser.
    if (!this.server || !sameBrowser(this.server, server)) return refusal;
    if (refusal === null) {
      this.askSeq += 1;
      this.redial = null;
      this.dropSocket();
      this.letControlGo();
      // As any answer with no browser running (``land``): the next one may
      // start in this run of the app, whichever run hosted the last.
      this.nativeElsewhere = null;
      this.update({ phase: 'idle', frame: null, pageUrl: null, pageLoading: false, tabs: [], closedForRoom: null, ...this.showOn(this.stream) });
    } else if (!this.stream.dialed && this.timer === null) {
      this.check();
    }
    return refusal;
  }

  /** Take the page to an address, or back or forward, while the person holds it.
   *  Resolves to why nothing was done, or null; a hold that lapsed is let go here too. */
  navigate(navigation: BrowserNavigation): Promise<BrowserNavigateRefusal | null> {
    return this.pend(navigation, () => this.go(navigation));
  }

  /** Show, close or open one of the browser's tabs for the person, taking the
   *  page on the way as going to an address does: the row of tabs is where
   *  they ask for it, with no reason to look for the hold first. Resolves to
   *  why nothing was done, or null. */
  async actOnTab(navigation: TabNavigation): Promise<BrowserNavigateRefusal | null> {
    const server = this.server;
    if (!server || this.state.phase !== 'live') return 'not_running';
    return this.pend(navigation, async () => {
      const taken = await this.held(server);
      // The person handed back or took again while it was out: theirs is the last word.
      if (taken === 'gone' || this.server !== server) return null;
      return taken === 'held' ? this.go(navigation) : 'failed';
    });
  }

  /** Open a blank tab in front for the person, whose start page then takes
   *  their keys (`openedTab`), as a browser's new tab does. Nothing while no
   *  browser is live or a tab they opened is still on its way, so a key
   *  pressed twice opens one. */
  async openTab(): Promise<BrowserNavigateRefusal | null> {
    if (this.state.phase !== 'live' || opensTab(this.state.pending)) return null;
    return this.actOnTab({ action: 'new_tab' });
  }

  /** The start page of the tab the person opened took their keys. */
  startPageFocused(): void {
    this.update({ openedTab: null });
  }

  /** Shows *navigation* as on its way for as long as *work* runs. A switch
   *  that went through retires those asked before it: each waits to see its own
   *  tab shown, which one overtaken never is. */
  private async pend<T>(navigation: BrowserNavigation, work: () => Promise<T>): Promise<T> {
    this.update({ pending: [...this.state.pending, navigation] });
    let done = false;
    try {
      const result = await work();
      done = result === null;
      return result;
    } finally {
      const at = this.state.pending.indexOf(navigation);
      const overtakes = done && navigation.action === 'show_tab';
      this.update({
        pending: this.state.pending.filter((one, i) => one !== navigation && !(overtakes && i < at && one.action === 'show_tab')),
      });
    }
  }

  private async go(navigation: BrowserNavigation): Promise<BrowserNavigateRefusal | null> {
    const server = this.server;
    if (!server || this.state.control !== 'held') return 'not_held';
    this.idleRenewals = 0;
    const hold = this.holds;
    const ours = () => this.server === server && this.state.control === 'held' && this.holds === hold;
    // One at a time: two in flight can land in either order on the machine. One
    // that waited out a hold the person ended goes nowhere under their next.
    const going = this.going
      .then(() => (ours() ? server.navigate(this.holder, navigation) : 'not_held' as const))
      .catch(() => 'failed' as const);
    this.going = going;
    const answer = await going;
    const refusal = typeof answer === 'string' ? answer : null;
    if (typeof answer !== 'string') {
      // A tab the person opened lands once it is the one shown, as a switch to it does.
      const opened = answer?.tab ?? null;
      const lands: BrowserNavigation = opened === null ? navigation : { action: 'show_tab', tab: opened };
      await this.until(() => (this.server !== server || landed(lands, this.state.tabs) ? true : undefined), LAND_WAIT_MS);
      if (opened !== null && this.server === server && landed(lands, this.state.tabs)) this.update({ openedTab: opened });
    }
    if (refusal === 'not_held' && ours()) this.update({ control: 'none' });
    return refusal;
  }

  /**
   * Open an address for the person, doing what they would by hand: open the browser
   * if it is closed, take the page, then go there. Each step is tried once on a
   * watch; one that ends under them starts them over on the next, waited for a
   * little while. Resolves to why nothing opened, or null when a later visit, or
   * nobody watching, dropped this one. *typed* is what the person typed or
   * clicked, which the computer reads as an address bar does.
   */
  async visit(typed: string): Promise<BrowserVisitRefusal | null> {
    const ticket = ++this.visits;
    const handBacks = this.handBacks;
    this.update({ visiting: typed });
    this.wake();
    const current = () => ticket === this.visits && handBacks === this.handBacks;
    try {
      for (;;) {
        const server = await this.until(() => (!current() ? null : this.server ?? undefined), WATCH_WAIT_MS);
        if (!server) return null;
        const outcome = await this.visitOn(server, typed, current, () => current() && this.server === server);
        if (outcome !== 'unwatched') return outcome;
      }
    } finally {
      if (ticket === this.visits) this.update({ visiting: null });
    }
  }

  /** A visit's steps on one watch; `unwatched` once the watch, or the visit, is over. */
  private async visitOn(
    server: BrowserServer,
    url: string,
    current: () => boolean,
    carried: () => boolean,
  ): Promise<BrowserVisitRefusal | null | 'unwatched'> {
    const settled = () => this.until<BrowserPhase | null>(() => {
      if (!carried()) return null;
      const { phase, control } = this.state;
      return isTransient(phase) || control === 'taking' ? undefined : phase;
    });
    // A close still on its way shows the page live and held, and the machine runs
    // it and this visit's navigation in either order, so one of them would undo
    // the other. Asked after the close, this visit goes once it lands, opening
    // the browser again if it closed, which the close shows on this watch even
    // when an earlier watch sent it.
    const closing = this.closingFor(server);
    if (closing) {
      await closing;
      if (!carried()) return 'unwatched';
    }
    // Each step goes on only while the watch it waited on is the one there now:
    // a step taken after it ended would start, or take, with nobody looking.
    let phase = await settled();
    if (phase && isClosed(phase) && carried()) {
      this.open();
      phase = await settled();
    }
    if (!phase || !carried()) return 'unwatched';
    if (phase !== 'live') return 'not_running';
    // A navigation still out can end the hold this visit would go under.
    await this.going;
    if (!carried()) return 'unwatched';
    if (this.state.control !== 'held') {
      const taken = await this.held(server);
      if (!carried()) return 'unwatched';
      // Every viewer gets a hold of its own, so a take that came back empty, or
      // never came back, is a computer that did not answer.
      if (taken === 'refused' || taken === 'failed') return 'no_answer';
      // The person handed back or took again while it was out: theirs is the last word.
      if (taken === 'gone') return this.state.phase === 'live' ? null : 'not_running';
    }
    await this.going;
    if (!carried()) return 'unwatched';
    const refusal = await this.navigate({ action: 'open', url });
    // A watch that ended under the navigation took the hold with it, which is
    // why it was refused: the next watch tries again.
    if (refusal && !carried()) return 'unwatched';
    // A visit asked for after this one has the last word, toast included.
    return current() ? refusal : null;
  }

  takeControl(): void {
    const server = this.server;
    if (!server || this.state.control !== 'none') return;
    void this.take(server);
  }

  /** The page held by this view: at once if it is, once a take on its way
   *  lands, or taken now. */
  private held(server: BrowserServer): Promise<Take> {
    const { control } = this.state;
    if (control === 'held') return Promise.resolve('held');
    if (control === 'none') return this.take(server);
    return this.until<Take>(() => (this.state.control === 'held' ? 'held' : this.state.control === 'none' ? 'refused' : undefined))
      .then((taken) => taken ?? 'gone');
  }

  /** A take waits out this view's own hand-back still on its way, which would
   *  otherwise land after it and end the hold it grants. */
  private take(server: BrowserServer): Promise<Take> {
    this.update({ control: 'taking' });
    const take = ++this.takes;
    // Sent only while this is still the take this watch is waiting on: a hold
    // granted to a view that let go keeps the agent out until its release lands.
    const send = () => this.server === server && take === this.takes && this.state.control === 'taking'
      ? server.control(this.holder, 'take')
      : Promise.resolve(false);
    return (this.releasing ? this.releasing.then(send) : send()).then(
      (held) => this.took(server, take, held ? 'held' : 'refused'),
      () => this.took(server, take, 'failed'),
    );
  }

  private took(server: BrowserServer, take: number, outcome: Exclude<Take, 'gone'>): Take {
    if (this.server !== server || this.state.control !== 'taking' || take !== this.takes) {
      // A hold granted after this view let go, as when its watch ended with the
      // take in flight and the release landed first, would keep the agent out
      // for its minute with nobody holding it. A newer take of this view's own,
      // in flight or held, keeps it.
      if (outcome === 'held' && this.state.control === 'none') this.release(server, this.surface.takeUps());
      return 'gone';
    }
    this.update({ control: outcome === 'held' ? 'held' : 'none' });
    if (outcome === 'held') {
      this.idleRenewals = 0;
      this.renewLater(server, ++this.holds);
      this.surface.held();
    }
    return outcome;
  }

  /** The person hands the page back. */
  releaseControl(): void {
    // A visit still opening the browser takes the page once it is up, so
    // handing back before that take drops the visit too.
    const visiting = this.state.visiting !== null;
    if (this.state.control === 'none' && !visiting) return;
    this.handBacks += 1;
    this.letControlGo();
    if (visiting) this.update({ visiting: null });
  }

  /** The hold goes back without the person asking: the view closed, gave up,
   *  or they left it idle. A visit they asked for still goes. */
  private letControlGo(): void {
    if (this.state.control === 'none') return;
    // What the person still has down goes with the hand-back, which the machine
    // lets go of before the hold ends. Sent on the stream, it could land after
    // the hand-back, which goes on a request of its own, or not at all.
    const ups = this.surface.takeUps();
    this.update({ control: 'none' });
    if (this.server) this.release(this.server, ups);
    else this.surface.keep(ups);
  }

  private release(server: BrowserServer, ups: BrowserInput[]): void {
    // A take waits out every hand-back still going, not just the last: an older
    // one landing after the take would end the hold it granted, the holder
    // being the same.
    const releasing = Promise.all([this.releasing, this.handBack(server, ups)]).then(() => {});
    this.releasing = releasing;
    void releasing.then(() => { if (this.releasing === releasing) this.releasing = null; });
  }

  /** Hands the hold back with *ups*, asking again while the machine does not
   *  answer, or keeps the hold because it could not let go of them: until then,
   *  what the person had down may still be down on the page. Asking again lets
   *  go of nothing twice, since the machine lets go only within the hold it
   *  ends. Ups never delivered wait for the next connection. */
  private async handBack(server: BrowserServer, ups: BrowserInput[]): Promise<void> {
    const releases = ups.flatMap((input) => releaseOf(input) ?? []).slice(0, MAX_RELEASES);
    for (const wait of [0, ...RELEASE_RETRY_MS]) {
      if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait));
      try {
        if (!(await server.control(this.holder, 'release', releases))) return;
      } catch {
        // Unanswered: it may not have reached the machine.
      }
    }
    this.surface.keep(ups);
  }

  private stopRenewing(): void {
    if (this.controlTimer !== null) clearTimeout(this.controlTimer);
    this.controlTimer = null;
  }

  /** Renews hold number *hold* until it ends. A reply that lands after the
   *  person handed it back and took the page again belongs to the old hold,
   *  and touches neither the new one nor its timer. */
  private renewLater(server: BrowserServer, hold: number): void {
    const ours = () => this.server === server && this.state.control === 'held' && this.holds === hold;
    this.controlTimer = setTimeout(() => {
      this.controlTimer = null;
      // A page that takes the person's input with no word to this view is
      // handed back only by looking away (the watch ending).
      // A Google sign-in open in the person's Chrome is them using the page.
      if (this.surface.seesInput && this.state.native?.signin !== 'open') this.idleRenewals += 1;
      if (this.idleRenewals >= CONTROL_IDLE_RENEWALS) {
        this.letControlGo();
        return;
      }
      server.control(this.holder, 'renew').then(
        (held) => {
          if (!ours()) return;
          if (held) this.renewLater(server, hold);
          else this.update({ control: 'none' });
        },
        () => { if (ours()) this.update({ control: 'none' }); },
      );
    }, CONTROL_RENEW_MS);
  }

  /** A look replaces the stream, whose new address the answer may hold; the
   *  app's page stays until an answer says otherwise. */
  private dropSocket(): void {
    if (this.timer !== null) clearTimeout(this.timer);
    this.timer = null;
    this.stream.stop();
  }

  /** Makes `next` the surface showing the page; the patch that says whether it
   *  is native, for the caller's own update. */
  private showOn(next: PageSurface): Partial<Pick<BrowserViewState, 'native'>> {
    if (next !== this.surface) {
      this.surface.leave();
      this.surface = next;
    }
    return next === this.stream ? { native: null } : {};
  }

  private land(answer: BrowserViewAnswer, why: Ask): void {
    const opens = this.opensWhenInstalled;
    if (answer.state !== 'installing') this.opensWhenInstalled = false;
    else if (why === 'start' || why === 'chrome') this.opensWhenInstalled = true;
    // Only a start opens the browser, and the polls while it installed only looked.
    if (opens && why !== 'start' && answer.state === 'idle') {
      this.check('start');
      return;
    }
    if (answer.state === 'running') {
      this.redial = null;
      const server = this.server;
      if (!server) return;
      const surface = server.native && answer.native && this.nativeElsewhere !== server ? this.native : this.stream;
      this.update({ ...this.showOn(surface), noXvfb: answer.no_xvfb ?? null });
      surface.show(server, answer);
      return;
    }
    // No browser to hold, and the hold went with it. The next one may start in
    // this run of the app, whichever run hosted the last.
    this.nativeElsewhere = null;
    this.update({ phase: answer.state, frame: null, pageUrl: null, pageLoading: false, tabs: [], closedForRoom: null, control: 'none', noXvfb: answer.no_xvfb ?? null, ...this.showOn(this.stream) });
    // A download takes minutes, and nothing else says when it ends.
    if (answer.state === 'installing') {
      this.redial = null;
      this.timer = setTimeout(() => { this.timer = null; this.check('recheck'); }, INSTALL_RECHECK_MS);
      return;
    }
    // The agent was just seen opening it: the server is asked again, since the
    // browser it brings up may sit behind a new address, rather than the old one tried.
    if (answer.state === 'idle' && Date.now() - this.pokedAt < POKE_WINDOW_MS) {
      this.redial = null;
      this.timer = setTimeout(() => { this.timer = null; this.check('recheck'); }, POKE_RECHECK_MS);
      return;
    }
    if (answer.state === 'idle' && this.redial) {
      this.dialLater();
      return;
    }
    this.redial = null;
  }

  private closed(code: number, url: string): void {
    if (this.closingFor(this.server)) return;
    const lingering = this.redial !== null && this.state.phase !== 'reconnecting';
    if (code === CLOSE_REVOKED) {
      this.redial = null;
      if (lingering) return;
      this.update({ phase: 'reconnecting' });
      this.askAgain(url);
      return;
    }
    if (!lingering) {
      this.update({ phase: 'reconnecting' });
      this.redial ??= { url, delays: RETRY_DELAYS_MS };
    }
    this.dialLater();
  }

  /** The next try on the schedule, or, once it has run out, the server asked
   *  again from a reconnect and the old URL let go behind a closed answer. */
  private dialLater(): void {
    const redial = this.redial;
    if (!redial) return;
    const [delay, ...rest] = redial.delays;
    if (delay === undefined) {
      this.redial = null;
      if (this.state.phase === 'reconnecting') this.askAgain(redial.url);
      return;
    }
    this.redial = { url: redial.url, delays: rest };
    this.timer = setTimeout(() => { this.timer = null; this.stream.connect(redial.url); }, delay);
  }

  /** The view gave up. A hold would only keep the agent out of a page the
   *  person can no longer see or reach, so it goes back. */
  private fail(): void {
    this.letControlGo();
    this.update({ phase: 'failed' });
  }

  private askAgain(dropped: string): void {
    if (this.asksWithoutStream >= MAX_ASKS_WITHOUT_STREAM) {
      this.fail();
      return;
    }
    this.asksWithoutStream += 1;
    this.check('look', dropped);
  }
}
