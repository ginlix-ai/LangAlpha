import type { BrowserPage, NativeBrowserHost } from '@/lib/desktop';
import { holdArea, isOverlaid, onOverlaid } from '@/lib/overlayLayer';
import type { BrowserInput, BrowserTab } from './browserProtocol';
import type { BrowserServer } from './browserStream';
import type { PageSurface, SurfaceOwner } from './browserSurface';

/** Where a Google sign-in for the native page stands: Google refuses an
 *  embedded browser, so the person signs in in Chrome, `open` while they do. */
export type NativeSignin = 'none' | 'needed' | 'open';

/** What the view shows of a page the desktop app draws natively. */
export interface NativeView {
  signin: NativeSignin;
  /** Asked to open Chrome, and this Mac has none. */
  reason?: 'no_chrome';
}

const NO_SIGNIN: NativeView = Object.freeze({ signin: 'none' });

/** Asks again for a cover the app could not apply, as when the agent opened a
 *  tab while the still was being taken, this many times while it is wanted. */
const COVER_TRIES = 3;
const COVER_RETRY_MS = 150;

/** What the native page needs of the session: the person's touch and hand-back
 *  are the session's hold, and a browser gone from the app is the server's to say. */
export interface NativeOwner extends SurfaceOwner {
  takeControl(): void;
  releaseControl(): void;
  /** The person is using the page they hold, so it is not idle. */
  active(): void;
  /** The app's tabs all closed, so the browser may have: the server is asked. */
  lost(): void;
  /** This shell does not host the browser, so the page is streamed instead. */
  elsewhere(): void;
  /** The page held for the person, taken if it is not: whether it is now. */
  holdFor(): Promise<boolean>;
}

/**
 * The page drawn by the desktop app on this very Mac, as a native view placed
 * over the panel's stage. No stream, no frame and no input of this view's own:
 * the app says what the page is, and the person's first touch on it takes the
 * page for them. Told whether the hold is theirs, the app lets none of their
 * input reach a page they do not hold, so that touch reaches only the take.
 * Web overlays cannot draw over a native view, so while one overlaps it the
 * app swaps it for a still (`@/lib/overlayLayer`).
 */
export class NativeSurface implements PageSurface {
  private host: NativeBrowserHost | null = null;
  /** Ends listening to the app, for the watch it was started on. */
  private off: { server: BrowserServer; stop: () => void } | null = null;
  /** The app showed a tab on this listen, so none left means it closed. */
  private hadTabs = false;
  /** The stage the view is placed over, while it is. */
  private placed: (() => void) | null = null;
  /** Places the view where it is again, while it is placed. */
  private reput: (() => void) | null = null;
  private covered = false;
  /** A cover answered after a later one must not leave its still up. */
  private generation = 0;
  private still: string | null = null;
  private readonly stillListeners = new Set<() => void>();
  private readonly newTabListeners = new Set<() => void>();

  constructor(private readonly owner: NativeOwner) {}

  /** A shell that says when the person uses the page lets an unused hold go
   *  idle; on one that does not, only looking away hands it back. */
  get seesInput(): boolean {
    return !!this.host?.onActive;
  }

  show(server: BrowserServer): void {
    const host = server.native ?? null;
    if (this.off?.server !== server && host) this.listen(server, host);
    this.owner.update({ phase: 'live', frame: null, native: this.owner.getSnapshot().native ?? NO_SIGNIN });
  }

  stop(): void {
    this.off?.stop();
    this.off = null;
    this.hadTabs = false;
  }

  leave(): void {
    this.stop();
  }

  /** Nothing reached the page through this view, so there is nothing to let go of. */
  takeUps(): BrowserInput[] {
    return [];
  }

  keep(): void {}

  /** The app hears one first touch per placing, so a page handed back, or a
   *  take refused (another viewer holds it), is placed again to hear the next. */
  letGo(): void {
    this.host?.setHeld(false);
    if (this.placed) this.host?.armTouch();
  }

  held(): void {
    this.host?.setHeld(true);
  }

  /** Places the view over `stage` and keeps it there as the stage moves, until
   *  the returned call takes it out. */
  place(stage: HTMLElement): () => void {
    const host = this.host;
    if (!host) return () => {};
    let last = '';
    const put = (force: boolean) => {
      const { left: x, top: y, width, height } = stage.getBoundingClientRect();
      const key = `${x},${y},${width},${height}`;
      if (!force && key === last) return;
      last = key;
      void host.show({ x, y, width, height });
    };
    put(true);
    // Said on every placing, so a shell first hears it from a page that keeps it current.
    host.setHeld(this.owner.getSnapshot().control === 'held');
    this.reput = () => put(true);
    const releaseArea = holdArea(stage);
    const offOverlaid = onOverlaid(() => this.cover(host, isOverlaid()));
    this.cover(host, isOverlaid());
    // Measured every frame, since the panel moves the stage by transforms and
    // width springs (sliding in, a sheet dragged, a split folding away) that
    // neither resize the stage nor scroll anything, and a native view does not
    // follow CSS. A frame whose stage has not moved sends nothing.
    let frame = requestAnimationFrame(function follow() {
      put(false);
      frame = requestAnimationFrame(follow);
    });
    const unplace = () => {
      if (this.placed !== unplace) return;
      this.placed = null;
      this.reput = null;
      cancelAnimationFrame(frame);
      offOverlaid();
      releaseArea();
      void host.hide();
      host.setHeld(false);
      this.cover(host, false);
    };
    this.placed = unplace;
    return unplace;
  }

  /** The still standing in for the covered view, or null while it is live. */
  getStill = (): string | null => this.still;

  subscribeStill = (listener: () => void): (() => void) => {
    this.stillListeners.add(listener);
    return () => { this.stillListeners.delete(listener); };
  };

  /** Hear Cmd+T in the native page, which takes the keys itself, on the watch
   *  it shows: the Browser tab opens the tab (`useNewTabKey`), and says why
   *  none opened. */
  subscribeNewTab = (listener: () => void): (() => void) => {
    this.newTabListeners.add(listener);
    return () => { this.newTabListeners.delete(listener); };
  };

  /** Opens the person's Chrome for a Google sign-in the native page refuses.
   *  The person takes the page for it, as any act of theirs from the tab does,
   *  so none starts while the agent or another viewer holds it. */
  async openChromeSignin(): Promise<void> {
    const open = this.host?.openChromeSignin;
    if (!open || !(await this.owner.holdFor())) return;
    const answer = await open();
    const view = this.owner.getSnapshot().native;
    if (answer.reason === 'no_chrome' && view && view.signin !== 'none') this.owner.update({ native: { ...view, reason: 'no_chrome' } });
  }

  private listen(server: BrowserServer, host: NativeBrowserHost): void {
    this.stop();
    this.host = host;
    const ours = () => this.owner.watching() === server && this.owner.getSnapshot().native !== null;
    const offPage = host.onPage((page) => { if (this.owner.watching() === server) this.page(page); });
    const offTouched = host.onTouched(() => { if (ours()) this.owner.takeControl(); });
    const offActive = host.onActive?.(() => {
      if (ours() && this.owner.getSnapshot().control === 'held') this.owner.active();
    });
    const offKey = host.onKey((action) => {
      if (!ours()) return;
      switch (action) {
        case 'hand-back':
          if (this.owner.getSnapshot().control === 'held') this.owner.releaseControl();
          break;
        case 'new-tab':
          for (const listener of [...this.newTabListeners]) listener();
          break;
      }
    });
    this.off = {
      server,
      stop: () => {
        offPage();
        offTouched();
        offActive?.();
        offKey();
      },
    };
    void host.pageNow().then((page) => {
      if (!ours()) return;
      if (page) this.page(page);
      else this.owner.elsewhere();
    });
  }

  private page(page: BrowserPage): void {
    if (page.tabs.length === 0) {
      // No address is left to show, and the browser closed with its last tab,
      // which the agent or the app did: the server says what is open now.
      this.owner.update({ pageUrl: null, native: NO_SIGNIN, tabs: [] });
      if (this.hadTabs) {
        this.hadTabs = false;
        this.owner.lost();
      }
      return;
    }
    // A view placed before the browser had a tab had nothing to draw: placed
    // again, the app draws the tab it has now.
    if (!this.hadTabs) this.reput?.();
    this.hadTabs = true;
    const active = page.tabs.find((tab) => tab.active) ?? page.tabs[0];
    // The row of tabs reads the app's tabs as the stream's viewers read the
    // engine's: the app pushes each change, where the engine names its tabs
    // only after a command.
    const tabs: BrowserTab[] = page.tabs.map((tab) => ({
      id: tab.id, url: tab.url, title: tab.title ?? '', active: tab.active, loading: tab.loading === true,
    }));
    const counted = typeof page.closedForRoom === 'number' ? { closedForRoom: page.closedForRoom } : {};
    this.owner.update({ pageUrl: page.url ?? active.url ?? null, native: this.signinOf(page), tabs, ...counted });
  }

  /** The sign-in the page asks for, the same object while it is unchanged. */
  private signinOf(page: BrowserPage): NativeView {
    const shown = this.owner.getSnapshot().native ?? NO_SIGNIN;
    let signin: NativeSignin = 'none';
    if (this.host?.openChromeSignin) {
      if (page.chromeSignin === 'open') signin = 'open';
      else if (page.needsChrome) signin = 'needed';
    }
    if (signin === 'none') return NO_SIGNIN;
    if (signin === shown.signin) return shown;
    return shown.reason && signin === 'needed' ? { signin, reason: shown.reason } : { signin };
  }

  /** Covering takes the view out so overlays can draw where it was, and the
   *  still the app answers stands in its place until it is back. */
  private cover(host: NativeBrowserHost, on: boolean): void {
    if (on === this.covered) return;
    this.covered = on;
    this.ask(host, on, ++this.generation, COVER_TRIES);
  }

  /** A cover answered with no still was not applied, the app having had no
   *  tab to take one of or another tab come to the front meanwhile, so it is
   *  asked again while still wanted rather than left uncovered. */
  private ask(host: NativeBrowserHost, on: boolean, mine: number, tries: number): void {
    void host.cover(on).then((image) => {
      if (mine !== this.generation) return;
      if (on && image === null && tries > 1) {
        setTimeout(() => { if (mine === this.generation) this.ask(host, on, mine, tries - 1); }, COVER_RETRY_MS);
        return;
      }
      this.setStill(on ? image : null);
    });
  }

  private setStill(next: string | null): void {
    if (next === this.still) return;
    this.still = next;
    for (const listener of [...this.stillListeners]) listener();
  }
}
