/**
 * Bridge to the Electron desktop shell, injected by its preload script.
 *
 * Undefined in every browser build, so treat desktop as an enhancement and keep
 * the browser path alive at each call site. The shell updates on its own slow
 * cadence while this app deploys continuously, so a new web build must never
 * require a new shell: feature-detect each method, never the version.
 *
 * Signing in needs nothing from this side: the shell intercepts that authorize
 * navigation itself and hands the code back through this app's own /callback
 * route. `beginMcpOAuth` is a different flow with a different shape, and the
 * comment on it says why it cannot work the same way.
 */
import type { PageLinkSpec } from '@/utils/rateLimitError';

/** What the shell will accept for a PDF export; everything is optional. */
export interface SavePdfOptions {
  /** Suggested filename. The shell sanitizes it and appends `.pdf`. */
  fileName?: string;
  landscape?: boolean;
  /** 0.1 to 2. Clamped by the shell rather than rejected. */
  scale?: number;
  pageSize?:
    | 'A0' | 'A1' | 'A2' | 'A3' | 'A4' | 'A5' | 'A6'
    | 'Legal' | 'Letter' | 'Tabloid' | 'Ledger';
  /** Comma-separated 1-based pages or ranges, e.g. `1-3, 7`. */
  pageRanges?: string;
  /** Defaults to true; false drops backgrounds the way a browser does. */
  printBackground?: boolean;
  /** Tagged reading order, defaults to true. */
  tagged?: boolean;
  /** PDF outline built from the heading tree, defaults to true. */
  outline?: boolean;
}

/**
 * Deliberately three outcomes, not a boolean. A caller falls back to browser
 * print when the method is absent, but must NOT fall back on `canceled`:
 * reopening a print dialog the user just dismissed is the one response that
 * reads as the app ignoring them.
 */
export type SavePdfResult =
  | { saved: true }
  | { canceled: true }
  | { error: string };

/**
 * An armed connector flow. `flowId` names it in every later call, so a page that
 * starts a second connect while the first is still going cannot bind or cancel
 * the wrong one -- which the Brokerages tab makes ordinary, since it leaves the
 * other rows clickable on purpose.
 */
export interface McpOAuthFlow {
  redirectUri: string;
  flowId: string;
}

/**
 * Remote control: the shell's background helper, which lets the agent use
 * this Mac or Windows PC as one of the user's computers, reached through a
 * tunnel. On a PC the helper runs in a Linux environment (WSL). Where it
 * cannot run, the shell reads nothing of the helper's and says why.
 */
export type RemoteControlStatus =
  | {
      supported: false;
      reason: 'platform' | 'os_version' | 'not_packaged';
      service: 'off';
      helper: null;
      paired: false;
      fingerprint: null;
      account: string;
    }
  | {
      supported: true;
      /** The login item: on, off (never registered, or paused), or waiting for the user in System Settings (macOS). */
      service: 'on' | 'off' | 'needs_approval';
      /** The helper's own state; null when it has none or the service is off. */
      helper: 'unpaired' | 'connecting' | 'connected' | 'refused' | null;
      /** Whether the helper holds a paired tunnel. */
      paired: boolean;
      /** The helper's SSH host key fingerprint, as a computer's `ssh.fingerprint` reports it; null before pairing. */
      fingerprint: string | null;
      /** The macOS or Windows account whose files and commands the agent can use. */
      account: string;
      /**
       * Windows, before pairing: the Linux environments of the person's own that
       * the agent could work in instead of a new one. None on a Mac.
       */
      linux?: { id: string; name: string }[];
      /**
       * A restart of the helper: under way, or given up on after the shell's
       * own tries left it gone. Absent, with `attempts`, on an older shell.
       */
      recovery?: 'restarting' | 'failed' | null;
      /** Logins tried since the tunnel was last up, while `helper` is connecting. */
      attempts?: number;
    };

export type RemoteControlError =
  | 'unsupported'
  | 'bad_url'
  /** The user said no in the shell's own confirmation. */
  | 'cancelled'
  | 'needs_approval'
  /** Windows: WSL was just installed, or waits for a restart. The app opens again after it. */
  | 'needs_restart'
  | 'not_started'
  | 'failed'
  /** A Mac paired before was left running as it was: it could not be taken down, or a
   *  helper replacing it in place kept it when the new pairing failed. */
  | 'not_replaced'
  | 'timeout'
  /** This side's, not the shell's: no method, a channel that threw, or no answer. */
  | 'unavailable';

/** GB of a PC's memory: all of it, what Linux can be given, and what it is; `share` null is Windows' own half. */
export interface LinuxMemory {
  total: number;
  least: number;
  most: number;
  share: number | null;
}

/** `kept` is a change that did not work out, with the setting back as it was; `failed` one that may not be. */
export type LinuxMemoryError = 'cancelled' | 'busy' | 'kept' | 'failed';
export type LinuxMemoryResult = { ok: true } | { ok: false; error: LinuxMemoryError };

export type RemoteControlResult =
  | { ok: true; status: RemoteControlStatus }
  | {
      ok: false;
      error: RemoteControlError;
      /** For `failed`, and `not_replaced` where the pairing failed: the deployment's own sentence. */
      message?: string;
      /** Null only for `unavailable`. */
      status: RemoteControlStatus | null;
    };

/**
 * How far turning remote control on has come, on a PC: Windows and WSL are
 * checked, the Linux environment is downloaded and set up, the PC connects. A
 * step an earlier try finished is passed over. `percent` only of a download.
 */
export interface RemoteControlProgress {
  step: 'windows' | 'download' | 'linux' | 'connect';
  percent?: number;
}

/** What a desktop notification is about; the shell filters by the user's per-kind switches. */
export type DesktopNotificationKind = 'turn' | 'needs_input' | 'wakeup' | 'automation' | 'started';

export interface DesktopNotification {
  /** The thread id. One notification per thread, so a run's start is replaced by its result. */
  id: string;
  kind: DesktopNotificationKind;
  title: string;
  /** macOS shows it on its own line; elsewhere the shell folds it into the body. */
  subtitle?: string;
  body: string;
  /** The app path a click opens in the main window. */
  path: string;
  silent?: boolean;
}

export interface DesktopNotifyResult {
  shown: boolean;
  reason?: 'disabled' | 'watching' | 'unsupported';
}

export interface AttentionThread {
  id: string;
  title: string;
  path: string;
  state: 'running' | 'unread' | 'needs_input';
}

/** A symbol the quote API can price; `index` symbols are asked for as indices (GSPC, not ^GSPC). */
export interface QuoteRef {
  symbol: string;
  kind: 'index' | 'stock';
}

/** One thing beside the menu bar icon: the portfolio's day, or one symbol. */
export type MenubarItem = { kind: 'portfolio' } | QuoteRef;

export type PanelSectionId = 'market' | 'portfolio' | 'watchlist' | 'agent';

/** A formatted line for the menu bar, e.g. `NVDA −5.60%`. The shell lays them out; the page formats them. */
export interface TrayItemText {
  text: string;
}

export interface DesktopSettings {
  notifications: {
    turn: boolean;
    needs_input: boolean;
    wakeup: boolean;
    automation: boolean;
    started: boolean;
  };
  menubar: {
    enabled: boolean;
    /** What sits beside the icon, in order. Empty for the icon alone. At most 8. */
    items: MenubarItem[];
    /** With more than one item: one slot cycling, or up to three side by side. */
    style: 'rotate' | 'side';
    /** 2 to 30. */
    rotateSeconds: number;
    show: 'change' | 'price' | 'both';
    /** Show the pre-market or after-hours move, tagged PM/AH, when there is one. */
    extendedHours: boolean;
    /** Off: the items stand alone, and the logo shows only while there are none. */
    logo: boolean;
  };
  panel: {
    /** All four, in display order. */
    sections: Array<{ id: PanelSectionId; visible: boolean }>;
    /** The market tiles, at most 4. */
    tiles: QuoteRef[];
    /** Null for the user's default watchlist. */
    watchlistId: string | null;
    /** 1 to 10. */
    watchlistRows: number;
  };
  /** The app icon's badge for threads waiting on the user: the number, a dot, or none. In a view, the one this platform draws. */
  badge: 'count' | 'dot' | 'off';
  openAtLogin: boolean;
  /** An Electron accelerator, or '' for none. */
  shortcut: string;
  /** Windows only: closing the last window leaves the app in the tray. */
  keepRunningInTray: boolean;
  /** Updates download by themselves and install on quit. Off, each one waits to be asked for. Absent on an older shell. */
  automaticUpdates?: boolean;
}

/** One level deep: each group may be given in part. */
export type DesktopSettingsPatch = {
  [K in keyof DesktopSettings]?: DesktopSettings[K] extends object
    ? Partial<DesktopSettings[K]>
    : DesktopSettings[K];
};

/** The settings plus what this platform can do, so a page offers only switches that work here. */
export interface DesktopSettingsView extends DesktopSettings {
  support: {
    menubarPanel: boolean;
    trayTitle: boolean;
    /** The logo can be hidden behind the items. Absent from a shell older than the switch. */
    trayLogo?: boolean;
    /** The badges this platform can draw. Absent where it draws none, and from a shell older than the choice. */
    badge?: Array<DesktopSettings['badge']>;
    openAtLogin: boolean;
    shortcut: boolean;
    keepRunningInTray: boolean;
    notificationActions: boolean;
    /** This build downloads its own updates, so they can be turned off. Absent on an older shell. */
    automaticUpdates?: boolean;
  };
  /** Set when the shortcut could not be registered, usually because another app holds it. */
  shortcutError?: string;
}

/** Commands the shell's menus send to the main window. */
export type DesktopMenuCommand =
  | 'new-thread'
  | 'new-workspace'
  | 'toggle-sidebar'
  | 'export-pdf'
  | 'open-settings'
  | 'go-chief-of-staff'
  | 'go-market'
  | 'go-automations'
  | 'go-orders'
  | 'open';

export type FinderStatus =
  | { state: 'off'; fingerprint: string }
  | { state: 'approval' | 'on'; fingerprint: string; computer: string; expires: number; failed?: boolean };

export type FinderRequest = { account: string | null; origin: string } & (
  | { action: 'account' | 'refresh' | 'disconnect' | 'open' }
  | { action: 'authorize'; computer: string }
  | { action: 'connect'; computer: string; fingerprint: string; token: string; expires: number }
);

export interface DesktopBridge {
  finder?(request: FinderRequest): Promise<FinderStatus | null>;
  readonly version: string;
  /**
   * Which of the shell's windows this page is in. `menubar` is the hidden
   * window behind the menu bar icon, the only page that posts notifications.
   * Absent on a shell older than the menu bar.
   */
  readonly windowRole?: 'main' | 'menubar' | 'other';
  notify?(notification: DesktopNotification): Promise<DesktopNotifyResult>;
  /** Remove these threads' notifications, once read anywhere. */
  clearNotifications?(ids: string[]): void;
  /** Dock badge and dock menu / jump list. `count` is unread plus needs-input threads. */
  setAttention?(attention: { count: number; threads: AttentionThread[] }): void;
  /** A notification's "Mark as read" button. Opening is handled by the shell. */
  onNotificationAction?(
    callback: (action: { id: string; action: 'mark-read'; path: string }) => void,
  ): () => void;
  /** Declare which menu commands this page handles; the shell enables only those. */
  setMenuCommands?(commands: DesktopMenuCommand[]): void;
  onMenuCommand?(callback: (command: { command: DesktopMenuCommand; path?: string }) => void): () => void;
  /** The packs this page offers; the shell's menus list a pack's items only while it is here. */
  setPacks?(packs: string[]): void;
  getDesktopSettings?(): Promise<DesktopSettingsView>;
  setDesktopSettings?(patch: DesktopSettingsPatch): Promise<DesktopSettingsView>;
  onDesktopSettings?(callback: (settings: DesktopSettingsView) => void): () => void;
  /**
   * Menu bar page only: the lines beside the icon. The shell rotates or joins
   * them (macOS), puts them in the tooltip (Windows) or atop the tray menu
   * (Linux), by the user's own layout settings. Empty for the icon alone.
   */
  setTrayItems?(items: TrayItemText[], options: { refreshMs: number }): void;
  /**
   * Menu bar page only: the shell asks for fresh lines every `refreshMs`. A
   * hidden page's own timers are throttled to once a minute, IPC is not.
   */
  onTrayRefresh?(callback: () => void): () => void;
  /** Menu bar page only: show the main window at `path` and close the panel. */
  openInMain?(path: string): void;
  /** Menu bar page only: close the panel. */
  hideMenubar?(): void;
  /** Node's process.platform: 'darwin' | 'win32' | 'linux'. */
  readonly platform: string;
  /**
   * Whether the shell hid this window's titlebar. Absent before shell 0.1.1.
   *
   * Per window, not per platform: the same install opens a frameless main
   * window and a framed account window, and a first launch is framed on macOS
   * too. Only the shell knows.
   *
   * Not to be trusted alongside `version` 0.0.0: a shell through 0.3.0 whose
   * page landed in a renderer without its window's switches reports `native`
   * whatever the frame (see the stamp in `index.html`).
   */
  readonly windowChrome?: 'hidden' | 'native';
  /**
   * The custom scheme this edition registers, without the `://`. Absent before
   * shell 0.2.1, and empty rather than absent on a shell that passes the switch
   * without a value.
   *
   * Needed because the two editions install side by side and answer on
   * different schemes, so anything addressing the app through the OS has to ask
   * which build this is instead of assuming.
   */
  readonly scheme?: string;
  /**
   * What the shell does that has no method to feature-detect, such as
   * `'integration-login'`. Ask with `includes`; absent on a shell older than
   * the list, which means none of them.
   */
  readonly capabilities?: readonly string[];
  /**
   * Tells the shell which theme the page settled on, and the user's choice
   * behind it, which the menu bar panel's material follows. Added in shell
   * 0.1.0; a shell older than the menu bar ignores the choice.
   */
  setTheme?(theme: 'light' | 'dark', preference?: 'light' | 'dark' | 'auto'): void;
  openExternal?(url: string): Promise<void>;
  /**
   * Whether this page now shows the account console in a frame of its own.
   * While it does, a console return the browser hands back comes here
   * (`onConsoleReturn`) rather than to a console window. Editions with a console.
   */
  setConsoleFramed?(framed: boolean): void;
  /** A console return for the page's frame of the console: the console URL a browser handed back. */
  onConsoleReturn?(callback: (url: string) => void): () => void;
  /**
   * Render this page to a PDF and let the user choose where it lands, with no
   * print dialog in between. Added in shell 0.1.2; feature-detect it.
   */
  savePdf?(options?: SavePdfOptions): Promise<SavePdfResult>;
  /**
   * Ask the shell to catch a connector's OAuth code on a loopback listener, and
   * answer with the `redirect_uri` to start the flow against. `returnUrl` is the
   * backend callback the shell drives this window to once a code lands.
   *
   * This one cannot be hidden in the shell the way sign-in is. A connector's
   * `redirect_uri` is bound into the flow when the backend mints it and checked
   * again at the token exchange, so it has to be settled before the request goes
   * out, not swapped in the navigation afterwards.
   *
   * Null is the ordinary answer when the shell has no listener free, and means
   * carry on exactly as a browser would. Added in shell 0.1.3.
   */
  beginMcpOAuth?(returnUrl: string): Promise<McpOAuthFlow | null>;
  /**
   * Hand the shell the `state` the backend minted for this flow, so it can tell
   * this flow's callback from anything else that reaches the loopback port.
   * Until it is called the armed flow accepts nothing. Answers whether the flow
   * was still there to bind. Added in shell 0.1.3, with `beginMcpOAuth`.
   */
  bindMcpOAuth?(flowId: string, state: string): Promise<boolean>;
  /**
   * Say that the flow just armed is not happening after all. Answers whether
   * there was one to stand down. Added in shell 0.1.3, with `beginMcpOAuth`.
   */
  cancelMcpOAuth?(flowId: string): Promise<boolean>;
  /** Login via this desktop's paired helper. Only the account digest comes back after consent. */
  signInChatGPT?(options: { machine: string; method: 'official' | 'codex'; fingerprint: string },
    onCode: (code: string) => void): Promise<string | { error: 'account_changed' } | null>;
  cancelChatGPTSignIn?(): void;
  /**
   * Where remote control stands on this Mac or PC. Every platform answers; only
   * a packaged app on macOS 13+ or Windows is `supported`. Like the two below,
   * null to a page the shell does not count as the app's. A Windows shell is
   * `supported` only to a page that says it knows of PCs, with `pc`.
   */
  getRemoteControl?(options?: { pc?: boolean }): Promise<RemoteControlStatus | null>;
  /**
   * Pair this machine with the pairing at `scriptUrl` and turn the helper on.
   * Settles once the helper has paired, failed, or given up waiting. `linux` is
   * the id of the person's own environment to work in, from the status; a PC
   * gets one of its own without it.
   */
  enableRemoteControl?(scriptUrl: string, options?: { linux?: string; pc?: boolean }): Promise<RemoteControlResult | null>;
  /** Steps of an enable under way. Windows only; absent elsewhere and on an older shell. */
  onRemoteControlProgress?(callback: (progress: RemoteControlProgress) => void): () => void;
  /** Restart the PC once the user confirms it in the shell's own dialog. Windows only. */
  restartComputer?(): Promise<boolean>;
  /** What Windows gives Linux of this PC's memory. Null off Windows, and where it could not be read. */
  getLinuxMemory?(): Promise<LinuxMemory | null>;
  /**
   * Change it, null for Windows' own half. Every Linux on the PC restarts for
   * it, which the user confirms in the shell's own dialog.
   */
  setLinuxMemory?(gb: number | null): Promise<LinuxMemoryResult | null>;
  /**
   * Turn the helper off and delete its folder, keys and tunnel with it.
   * Idempotent. On a PC the Linux environment and the files in it stay.
   */
  disableRemoteControl?(): Promise<RemoteControlStatus | null>;
  /**
   * Get remote control running again, whatever stopped it: restart the helper,
   * resume a paused one once the user confirms it in the shell's own dialog,
   * or open Login Items where macOS holds it. Absent on an older shell.
   */
  restartRemoteControl?(): Promise<RemoteControlStatus | null>;
  /** The app's own update. Asking also tells the shell this page shows it, so it holds back its own prompt. */
  getUpdateState?(): Promise<DesktopUpdateState | null>;
  /** Restart into the ready update, download an available one, or in notify mode open the download page. */
  installUpdate?(): Promise<void>;
  onUpdateState?(callback: (state: DesktopUpdateState) => void): () => void;
  /** The page no longer shows the update, so the shell offers it itself again. Absent on an older shell. */
  hideUpdates?(): Promise<void>;
  /**
   * The agent's browser, when this app hosts it as native tabs: place the
   * active tab over `bounds` in this window. False when there is no host or no tab.
   */
  showBrowser?(bounds: BrowserBounds): Promise<boolean>;
  /** Take the native view back out of this window. */
  hideBrowser?(): Promise<void>;
  /**
   * While on, the live view is out of the window so web overlays can draw where
   * it was; turning it on answers a still of the page (a data URL) for the page
   * to draw there, or null.
   */
  coverBrowser?(on: boolean): Promise<string | null>;
  /** Pushed on every navigation, title and tab change. */
  onBrowserPage?(callback: (page: BrowserPage) => void): () => void;
  /** The browser as it is now; null with no browser in this app. */
  getBrowserPage?(): Promise<BrowserPage | null>;
  /**
   * Whether the person holds the page now. Once the page has said, the shell
   * keeps their input off a page they do not hold. Absent on an older shell.
   */
  setBrowserHeld?(on: boolean): void;
  /** The person's first mouse or key input in the shown view, once per `showBrowser`. */
  onBrowserTouched?(callback: () => void): () => void;
  /** Heard every few seconds while the person uses the shown view. */
  onBrowserActive?(callback: () => void): () => void;
  /** A key in the shown view that is the Browser tab's, by what it does. */
  onBrowserKey?(callback: (action: BrowserKey) => void): () => void;
  /** Shift+Esc in the shown view, on a shell older than `onBrowserKey`. */
  onBrowserHandBack?(callback: () => void): () => void;
  /** Open the page in the real Chrome, where a Google sign-in is accepted. */
  openChromeSignin?(): Promise<{ ok: boolean; reason?: string }>;
}

/** The person's keys in the native view that are the Browser tab's, not the
 *  page's: Shift+Esc hands the page back, Cmd+T (Ctrl+T off a Mac) opens a tab. */
export type BrowserKey = 'hand-back' | 'new-tab';

/** CSS pixels in the page's viewport; the shell scales them by the window's zoom. */
export interface BrowserBounds {
  x: number;
  y: number;
  width: number;
  height: number;
}

/** What the natively hosted browser is showing, as far as the page reads it. */
export interface BrowserPage {
  url: string | null;
  /** `title` and `loading` are absent on a shell before the row of tabs. */
  tabs: { id: string; url: string; active: boolean; title?: string; loading?: boolean }[];
  /** How many tabs the computer closed to make room in this run of the app;
   *  absent on a shell that does not count them. */
  closedForRoom?: number;
  /** A Google sign-in page refuses embedded browsers; offer the real Chrome window. */
  needsChrome: boolean;
  /** `'open'` while the person signs in in Chrome; a shell before it says nothing. */
  chromeSignin?: 'open' | null;
}

/**
 * The app's own update, as the shell sees it. `available` is found but not
 * downloaded: a download from the release page in `mode: 'notify'`, or one the
 * shell makes when asked while `automatic` is off. `downloading` is that
 * download; `ready` is downloaded and installed by a restart. `stopsServer`
 * says a restart takes the server down with the app, which is so when the app
 * runs its own.
 */
export interface DesktopUpdateState {
  status: 'idle' | 'available' | 'downloading' | 'ready';
  version: string | null;
  currentVersion: string;
  channel: 'stable' | 'nightly';
  mode: 'auto' | 'notify';
  /** Updates download and install by themselves. Absent on an older shell, where they always do. */
  automatic?: boolean;
  /** A ready update installs on quit too; false when automatic updates were turned off after it downloaded. */
  installsOnQuit?: boolean;
  notesUrl: string | null;
  stopsServer: boolean;
}

declare global {
  interface Window {
    langalphaDesktop?: DesktopBridge;
  }
}


export const desktop: DesktopBridge | undefined =
  typeof window === 'undefined' ? undefined : window.langalphaDesktop;

// Every helper below is safe to call anywhere. A browser has no bridge, an
// older shell lacks the method, and a channel can throw once its window is
// going; each of those is the same quiet answer, so no call site needs a guard.

type Methods = {
  [K in keyof DesktopBridge as NonNullable<DesktopBridge[K]> extends (...args: never[]) => unknown ? K : never]-?: NonNullable<
    DesktopBridge[K]
  >;
};
type Method = keyof Methods;
type Args<K extends Method> = Methods[K] extends (...args: infer A) => unknown ? A : never;
type Answer<K extends Method> = Methods[K] extends (...args: never[]) => infer R ? R : never;

function has(name: Method): boolean {
  return typeof desktop?.[name] === 'function';
}

function call<K extends Method>(name: K, args: Args<K>): Answer<K> | undefined {
  const fn = desktop?.[name] as ((this: DesktopBridge, ...a: Args<K>) => Answer<K>) | undefined;
  return fn?.call(desktop!, ...args);
}

/** Whether the shell took the call. */
function fire<K extends Method>(name: K, ...args: Args<K>): boolean {
  if (!has(name)) return false;
  try {
    call(name, args);
    return true;
  } catch {
    return false;
  }
}

function listen<K extends Method>(name: K, ...args: Args<K>): () => void {
  try {
    return (call(name, args) as (() => void) | undefined) ?? (() => {});
  } catch {
    return () => {};
  }
}

async function ask<K extends Method>(name: K, ...args: Args<K>): Promise<Awaited<Answer<K>> | null> {
  try {
    return (await call(name, args)) ?? null;
  } catch {
    return null;
  }
}

/**
 * Whether this page is running inside the desktop shell at all.
 *
 * The bridge, and nothing about what it can do. Every version of the shell has
 * one, which is what makes this the question to ask when the consequence
 * follows from being in the app rather than from any particular capability:
 * an external navigation leaves for the system browser wherever this is true,
 * and the shell has been that way since long before any of these methods.
 */
export function isDesktopShell(): boolean {
  return desktop !== undefined;
}

/**
 * Whether the shell can have the account console framed in this page: it
 * takes the console's ways out from the page, since its bridge reaches only
 * the window's top page, and hands the page what the browser brings back.
 */
export function canFrameConsole(): boolean {
  return has('openExternal') && has('setConsoleFramed') && has('onConsoleReturn');
}

/** Tell the shell whether this page shows the console framed now. */
export function setConsoleFramed(framed: boolean): void {
  fire('setConsoleFramed', framed);
}

/** Hear the console returns the browser hands back to this page's frame. */
export function onConsoleReturn(callback: (url: string) => void): () => void {
  return listen('onConsoleReturn', callback);
}

/** Open `url` in the system browser. False where there is no shell to ask. */
export async function openExternal(url: string): Promise<boolean> {
  if (!has('openExternal')) return false;
  await call('openExternal', [url]);
  return true;
}

/** Whether this page runs in the desktop app on a Windows PC. */
export function appOnPc(): boolean {
  return desktop?.platform === 'win32';
}

/**
 * Whether this page runs in the desktop app on a Mac or PC that can pair
 * itself, so adding a computer here means this one. Read where the first run
 * decides to ask, and where a way out offers to set this machine up.
 *
 * Every Windows shell has the remote control methods, and one too old to run
 * it only says so when asked. The progress of a setup came with the shells
 * that can, so its method answers here, before anything is asked or drawn.
 */
export function canAddThisMac(): boolean {
  if (!canRemoteControl()) return false;
  return desktop?.platform === 'darwin' || (appOnPc() && has('onRemoteControlProgress'));
}

/**
 * Open a page of the account console: in this window in the desktop app,
 * which keeps the console beside the app, and in a new tab in a browser, so
 * the page left behind (a chat with a message half typed) survives. A page
 * with nothing to lose (`inPlace`) gives way in a browser too, so the way
 * back from the console is one tab.
 */
export function openConsolePage(url: string, { inPlace = false }: { inPlace?: boolean } = {}) {
  if (inPlace || isDesktopShell()) window.location.assign(url);
  else window.open(url, '_blank', 'noopener,noreferrer');
}

/** Follows an error's link from code rather than an anchor: a console page
 *  with `openConsole` (where the app shows the console's pages itself), a
 *  destination outside this SPA in a new tab, and anything else as a route. */
export function followErrorLink(
  link: PageLinkSpec,
  navigate: (to: string) => void,
  openConsole: (url: string) => void = openConsolePage,
) {
  if (link.console) openConsole(link.url);
  else if (link.external) window.open(link.url, '_blank', 'noopener,noreferrer');
  else navigate(link.url);
}

/**
 * Whether this shell can catch a connector's OAuth code on a loopback listener.
 *
 * The method, never the bridge: a shell old enough to predate the channel is
 * present and still cannot complete one of these. Pairs with `isDesktopShell`,
 * and the two are not interchangeable -- reading this one as "are we in the
 * app" makes an outdated shell answer the way a browser does, which is the one
 * place where the browser's answer is the dangerous one.
 */
export function canBeginMcpOAuth(): boolean {
  return has('beginMcpOAuth');
}

/**
 * Ask the shell to catch a connector's OAuth code, and answer with the
 * `redirect_uri` to mint the flow against. `returnUrl` is the backend callback
 * the shell drives this window to once a code lands.
 *
 * Every way of not getting one is the same answer, `undefined`: a browser, a
 * shell too old to know the channel, a shell with no listener free, a channel
 * that threw. Asking costs nothing anywhere.
 *
 * What the absence MEANS is the caller's to decide and is not the same in both
 * places. In a browser it means carry on with the hosted callback. In the shell
 * it means this connect cannot complete at all, because an authorize URL opens
 * in the system browser and the callback comes home to a cookie jar that never
 * saw the flow. `startMcpOauth` is where that is judged.
 */
export async function beginMcpOAuth(returnUrl: string): Promise<McpOAuthFlow | undefined> {
  const flow = await ask('beginMcpOAuth', returnUrl);
  // Both halves or neither. A shell that answered without one of them cannot
  // complete the flow, and treating that as 'no listener' puts the caller on
  // the browser path, which still works.
  return flow?.redirectUri && flow.flowId ? flow : undefined;
}

/**
 * Tell the shell which `state` the flow it armed will come back with.
 *
 * The two calls cannot be one: the redirect_uri has to reach the backend before
 * it will mint a flow, and the state does not exist until it has. The shell
 * refuses every callback for an unbound flow, so this is what turns an armed
 * listener into one that can actually complete, and the window between them is
 * closed rather than merely short.
 *
 * Answers whether the flow is now bound. False means the shell is no longer
 * holding this one -- a second connect in the same window supersedes the first,
 * and the loser must not go on to open a consent screen whose reply the
 * listener will refuse. A shell too old to know the channel armed nothing
 * anyway, and reports the same false.
 */
export async function bindMcpOAuth(flowId: string, state: string): Promise<boolean> {
  return (await ask('bindMcpOAuth', flowId, state)) === true;
}

/**
 * Release a listener armed for a flow that never launched.
 *
 * `beginMcpOAuth` has to be asked before the start request, because its answer
 * travels with it — so a start that fails leaves the shell holding a flow for a
 * code nobody is going to send. Saying so frees it now rather than at the
 * timeout, which arrives minutes later and reloads the window. Never reports: a
 * shell that cannot hear this still recovers on its own, just later.
 */
export async function cancelMcpOAuth(flowId: string): Promise<void> {
  await ask('cancelMcpOAuth', flowId);
}

/**
 * Whether this shell can turn remote control on and off again. All three
 * methods: offering a switch the shell could not turn back off would leave the
 * user with no way out but System Settings.
 */
export function canRemoteControl(): boolean {
  return has('getRemoteControl') && has('enableRemoteControl') && has('disableRemoteControl');
}

export function getRemoteControl(): Promise<RemoteControlStatus | null> {
  return ask('getRemoteControl', { pc: true });
}

/** A shell that cannot be asked, or gave no answer, fails as `unavailable`. */
export async function enableRemoteControl(scriptUrl: string, options?: { linux?: string }): Promise<RemoteControlResult> {
  const args: Args<'enableRemoteControl'> = appOnPc() ? [scriptUrl, { ...options, pc: true }] : [scriptUrl];
  return (await ask('enableRemoteControl', ...args)) ?? { ok: false, error: 'unavailable', status: null };
}

/** Hear the steps of an enable under way, on a PC. */
export function onRemoteControlProgress(callback: (progress: RemoteControlProgress) => void): () => void {
  return listen('onRemoteControlProgress', callback);
}

/** Whether this shell can restart the PC. */
export function canRestartComputer(): boolean {
  return has('restartComputer');
}

/** Restart the PC, which the shell confirms first. False when the user said no, or it could not be asked. */
export async function restartComputer(): Promise<boolean> {
  return (await ask('restartComputer')) ?? false;
}

/** Whether this shell can change how much of the PC's memory Linux gets. */
export function canSetLinuxMemory(): boolean {
  return appOnPc() && has('getLinuxMemory') && has('setLinuxMemory');
}

export function getLinuxMemory(): Promise<LinuxMemory | null> {
  return ask('getLinuxMemory');
}

export async function setLinuxMemory(gb: number | null): Promise<LinuxMemoryResult> {
  return (await ask('setLinuxMemory', gb)) ?? { ok: false, error: 'failed' };
}

/** The status it leaves, or null when the shell could not be asked. */
export function disableRemoteControl(): Promise<RemoteControlStatus | null> {
  return ask('disableRemoteControl');
}

/** Whether this shell can bring remote control back by itself; an older one leaves it to the app menu. */
export function canRestartRemoteControl(): boolean {
  return has('restartRemoteControl');
}

/** The status it leaves, or null when the shell could not be asked. */
export function restartRemoteControl(): Promise<RemoteControlStatus | null> {
  return ask('restartRemoteControl');
}

/**
 * Whether this page is the hidden window behind the menu bar icon, the one
 * page that posts notifications and sets the dock badge. False on a shell
 * older than the menu bar, which reports no role at all.
 */
export function isMenubarWindow(): boolean {
  return desktop?.windowRole === 'menubar';
}

/**
 * Whether this page is the app's main window. A shell older than window roles
 * reports none, and is taken as main when it can send menu commands at all,
 * since that shell has only the one window that could.
 */
export function isMainWindow(): boolean {
  const role = desktop?.windowRole;
  return role === 'main' || (role === undefined && has('onMenuCommand'));
}

export function canNotify(): boolean {
  return has('notify');
}

/** Posting nothing (no method, a channel that threw) answers `unsupported` rather than rejecting. */
export async function desktopNotify(notification: DesktopNotification): Promise<DesktopNotifyResult> {
  return (await ask('notify', notification)) ?? { shown: false, reason: 'unsupported' };
}

export function clearDesktopNotifications(ids: string[]): void {
  if (ids.length) fire('clearNotifications', ids);
}

export function desktopSetAttention(attention: { count: number; threads: AttentionThread[] }): void {
  fire('setAttention', attention);
}

export function onNotificationAction(
  callback: (action: { id: string; action: 'mark-read'; path: string }) => void,
): () => void {
  return listen('onNotificationAction', callback);
}

export function canReceiveMenuCommands(): boolean {
  return has('onMenuCommand');
}

export function setMenuCommands(commands: DesktopMenuCommand[]): void {
  fire('setMenuCommands', commands);
}

export function onMenuCommand(callback: (command: { command: DesktopMenuCommand; path?: string }) => void): () => void {
  return listen('onMenuCommand', callback);
}

/** Tell the shell which packs this page offers, so its menus leave out the pages of a pack the server lacks. */
export function setDesktopPacks(packs: readonly string[]): void {
  fire('setPacks', [...packs]);
}

/**
 * Whether Settings shows its Desktop app section. Reading and writing both: a
 * section that could show the values but not change them would only mislead.
 */
export function canDesktopSettings(): boolean {
  return has('getDesktopSettings') && has('setDesktopSettings');
}

export function getDesktopSettings(): Promise<DesktopSettingsView | null> {
  return ask('getDesktopSettings');
}

/** The settings the shell holds after the change, or null when it could not be asked. */
export function setDesktopSettings(patch: DesktopSettingsPatch): Promise<DesktopSettingsView | null> {
  return ask('setDesktopSettings', patch);
}

/** Settings changed anywhere: another window, the tray menu. */
export function onDesktopSettings(callback: (settings: DesktopSettingsView) => void): () => void {
  return listen('onDesktopSettings', callback);
}

/** Whether the shell tells this page about its own update. */
export function canShowUpdates(): boolean {
  return has('getUpdateState') && has('onUpdateState') && has('installUpdate');
}

export function getUpdateState(): Promise<DesktopUpdateState | null> {
  return ask('getUpdateState');
}

/** Undoes what asking for the state told the shell, for a page whose update button is gone. */
export function hideUpdates(): void {
  fire('hideUpdates');
}

export function onUpdateState(callback: (state: DesktopUpdateState) => void): () => void {
  return listen('onUpdateState', callback);
}

export function installUpdate(): Promise<void | null> {
  return ask('installUpdate');
}

export function canSetTrayItems(): boolean {
  return has('setTrayItems');
}

/** Menu bar page only: the lines beside the icon, [] for the icon alone. */
export function setTrayItems(items: TrayItemText[], options: { refreshMs: number }): void {
  fire('setTrayItems', items, options);
}

export function onTrayRefresh(callback: () => void): () => void {
  return listen('onTrayRefresh', callback);
}

/**
 * Show the main window at `path`, closing the menu bar panel. A shell without
 * the call still sends any app address but its own page to the main window,
 * so a plain navigation reaches the same place there, and in a browser it
 * simply goes.
 */
export function openInMain(path: string): void {
  if (!fire('openInMain', path)) window.location.assign(path);
}

/** Menu bar page only: close the panel. */
export function hideMenubar(): void {
  fire('hideMenubar');
}

/**
 * The desktop app's side of the agent's browser where the app hosts it as
 * native tabs, every call of it in one place. Each one answers quietly on a
 * shell that lacks it or throws, as every helper here does.
 */
export interface NativeBrowserHost {
  /** Resolves false when the shell placed nothing. */
  show: (bounds: BrowserBounds) => Promise<boolean>;
  hide: () => Promise<void>;
  /** The still of the page the shell answers when covering, or null. */
  cover: (on: boolean) => Promise<string | null>;
  /** The page as it is now: pushes come only on a change. Null where this
   *  shell does not host the computer's browser (another run of the app on
   *  this Mac does) or cannot say, so the view streams it instead. */
  pageNow: () => Promise<BrowserPage | null>;
  onPage: (listener: (page: BrowserPage) => void) => () => void;
  onTouched: (listener: () => void) => () => void;
  /**
   * The person is using the shown page, heard every few seconds while they do,
   * so a hold they keep using does not count as idle. Null on a shell that does
   * not say, where a hold is handed back only by looking away.
   */
  onActive: ((listener: () => void) => () => void) | null;
  /** The Browser tab's keys in the native page, which takes the keys itself;
   *  only `hand-back` on a shell older than `onBrowserKey`. */
  onKey: (listener: (action: BrowserKey) => void) => () => void;
  /** Null on a shell that cannot open Chrome for a Google sign-in. */
  openChromeSignin: (() => Promise<{ ok: boolean; reason?: string }>) | null;
  /**
   * Hear the person's next first touch. The shell reports one touch per
   * placing, so the view is placed again where it is.
   */
  armTouch: () => void;
  /**
   * Whether the person holds the page. The shell lets their input reach the
   * page only while they do, and their first click or key on one they do not
   * hold is only the touch.
   */
  setHeld: (on: boolean) => void;
}

/**
 * The app's native browser, or null on a shell that cannot draw it in its
 * window or cannot keep the person's input off a page they do not hold, where
 * the stream draws it instead.
 */
export function nativeBrowserHost(): NativeBrowserHost | null {
  if (!has('showBrowser') || !has('setBrowserHeld')) return null;
  let placed: BrowserBounds | null = null;
  const show = async (bounds: BrowserBounds) => (await ask('showBrowser', bounds)) === true;
  return {
    show: (bounds) => {
      placed = bounds;
      return show(bounds);
    },
    hide: async () => {
      placed = null;
      await ask('hideBrowser');
    },
    cover: async (on) => {
      const still = await ask('coverBrowser', on);
      return typeof still === 'string' && still.startsWith('data:image/') ? still : null;
    },
    pageNow: async () => (await ask('getBrowserPage')) ?? null,
    onPage: (listener) => listen('onBrowserPage', listener),
    onTouched: (listener) => listen('onBrowserTouched', listener),
    onActive: has('onBrowserActive') ? (listener) => listen('onBrowserActive', listener) : null,
    onKey: has('onBrowserKey')
      ? (listener) => listen('onBrowserKey', listener)
      : (listener) => listen('onBrowserHandBack', () => listener('hand-back')),
    openChromeSignin: has('openChromeSignin')
      ? async () => (await ask('openChromeSignin')) ?? { ok: false }
      : null,
    armTouch: () => {
      if (placed) void show(placed);
    },
    setHeld: (on) => { fire('setBrowserHeld', on); },
  };
}
