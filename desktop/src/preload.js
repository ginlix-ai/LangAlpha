'use strict'

// Injected into the remote page so the hosted web app can feature-detect a
// desktop shell without a separate build. The surface stays narrow and
// explicitly enumerated: the renderer is loading code from the network, and
// anything exposed here is exposed to whatever that page becomes.
//
// No way to drive OUR sign-in is exposed on purpose: the shell intercepts that
// authorize navigation itself, so neither app needs one. `beginMcpOAuth` is the
// deliberate exception and is a different thing — a third-party connector, and a
// local URL handed out rather than any credential taken in.
const { contextBridge, ipcRenderer } = require('electron')

// What main says about this window: version, frame, scheme, console returns.
// Asked of main rather than read from `process.argv`, because switches belong to
// the renderer process and this page is not always in one launched with this
// window's (see `recordWindowFacts` in pageFacts.js). A sandboxed preload cannot read
// package.json either, so the version comes the same way. Anything that goes
// wrong reads as an old, framed shell that can do nothing extra, rather than
// taking the whole bridge down with a throw.
const facts = (() => {
  try {
    return ipcRenderer.sendSync('shell:window-facts') || {}
  } catch {
    return {}
  }
})()

const ROLES = ['main', 'menubar', 'other']

/**
 * Listen on a channel main sends to, handing `callback` the payload alone, never
 * the event, whose `sender` is a handle back into this process. Answers the way
 * to stop.
 */
function subscribe(channel, callback) {
  if (typeof callback !== 'function') return () => {}
  const listener = (_event, payload) => callback(payload)
  ipcRenderer.on(channel, listener)
  return () => ipcRenderer.removeListener(channel, listener)
}

contextBridge.exposeInMainWorld('langalphaDesktop', {
  version: facts.version || '0.0.0',
  platform: process.platform,

  /**
   * Whether this window's titlebar is hidden, and so whether the page owes it a
   * strip for the window buttons to float over.
   *
   * Not derivable from `platform`: the frame is per window and per install, not
   * per OS, and it is decided in the main process before this page exists. The
   * page guessing from macOS is what put a reserved strip under a titlebar that
   * was really there.
   */
  windowChrome: facts.windowChrome === 'hidden' ? 'hidden' : 'native',

  /**
   * The custom scheme this edition registers, so a link that has to come back
   * through the OS can be addressed to THIS build.
   *
   * The two editions answer on different schemes and install side by side, so a
   * page that guessed would hand a hosted link to the self-hosted build, or the
   * reverse. Empty on a shell too old to pass it, which reads as "no handoff"
   * rather than as a wrong one. Added in shell 0.2.1.
   */
  scheme: typeof facts.scheme === 'string' ? facts.scheme : '',

  /**
   * Which of the shell's windows this page is in: `main`, the app's window;
   * `menubar`, the hidden window behind the menu bar icon, which is the one page
   * that posts notifications and reports what needs the user; `other`, any
   * other (the console in a window of its own). Absent on a shell older than the
   * menu bar.
   */
  windowRole: ROLES.includes(facts.windowRole) ? facts.windowRole : undefined,

  /**
   * What this shell does that a page cannot detect by looking for a method,
   * because it is behaviour rather than a function to call. Ask with
   * `includes`, never with the version; a shell older than the list has none,
   * which reads as "can do none of these".
   *
   * - `integration-login`: a `<scheme>://integrations/login/<name>/callback`
   *   link opens the console's callback page for that login in this app, so a
   *   browser that finished the login can hand the provider's answer back
   *   rather than redeem it itself.
   * - `integration-install`: the same for an install, through
   *   `<scheme>://integrations/install/<name>/callback`, so a browser that
   *   finished the install can hand its result back to the page that started
   *   it.
   * - `console-return`: the shell will load a console page a link from the
   *   browser names, on the console's origin, in the console's window. The
   *   link is `<scheme>://console/<page>?…` and the page one of a fixed few, so
   *   a browser that landed on a console page with no session can hand it back
   *   to the app, which has one.
   *
   *   All three present only in an edition that has a console to open them on;
   *   one with no platform origin drops those links, so it leaves all three out.
   *
   * A list fixed when the window opens, and deliberately not a channel: nothing
   * on it hands the page a way to drive anything.
   */
  capabilities: Object.freeze(
    facts.consoleReturns === true ? ['integration-login', 'integration-install', 'console-return'] : [],
  ),

  // The app shows the console's pages in a frame of its own Settings, where
  // this bridge does not reach: the console hands each way out to the app,
  // and a return the browser hands back goes to that frame. Only in an
  // edition with a console.
  ...(facts.consoleReturns === true
    ? {
        /**
         * Whether this page now shows the console in a frame of its own. A
         * console return the browser hands back while it does goes to the
         * page (`onConsoleReturn`), not to a console window. Forgotten when
         * the page loads again.
         */
        setConsoleFramed: (framed) => ipcRenderer.send('shell:console-framed', framed === true),
        /** A console return for the page's frame: the console URL the link named. */
        onConsoleReturn: (callback) => subscribe('shell:console-return', callback),
      }
    : {}),

  /**
   * Tell the shell which theme the page settled on, so the window background
   * matches the page. A mismatch shows as a coloured band during a live resize,
   * because the frame outruns the paint and the window colour fills the gap.
   * `preference` is the user's choice behind it (`auto` follows the OS), which
   * the menu bar panel's system material follows.
   */
  setTheme: (value, preference) => ipcRenderer.sendSync('shell:set-theme', value, preference),

  /** Open a URL in the user's real browser. */
  openExternal: (url) => ipcRenderer.invoke('shell:open-external', url),

  /**
   * Save this page as a PDF file, replacing the print dialog a browser has to
   * fall back to. Answers `{ saved }`, `{ canceled }` or `{ error }` rather
   * than rejecting, so a caller can tell a refusal apart from a shell too old
   * to know the channel and keep its browser path for the second case.
   */
  savePdf: (options) => ipcRenderer.invoke('shell:save-pdf', options),

  /**
   * Ask the shell to receive a connector's OAuth code on a loopback listener,
   * and answer with the redirect_uri to mint the flow against. `returnUrl` is
   * the backend callback the shell drives this window to once the code lands.
   *
   * Answers `{ redirectUri, flowId }`, or null when the shell has no listener to
   * offer, which is not an error: the caller starts the flow the way a browser
   * does and is no worse off. The `flowId` names this flow in the two calls
   * below, neither of which will act on a flow the caller did not arm. Added in
   * shell 0.1.3.
   */
  beginMcpOAuth: (returnUrl) => ipcRenderer.invoke('shell:mcp-oauth-begin', returnUrl),

  /**
   * Hand back the `state` the backend minted, so the shell can tell this flow's
   * callback from anything else that reaches the port. Until this is called the
   * armed flow accepts nothing. Added in shell 0.1.3, alongside `beginMcpOAuth`.
   */
  bindMcpOAuth: (flowId, state) => ipcRenderer.invoke('shell:mcp-oauth-bind', flowId, state),

  /**
   * Say that the flow just armed is not happening, because the backend refused
   * to mint one. Frees the listener instead of leaving it to time out. Added in
   * shell 0.1.3, alongside `beginMcpOAuth`.
   */
  cancelMcpOAuth: (flowId) => ipcRenderer.invoke('shell:mcp-oauth-cancel', flowId),

  finder: (request) => ipcRenderer.invoke('shell:finder', request),

  /**
   * Remote control of this Mac (Preview): a helper the bundle carries that lets
   * the agent use this Mac as an SSH computer, run by macOS whether or not the
   * app is open. Present on every platform, answering `supported: false` with a
   * reason where it cannot work, so a page can tell "not here" from a shell too
   * old to know it. Only the app's own pages are answered; anything else gets
   * null. On Windows it is `supported` only to a page that asks with `{ pc: true }`:
   * the server's own page can be older than this shell, and would call the PC a Mac.
   */
  getRemoteControl: (options) => ipcRenderer.invoke('shell:remote-control-status', options),
  signInChatGPT: async (options, onCode) => {
    const stop = subscribe('shell:chatgpt-code', onCode)
    try { return await ipcRenderer.invoke('shell:chatgpt-login', options) } finally { stop() }
  },
  cancelChatGPTSignIn: () => ipcRenderer.send('shell:cancel-chatgpt-login'),

  /**
   * Pair this Mac with the pairing at `scriptUrl` and turn the helper on.
   * Nothing happens until the user agrees in a native dialog naming the server
   * and the account, which is why a page cannot do this on its own. A Mac
   * already paired, perhaps for another account signed in on it, is disconnected
   * only after that same yes, so a page never turns one off to start afresh.
   * Answers an outcome rather than rejecting, `{ ok, error?, message?, status }`.
   */
  enableRemoteControl: (scriptUrl, options) => ipcRenderer.invoke('shell:remote-control-enable', scriptUrl, options),

  /** The steps of an enable under way, on Windows, where it downloads and sets up a Linux environment. */
  onRemoteControlProgress: (callback) => subscribe('shell:remote-control-progress', callback),

  /** Restart the PC, once the user agrees in a native dialog. Windows only: false elsewhere. */
  restartComputer: () => ipcRenderer.invoke('shell:restart-computer'),

  /** What Windows gives Linux of this PC's memory, in GB: `{ total, least, most, share }`, `share` null for Windows' own half. Null elsewhere. */
  getLinuxMemory: () => ipcRenderer.invoke('shell:linux-memory'),

  /** Change it, null for Windows' own. Every Linux on the PC restarts, once the user agrees in a native dialog. */
  setLinuxMemory: (gb) => ipcRenderer.invoke('shell:set-linux-memory', gb),

  /** Turn the helper off and delete its folder, keys and tunnel with it. Safe to repeat. */
  disableRemoteControl: () => ipcRenderer.invoke('shell:remote-control-disable'),

  /**
   * Get remote control running again, whatever stopped it: restart the helper,
   * resume one the user paused once they agree in a native dialog, or open Login
   * Items where macOS holds it for approval. Nothing for a Mac that is not
   * paired. Answers the status it leaves.
   */
  restartRemoteControl: () => ipcRenderer.invoke('shell:remote-control-restart'),

  // --- Menu bar window only. Main answers these for the menu bar window's page
  // and ignores them from any other, so the app's main window cannot post a
  // notification or move the icon's text.

  /**
   * Post a notification about a thread. `id` is the thread id, so a later one
   * for the same thread replaces it. Answers `{ shown }`, and a `reason` when
   * not: `disabled` by the user's settings, `watching` because the main window
   * has that thread open and in focus, `unsupported` on this system. A click,
   * or its Open button, opens `path` in the main window; Mark as read comes back
   * through `onNotificationAction`.
   */
  notify: (notification) => ipcRenderer.invoke('shell:notify', notification),

  /** Take these threads' notifications down: they were read somewhere. */
  clearNotifications: (ids) => ipcRenderer.send('shell:clear-notifications', ids),

  /**
   * What needs the user: `count` badges the Dock or taskbar, and up to five
   * `threads` head the Dock menu.
   */
  setAttention: (attention) => ipcRenderer.send('shell:set-attention', attention),

  /** A notification's Mark as read: `{ id, action: 'mark-read', path }`. Answers the way to stop listening. */
  onNotificationAction: (callback) => subscribe('shell:notification-action', callback),

  /**
   * The lines beside the menu bar icon, each `{ text }` as the page formatted
   * it, an empty array for the icon alone. The layout is the desktop settings'
   * (`menubar.style`, `menubar.rotateSeconds`): on macOS `rotate` turns one slot
   * at a time and `side` shows the first three; Windows lists them in the
   * tooltip and Linux atop the icon's menu. `{ refreshMs }` (10 s to 10 min) is
   * how often `onTrayRefresh` asks for new ones.
   */
  setTrayItems: (items, options) => ipcRenderer.send('shell:set-tray-items', items, options),

  /**
   * Time to send fresh lines. Sent every `refreshMs` while there are lines and
   * an icon to show them, because this hidden page's own timers fire at most
   * once a minute. Answers the way to stop listening.
   */
  onTrayRefresh: (callback) => subscribe('shell:tray-refresh', callback),

  /** Open an app path in the main window and close the panel. */
  openInMain: (path) => ipcRenderer.send('shell:open-in-main', path),

  /** Close the panel. */
  hideMenubar: () => ipcRenderer.send('shell:hide-menubar'),

  // --- Main window.

  /**
   * Say which menu commands this page carries out. The menus enable exactly
   * these; a command this page has not declared is greyed out, except `open`,
   * which the shell carries out itself by loading the path when the page does
   * not. Main window only.
   */
  setMenuCommands: (commands) => ipcRenderer.send('shell:set-menu-commands', commands),

  /** A menu command for this page: `{ command, path? }`. Answers the way to stop listening. */
  onMenuCommand: (callback) => subscribe('shell:menu-command', callback),

  // The agent's browser, when this Mac hosts it: native tabs the shell draws
  // over part of this page. Main window only.

  /**
   * Draw the active tab over `bounds` (`{ x, y, width, height }`, CSS pixels in
   * this page's viewport), above the page, until `hideBrowser`. Call again when
   * the bounds move. Answers whether the placement was taken, not whether a
   * tab is on show: with none yet, the first to come to the front is drawn there.
   */
  showBrowser: (bounds) => ipcRenderer.invoke('shell:browser-show', bounds),

  /** Take the tab off this window; the agent's browser keeps running. */
  hideBrowser: () => ipcRenderer.invoke('shell:browser-hide'),

  /**
   * While on, the tab is lifted off the window so this page's own overlays can
   * draw where it was, since nothing in the page can draw above a native view.
   * Turning it on answers a still of the tab as an image data URL (or null), for
   * the page to draw in the tab's place under its overlay.
   */
  coverBrowser: (on) => ipcRenderer.invoke('shell:browser-cover', on),

  /**
   * The browser as the person sees it, on every navigation, title or tab change:
   * `{ url, title, canGoBack, canGoForward, tabs: [{ id, url, title, active }],
   * needsChrome, chromeSignin }`, `needsChrome` while the tab is on a Google
   * sign-in page, which refuses an embedded browser, and `chromeSignin` `'open'`
   * while the person signs in in Chrome instead. Answers the way to stop listening.
   */
  onBrowserPage: (callback) => subscribe('shell:browser-page', callback),

  /**
   * Whether the person holds the page now: say so on every placing and every
   * change. Once this page has said, the shell keeps their input off a page they
   * do not hold, and their first click or key there only reaches `onBrowserTouched`.
   */
  setBrowserHeld: (on) => ipcRenderer.send('shell:browser-held', on === true),

  /** The person's first click or key in the shown tab, once per `showBrowser`. Answers the way to stop listening. */
  onBrowserTouched: (callback) => subscribe('shell:browser-touched', callback),

  /**
   * The person using the shown tab, any input of theirs, at most every ten
   * seconds: their hold on the page stays alive while they use it. Answers the
   * way to stop listening.
   */
  onBrowserActive: (callback) => subscribe('shell:browser-active', callback),

  /**
   * A key in the shown tab that is the Browser tab's, by what it does:
   * `hand-back` (Shift+Esc) or `new-tab` (Cmd+T, Ctrl+T off a Mac). Answers
   * the way to stop listening.
   */
  onBrowserKey: (callback) => subscribe('shell:browser-key', callback),

  /**
   * Shift+Esc alone, as `onBrowserKey`'s `hand-back`: what a web from before
   * `onBrowserKey` listens to, so a server's older web still hands the page
   * back in this shell.
   */
  onBrowserHandBack: (callback) =>
    typeof callback === 'function' ? subscribe('shell:browser-key', (key) => key === 'hand-back' && callback()) : () => {},

  /** The browser as it is now, the same shape `onBrowserPage` pushes; null with no browser here. */
  getBrowserPage: () => ipcRenderer.invoke('shell:browser-page-now'),

  /**
   * Sign in to Google in the person's own Chrome, which Google accepts, for the
   * tab on its sign-in page: `{ ok }`, or `{ ok: false, reason: 'no_chrome' }`
   * on a Mac with none. The page's `chromeSignin` is `'open'` until it is done,
   * when the tab goes on signed in.
   */
  openChromeSignin: () => ipcRenderer.invoke('shell:browser-chrome-signin'),

  // --- Any window showing the app.

  /**
   * The packs this page offers, by name, once the server's features have said:
   * the menus list a pack's items (Go › Market, Market Glance) only while its
   * pack is here. A shell never told keeps every item.
   */
  setPacks: (packs) => ipcRenderer.send('shell:set-packs', packs),

  /**
   * The desktop settings, with what this platform supports (`support`) and,
   * when the shortcut would not register, why (`shortcutError`). Null to a page
   * that is not the app's.
   */
  getDesktopSettings: () => ipcRenderer.invoke('shell:get-desktop-settings'),

  /** Change some of them; each group may be given in part. Answers the settings as they now are. */
  setDesktopSettings: (patch) => ipcRenderer.invoke('shell:set-desktop-settings', patch),

  /** The settings, each time they change from anywhere. Answers the way to stop listening. */
  onDesktopSettings: (callback) => subscribe('shell:desktop-settings', callback),

  /**
   * The app's own update: `status` is `idle`, `available` (found, to download:
   * from `mode: 'notify'`'s page, or here with `automatic` off), `downloading`
   * or `ready` (downloaded, installed by a restart, and on quit when
   * `installsOnQuit`), with what a restart stops (`stopsServer`). Asking also
   * tells the shell this page shows it, so the shell holds back its own prompt.
   */
  getUpdateState: () => ipcRenderer.invoke('shell:get-update-state'),

  /** Restart into the ready update, download an available one, or in notify mode open the download page. */
  installUpdate: () => ipcRenderer.invoke('shell:install-update'),

  /** The update state, each time it changes. Answers the way to stop listening. */
  onUpdateState: (callback) => subscribe('shell:update-state', callback),

  /** This page no longer shows the update, so the shell offers it again itself. */
  hideUpdates: () => ipcRenderer.invoke('shell:hide-updates'),
})

// The outage page is a local file loaded into this same window, so it shares
// this preload. Gating on the protocol keeps its controls off every remote page
// instead of handing the loaded web app a way to drive the window's recovery.
// The main process independently refuses these unless the window really is
// showing the outage page.
if (location.protocol === 'file:') {
  contextBridge.exposeInMainWorld('langalphaOutage', {
    retry: () => ipcRenderer.invoke('outage:retry'),
    openExternal: () => ipcRenderer.invoke('outage:open-external'),
    changeServer: () => ipcRenderer.invoke('outage:change-server'),
  })
}
