'use strict'

const crypto = require('node:crypto')
const { EventEmitter } = require('node:events')
const electron = require('electron')

const { alive } = require('../sender')
const { browserUserAgent } = require('./profile')

// The agent's browser tabs: native WebContentsViews the agent drives through
// the gate (gate.js) and a person sees drawn into the app's window (view.js).
//
// A tab not on show lives on the park window, which is on screen but cannot be
// seen or clicked. A window that was never shown does not paint, and a page
// that does not paint gives the agent no frames, no requestAnimationFrame and
// screenshots of nothing.

const DEFAULT_SIZE = Object.freeze({ width: 1280, height: 800 })

// No preload: a tab shows whatever page the agent opened, and nothing of the
// app's may be reachable from it. Unthrottled, because the person is usually not
// watching while the agent works.
const TAB_PREFS = Object.freeze({
  sandbox: true, contextIsolation: true, nodeIntegration: false, backgroundThrottling: false,
})

// The agent's own input reaches a tab through the same pipeline as a person's,
// so `input-event` hears both. Input that lands this soon after an agent's
// Input command is the agent's.
const AGENT_INPUT_GRACE_MS = 500

// How long closing every tab may take before a sign-in change goes on anyway.
const CLOSE_ALL_MS = 3000

const CHANGE_EVENTS = ['did-navigate', 'did-navigate-in-page', 'page-title-updated', 'did-start-loading', 'did-stop-loading', 'did-fail-load']

/**
 * The tabs, for the gate and the person's view alike. Emits, for the gate,
 * `tab-created`, `tab-changed` and `tab-destroyed` with the tab's id, and
 * `download` with a `Browser.download*` event and its params; for the
 * view, `active` with the tab that was and the tab that is in front; and `page`
 * with what the person's toolbar shows, as `describePage` completes it, once per
 * turn of the loop and only when it changed.
 */
function createHost({ electron: e = electron, profile, describePage = (page) => page, log = console } = {}) {
  const host = new EventEmitter()
  const tabs = new Map()
  let recent = []
  let activeId = null
  let park = null
  let size = { ...DEFAULT_SIZE }
  // How many tabs the computer's runtime closed to make room, for as long as
  // this app runs: the person's view tells them of each rise.
  let closedForRoom = 0
  // A download in any tab, for the gate to report as Chrome would.
  profile.on?.('download', (method, params) => host.emit('download', method, params))

  // --- where views live

  function parkWindow() {
    if (alive(park)) return park
    park = new e.BaseWindow({
      show: false, frame: false, transparent: true, hasShadow: false, focusable: false, skipTaskbar: true,
      x: 0, y: 0, width: 1, height: 1,
    })
    park.setIgnoreMouseEvents(true)
    park.setHiddenInMissionControl?.(true)
    // Or it stops painting the moment the person moves to another Space. Without
    // skipping the process type change, macOS hides the app's windows and Dock
    // icon for a moment to make the change.
    park.setVisibleOnAllWorkspaces?.(true, { visibleOnFullScreen: true, skipTransformProcessType: true })
    park.showInactive()
    park.on('closed', () => { park = null })
    return park
  }

  function detachView(tab) {
    if (!alive(tab.parent)) return
    try {
      tab.parent.contentView.removeChildView(tab.view)
    } catch {
      // The window is going away with its views.
    }
  }

  function placeIn(tab, win, rect) {
    if (tab.parent !== win) detachView(tab)
    // Adding a view a window already holds raises it to the top.
    win.contentView.addChildView(tab.view)
    tab.parent = win
    tab.bounds = { ...rect }
    tab.view.setBounds(rect)
    // A page no one can see plays no sound.
    tab.wc.setAudioMuted?.(win === park)
  }

  function parkTab(tab) {
    placeIn(tab, parkWindow(), { x: 0, y: 0, ...size })
  }

  /** The agent works at the size the person last saw, whichever tab it is on. */
  function setSize({ width, height }) {
    if (width === size.width && height === size.height) return
    size = { width, height }
    for (const tab of tabs.values()) {
      if (tab.parent !== park) continue
      // Kept as the place a page leaving fullscreen goes back to.
      tab.bounds = { x: 0, y: 0, ...size }
      tab.view.setBounds(tab.bounds)
    }
  }

  // --- what the tabs show

  const describe = (tab) => ({
    id: tab.id,
    url: tab.wc.getURL() || '',
    title: tab.wc.getTitle() || '',
    active: tab.id === activeId,
    loading: Boolean(tab.wc.isLoading?.()),
    ...(tab.openerId ? { openerId: tab.openerId } : {}),
  })

  const active = () => (activeId ? tabs.get(activeId) || null : null)

  function page() {
    const tab = active()
    return describePage({
      url: tab ? tab.wc.getURL() || null : null,
      title: tab ? tab.wc.getTitle() || null : null,
      canGoBack: Boolean(tab && tab.wc.navigationHistory?.canGoBack()),
      canGoForward: Boolean(tab && tab.wc.navigationHistory?.canGoForward()),
      tabs: [...tabs.values()].map(describe),
      closedForRoom,
    })
  }

  // One coalescer for every change: a navigation fires several events at once,
  // and the gate and the toolbar each want to hear it once.
  const dirty = new Set()
  let flushing = false
  let forced = false
  let lastPage = null

  /** Note a change to `tab` (or to the page alone); `force` pushes the page even unchanged. */
  function notify(tab = null, { force = false } = {}) {
    if (tab) dirty.add(tab)
    if (force) forced = true
    if (flushing) return
    flushing = true
    setImmediate(flush)
  }

  function flush() {
    flushing = false
    for (const tab of dirty) {
      if (!tabs.has(tab.id)) continue
      const { url, title } = describe(tab)
      if (tab.last.url === url && tab.last.title === title) continue
      tab.last = { url, title }
      host.emit('tab-changed', tab.id)
    }
    dirty.clear()
    const next = page()
    const text = JSON.stringify(next)
    if (!forced && text === lastPage) return
    forced = false
    lastPage = text
    host.emit('page', next)
  }

  // --- tabs

  function activate(id) {
    const tab = tabs.get(id)
    if (!tab) return false
    const prev = active()
    activeId = id
    recent = [id, ...recent.filter((r) => r !== id)]
    host.emit('active', prev, tab)
    notify()
    return true
  }

  function removed(tab) {
    if (!tabs.has(tab.id)) return
    tabs.delete(tab.id)
    recent = recent.filter((r) => r !== tab.id)
    detachView(tab)
    tab.parent = null
    host.emit('tab-destroyed', tab.id)
    if (activeId === tab.id) {
      activeId = null
      if (recent.length) activate(recent[0])
      else host.emit('active', tab, null)
    }
    if (tabs.size === 0) {
      profile.browserClosed()
      for (const resolve of emptied.splice(0)) resolve()
    }
    notify()
  }

  // Waiting on every tab to go: `closeAll` resolves these.
  const emptied = []

  /** Close every tab, resolving once all are gone (or after a moment, should one hang). */
  function closeAll() {
    if (tabs.size === 0) return Promise.resolve()
    const gone = new Promise((resolve) => {
      const late = setTimeout(resolve, CLOSE_ALL_MS)
      late.unref?.()
      emptied.push(() => { clearTimeout(late); resolve() })
    })
    for (const tab of [...tabs.values()]) tab.wc.close()
    return gone
  }

  // While a sign-in change closes the tabs: a tab opened meanwhile would take
  // the session the change is leaving and keep it past the change.
  let changing = null

  /**
   * Close every tab, then `change`, with no tab opening in between. Each run
   * waits for the one it replaces, so `changing` stays set until every earlier
   * change (an erase still clearing the kept profile) is done.
   */
  async function whileClosed(change) {
    const earlier = changing
    const run = (async () => {
      await earlier?.catch(() => {})
      await closeAll()
      await change()
    })()
    changing = run
    try {
      await run
    } finally {
      if (changing === run) changing = null
    }
  }

  function popupHandler(opener, details) {
    // Its opener is closing for a sign-in change.
    if (changing) return { action: 'deny' }
    const background = details.disposition === 'background-tab'
    return {
      action: 'allow',
      // A tab, not a window of the opener's: closing the page that opened it
      // leaves it open, as a browser's tab would.
      outlivesOpener: true,
      overrideBrowserWindowOptions: { show: false, webPreferences: { ...TAB_PREFS } },
      createWindow: (options) => {
        // A link opened in a new tab (a middle click) comes with no contents:
        // Electron leaves the load to whoever makes them, and makes none in the
        // opener's session, so the default one, the app's own, would be taken.
        const guest = options.webContents
        const webPreferences = guest ? options.webPreferences : { ...options.webPreferences, session: opener.session }
        const tab = register(new e.WebContentsView({ webContents: guest, webPreferences }), { background, opener })
        if (!guest) tab.wc.loadURL(details.url, details.referrer ? { httpReferrer: details.referrer } : undefined).catch(() => {})
        return tab.wc
      },
    }
  }

  function register(view, { background = false, opener = null } = {}) {
    const wc = view.webContents
    const id = (typeof wc.getOrCreateDevToolsTargetId === 'function' && wc.getOrCreateDevToolsTargetId()) || crypto.randomUUID()
    // The tab whose page opened this one, kept after it closes, as Chrome keeps it.
    const openerId = opener ? [...tabs.values()].find((t) => t.wc === opener)?.id : undefined
    const tab = {
      id, view, wc, openerId, parent: null, last: { url: wc.getURL() || '', title: wc.getTitle() || '' }, inputBusy: 0, inputUntil: 0, keysBusy: 0,
    }
    tabs.set(id, tab)
    view.setBackgroundColor?.('#ffffff')
    parkTab(tab)
    wc.setWindowOpenHandler((details) => popupHandler(wc, details))
    for (const event of CHANGE_EVENTS) wc.on(event, () => notify(tab))
    // Fullscreen is refused in the tabs' session; should a page get there all
    // the same, it leaves at once and keeps the place the app gave it.
    wc.on('enter-html-full-screen', () => {
      wc.executeJavaScript?.('document.exitFullscreen && document.exitFullscreen().catch(() => {})', true)?.catch?.(() => {})
      if (tab.bounds) tab.view.setBounds(tab.bounds)
    })
    wc.once('destroyed', () => removed(tab))
    host.emit('tab-created', id)
    if (!background || !activeId) activate(id)
    else {
      // Last in line, so it comes to the front once the tabs before it close.
      recent.push(id)
      notify()
    }
    return tab
  }

  async function createTab({ url = 'about:blank', background = false } = {}) {
    while (changing) await changing.catch(() => {})
    const view = new e.WebContentsView({ webPreferences: { ...TAB_PREFS, session: profile.session() } })
    const tab = register(view, { background })
    tab.wc.loadURL(url).catch(() => {
      // A failed load still leaves the tab, on Chromium's error page, as Chrome would.
    })
    return tab.id
  }

  // --- what the gate asks (gate.js lists it)

  Object.assign(host, {
    pid: process.pid,
    version: () => ({
      product: `Chrome/${process.versions.chrome || ''}`,
      userAgent: browserUserAgent() || '',
      jsVersion: process.versions.v8 || '',
    }),
    tabs: () => [...tabs.values()].map(describe),
    tab: (id) => (tabs.has(id) ? describe(tabs.get(id)) : null),
    createTab,
    closeTab(id) {
      const tab = tabs.get(id)
      if (!tab) return false
      tab.wc.close()
      return true
    },
    activateTab: activate,
    viewSize(id) {
      const tab = tabs.get(id)
      if (!tab) return null
      const b = tab.view.getBounds?.()
      return b && b.width ? { width: b.width, height: b.height } : { ...size }
    },
    debuggerOf: (id) => tabs.get(id)?.wc.debugger || null,
    getCookies: () => profile.getCookies(),
    setCookies: (params) => profile.setCookies(params),
    clearCookies: () => profile.clearCookies(),
    setDownloadBehavior: (params) => profile.setDownloadBehavior(params),
    /**
     * A switch of the sign-ins choice closes the open tabs first, so none goes
     * on in a profile the choice no longer allows: writing new sign-ins to disk
     * after they were turned off, or holding kept ones in a temporary session.
     */
    async setChoices(choice) {
      if (profile.switches(choice)) await whileClosed(() => profile.setChoices(choice))
      else profile.setChoices(choice)
    },
    /** Erasing the kept sign-ins closes the tabs first, so no page keeps them in memory and writes them back. */
    eraseSignins: () => whileClosed(() => profile.eraseSignins()),
    noteClosedForRoom(count) {
      closedForRoom += count
      notify()
    },
    agentInput(id, busy, method) {
      const tab = tabs.get(id)
      if (!tab) return
      tab.inputBusy = Math.max(0, tab.inputBusy + (busy ? 1 : -1))
      if (method === 'Input.dispatchKeyEvent') tab.keysBusy = Math.max(0, tab.keysBusy + (busy ? 1 : -1))
      if (!busy) tab.inputUntil = performance.now() + AGENT_INPUT_GRACE_MS
    },
  })

  // --- what the app and the person's view ask

  Object.assign(host, {
    get: (id) => tabs.get(id) || null,
    active,
    /** Changes whenever the tabs' sign-ins stop being what they were (profile.js). */
    generation: () => profile.generation(),
    activeId: () => activeId,
    page,
    notify,
    placeIn,
    parkTab,
    setSize,
    /** Whether the agent is putting input into `tab` now or did a moment ago. */
    agentActing: (tab) => tab.inputBusy > 0 || performance.now() < tab.inputUntil,
    /** Whether a key the agent sent is on its way into `tab` this moment. */
    agentKeying: (tab) => tab.keysBusy > 0,
    /** Load `url` in tab `id`; false when that tab is gone. */
    load(id, url) {
      const tab = tabs.get(id)
      if (!tab) return false
      tab.wc.loadURL(url).catch(() => {})
      return true
    },
  })
  return host
}

module.exports = { createHost, TAB_PREFS, DEFAULT_SIZE }
