'use strict'

const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { EventEmitter } = require('node:events')

// The channels main sends the preload's page, for the tests that run the real preload.
const rendererBus = new EventEmitter()
const Module = require('node:module')

// The shell's modules require('electron'), which only resolves inside the
// Electron runtime. Swapping it at the loader lets the pure logic (origin
// policy, URL classification, deep-link mapping) be tested in plain node, where
// the cases that matter most, the ones that must be REFUSED, are reachable.
// Those are exactly the cases a live run cannot produce on demand.
const SRC = path.join(__dirname, '..', 'src')
const CONFIG_DIR = path.join(__dirname, '..', 'config')
const BUILD_CONFIG = path.join(CONFIG_DIR, 'build.json')

// The suite writes and deletes the real desktop/config/build.json, because that
// is the path config.js reads and the whole point is to exercise the real
// loader. It is also the file `scripts/write-build-config.mjs` leaves behind
// after packaging a saas build locally, so it is stashed here and put back by
// `cleanup` rather than lost to having run the tests.
// Every test file writes this one build.json, so the suite runs one file at a
// time (package.json's test script, which CI runs as `pnpm test`).
const STASHED_BUILD_CONFIG = fs.existsSync(BUILD_CONFIG) ? fs.readFileSync(BUILD_CONFIG) : null

const opened = []
// Every text the shell put on the clipboard.
const copied = []
const errorBoxes = []
const exits = []
// Every `app.quit()` the shell asked for, since the last `loadShell`.
const quits = []
// The command line switches the shell set as it loaded, by name.
const switches = new Set()
// Whether `app.whenReady()` resolves. Off by default, so requiring main.js
// registers its policy and stops there; a test of what only a ready app does
// (the menu bar window, closing the last window, quitting) turns it on.
let ready = false
// The menu bar icons the shell made, in order, since the last `loadShell`.
const trays = []
// What `Menu.setApplicationMenu` was last given: the template, since
// `buildFromTemplate` hands it back as it is.
let applicationMenu = null
// What `screen` reports: one display, a 1512x982 Mac screen under a 33px menu bar.
const display = { bounds: { x: 0, y: 0, width: 1512, height: 982 }, workArea: { x: 0, y: 33, width: 1512, height: 949 } }
const userData = fs.mkdtempSync(path.join(os.tmpdir(), 'la-test-'))

// The home folder the shell sees. Remote control's helper folder is built from
// it, and on a Mac the shell writes the browser host's record there at launch:
// the suite must never touch the folder of an installed app of the same name.
const home = fs.mkdtempSync(path.join(os.tmpdir(), 'la-home-'))
os.homedir = () => home

// Mutable so a test can put the machine offline, which is the one input to the
// outage page's copy that cannot be produced on demand any other way.
let online = true
const setOnline = (value) => { online = value }

// The system's language, as `app.getLocale()` reports it.
let systemLocale = 'en-US'
const setSystemLocale = (value) => { systemLocale = value }

// What the save dialog answers. Mutable for the same reason: a user who
// dismissed the dialog and a user who chose a path are two different endings of
// the PDF export, and neither is reachable without driving the dialog.
let saveDialog = { canceled: true }
const setSaveDialog = (value) => { saveDialog = value }

// What a message box answers, and every one that was asked. The remote-control
// confirmation is the user's to give, so agreeing and declining are both inputs
// a test has to be able to choose.
const messageBoxes = []
let messageBoxResponse = 0
const setMessageBox = (response) => { messageBoxResponse = response }

// The login item the remote-control helper registers as, in memory. What a
// register turns into is settable, because the answers that matter (macOS
// holding the item for approval, a register that does not take) are the
// machine's to give and none of them can be asked for from a real one here.
const loginItems = { status: 'not-registered', onRegister: 'enabled', calls: [] }
function resetLoginItems() {
  loginItems.status = 'not-registered'
  loginItems.onRegister = 'enabled'
  loginItems.calls.length = 0
}

// What `ipcMain.handle` was given, by channel, so a test can call a handler the
// way a renderer's invoke reaches it.
const ipcHandlers = new Map()
// And what `ipcMain.on` was given, for the messages a renderer sends rather
// than invokes.
const ipcListeners = new Map()
// What main answers the preload's `shell:window-facts` with while `loadPreload`
// runs it.
let preloadFacts = null

// What Electron falls back to with no `productName`: the package.json `name`.
// Nothing should ever run on it — main sets the edition's name before anything
// asks where userData lives — so it is deliberately neither edition's.
const FALLBACK_NAME = 'langalpha-desktop'
let appName = FALLBACK_NAME

// What the shell registered with `app.on`, so a test can deliver what the OS
// would: `open-url` on macOS, `second-instance` on Windows and Linux. Emptied by
// every `loadShell`, since each one re-requires main and registers afresh.
const appHandlers = new Map()
function emitApp(event, ...args) {
  for (const handler of appHandlers.get(event) || []) handler(...args)
}

// Every window the shell constructed since the last `loadShell`, in order. A
// window is only as much of Electron's as the shell's window code touches, and
// it moves by `loadURL` exactly as the real one does, so `loaded` is the
// history of where it was sent and the last entry is where it is.
const windows = []
const focusOrder = []

class FakeWebContents extends EventEmitter {
  constructor(window) {
    super()
    this.window = window
    this.navigationHistory = { canGoBack: () => false, canGoForward: () => false, getAllEntries: () => [] }
  }

  getURL() { return this.window.loaded.at(-1) || '' }
  loadURL(url) { return this.window.loadURL(url) }
  setWindowOpenHandler() {}
  getZoomFactor() { return this.zoomFactor || 1 }
  send(channel, ...args) { (this.sent ||= []).push([channel, ...args]) }
  async executeJavaScript() { return null }
}

// A window's `contentView`, holding child views in order, the last on top.
class FakeContentView {
  constructor() { this.children = [] }
  addChildView(view) {
    this.children = this.children.filter((v) => v !== view)
    this.children.push(view)
  }

  removeChildView(view) { this.children = this.children.filter((v) => v !== view) }
}

// A tab's debugger: attached once, and answering what `answer` says.
class FakeDebugger extends EventEmitter {
  constructor() {
    super()
    this.attached = false
    this.sent = []
    this.answer = null
  }

  attach() {
    if (this.attached) throw new Error('Another debugger is already attached')
    this.attached = true
  }

  detach() { this.attached = false }
  isAttached() { return this.attached }
  async sendCommand(method, params, sessionId) {
    this.sent.push({ method, params, sessionId })
    return this.answer ? this.answer(method, params, sessionId) : {}
  }
}

let devtoolsIds = 0

// The WebContents of a WebContentsView: a page that goes where it is sent.
class FakeViewContents extends EventEmitter {
  constructor(webPreferences = {}) {
    super()
    this.webPreferences = webPreferences
    this.session = webPreferences.session || null
    this.url = ''
    this.title = ''
    this.destroyed = false
    this.debugger = new FakeDebugger()
    this.devtoolsId = `TARGET${(devtoolsIds += 1)}`
    this.navigationHistory = { canGoBack: () => false, canGoForward: () => false }
  }

  getOrCreateDevToolsTargetId() { return this.devtoolsId }
  getURL() { return this.url }
  getTitle() { return this.title }
  loadURL(url) {
    this.url = url
    this.emit('did-navigate', {}, url)
    return Promise.resolve()
  }

  setWindowOpenHandler(handler) { this.openHandler = handler }
  setAudioMuted(muted) { this.muted = muted }
  // One view has the keyboard at a time, as in a window.
  focus() { FakeViewContents.focused = this }
  isFocused() { return FakeViewContents.focused === this }
  async executeJavaScript(code) { (this.ran ||= []).push(code) }
  async capturePage() {
    if (this.capturing) await this.capturing()
    return { isEmpty: () => false, toJPEG: () => Buffer.from(`still-${this.devtoolsId}`) }
  }
  isDestroyed() { return this.destroyed }
  close() {
    if (this.destroyed) return
    this.destroyed = true
    this.emit('destroyed')
  }
}

class FakeWebContentsView {
  constructor(options = {}) {
    this.options = options
    this.webContents = options.webContents || new FakeViewContents(options.webPreferences)
    this.bounds = { x: 0, y: 0, width: 0, height: 0 }
  }

  setBounds(bounds) { this.bounds = { ...bounds } }
  getBounds() { return { ...this.bounds } }
  setBackgroundColor(color) { this.background = color }
}

// A window with no page of its own: the park window the browser's tabs live on.
class FakeBaseWindow extends EventEmitter {
  constructor(options = {}) {
    super()
    this.options = options
    this.contentView = new FakeContentView()
    this.destroyed = false
    this.visible = false
    baseWindows.push(this)
  }

  isDestroyed() { return this.destroyed }
  setIgnoreMouseEvents(value) { this.ignoresMouse = value }
  setHiddenInMissionControl(value) { this.hiddenInMissionControl = value }
  setVisibleOnAllWorkspaces(value) { this.onAllWorkspaces = value }
  showInactive() { this.visible = true }
  close() {
    if (this.destroyed) return
    this.destroyed = true
    this.emit('closed')
  }
}
const baseWindows = []

// A session per partition, as `fromPartition` answers: the same one for a name.
class FakeSession extends EventEmitter {
  constructor(partition) {
    super()
    this.partition = partition
    this.jar = []
    this.cleared = []
    const jar = this.jar
    this.cookies = Object.assign(new EventEmitter(), {
      // As Electron's: a `url` reads only the cookies its host would be sent.
      get: async ({ name, url } = {}) => jar.filter((c) => (
        (!name || c.name === name) && (!url || `.${new URL(url).hostname}`.endsWith(`.${c.domain.replace(/^\./, '')}`))
      )).map((c) => ({ ...c })),
      // As Electron's: a cookie of the same name, domain and path is replaced.
      set: async (details) => {
        const cookie = { ...details, domain: details.domain || new URL(details.url).hostname, path: details.path || '/' }
        const same = jar.findIndex((c) => c.name === cookie.name && c.domain === cookie.domain && c.path === cookie.path)
        if (same === -1) jar.push(cookie)
        else jar[same] = cookie
        this.cookies.emit('changed', {}, cookie, 'explicit', false)
      },
    })
  }

  setPermissionRequestHandler(handler) { this.requestHandler = handler }
  setPermissionCheckHandler(handler) { this.checkHandler = handler }
  setUserAgent(ua) { this.userAgent = ua }
  async clearStorageData(options) {
    this.cleared.push(options || 'all')
    if (!options || options.storages?.includes('cookies')) this.jar.length = 0
  }

  async clearCache() { this.cleared.push('cache') }
}
const sessions = new Map()

class FakeBrowserWindow extends EventEmitter {
  constructor(options = {}) {
    super()
    this.options = options
    this.loaded = []
    this.destroyed = false
    this.webContents = new FakeWebContents(this)
    this.contentView = new FakeContentView()
    windows.push(this)
  }

  static getAllWindows() { return windows.filter((w) => !w.destroyed) }
  static getFocusedWindow() { return null }
  // `fromWebContents` is how the PDF path finds the window it was asked from.
  // The stub reads a back-reference the caller hangs on its own fake contents,
  // rather than keeping a registry: the mapping is Electron's, not ours, and a
  // registry here would be a second implementation of it.
  static fromWebContents(wc) { return (wc && wc.window) || null }

  isDestroyed() { return this.destroyed }
  getBounds() { return this.bounds || { x: 0, y: 0, width: this.options.width || 0, height: this.options.height || 0 } }
  setBounds(bounds) { this.bounds = { ...bounds }; (this.boundsSet ||= []).push({ ...bounds }) }
  destroy() { this.close() }
  loadURL(url) { this.loaded.push(url); return Promise.resolve() }
  loadFile(file) { this.loaded.push(`file://${file}`); return Promise.resolve() }
  show() { this.visible = true }
  hide() { this.visible = false }
  isVisible() { return Boolean(this.visible) }
  focus() { focusOrder.push(this) }
  isMinimized() { return false }
  isFocused() { return false }
  restore() {}
  setBackgroundColor() {}
  setVisibleOnAllWorkspaces() {}
  setOverlayIcon() {}
  close() {
    if (this.destroyed) return
    this.destroyed = true
    this.emit('closed')
  }
}

// The menu bar icon, as much of Electron's as tray.js touches.
class FakeTray extends EventEmitter {
  constructor(image) {
    super()
    this.image = image
    this.destroyed = false
    this.bounds = { x: 1000, y: 0, width: 24, height: 33 }
    trays.push(this)
  }

  isDestroyed() { return this.destroyed }
  destroy() { this.destroyed = true }
  getBounds() { return this.bounds }
  setTitle(title, options) {
    this.title = title
    this.titleOptions = options
  }

  setImage(image) { this.image = image }
  setToolTip(tip) { this.tooltip = tip }
  setContextMenu(menu) { this.menu = menu }
  popUpContextMenu(menu) { this.popped = menu }
}

// What the remote-page preload handed to the page, keyed as the page sees it.
const exposed = {}

const electronStub = {
  net: {
    isOnline: () => online,
    // `probe()` reaches the network through Electron's session rather than
    // Node's, so the stub has to carry it. Refusing by default: no test in this
    // suite is entitled to make a real request, and a silent one would make the
    // outage tests depend on whether the machine running them is online.
    request: () => {
      const emitter = new EventEmitter()
      emitter.end = () => setImmediate(() => emitter.emit('error', new Error('net::ERR_CONNECTION_REFUSED')))
      emitter.abort = () => {}
      return emitter
    },
  },
  app: {
    getName: () => appName,
    setName: (value) => { appName = value },
    // Electron derives userData from `getName()`. Kept fixed here so the store
    // stays readable across a rename; that the derivation holds is proven
    // against a real packaged build, not against a stub that re-implements it.
    getPath: () => userData,
    getVersion: () => '0.0.0-test',
    get name() { return appName },
    getLocale: () => systemLocale,
    isPackaged: false,
    isReady: () => false,
    setAsDefaultProtocolClient: () => true,
    on: (event, handler) => {
      if (!appHandlers.has(event)) appHandlers.set(event, [])
      appHandlers.get(event).push(handler)
    },
    requestSingleInstanceLock: () => true,
    commandLine: { appendSwitch: (name) => { switches.add(name) } },
    getLoginItemSettings: () => ({ openAtLogin: loginItems.status === 'enabled', status: loginItems.status }),
    setLoginItemSettings: (settings) => {
      loginItems.calls.push(settings)
      loginItems.status = settings.openAtLogin ? loginItems.onRegister : 'not-registered'
    },
    exit: (code) => { exits.push(code) },
    quit: () => { quits.push(Date.now()) },
    // Windows-only calls, reached when a test runs the shell as Windows.
    setAppUserModelId: () => {},
    setUserTasks: () => {},
    setBadgeCount: () => true,
    // Never resolves unless a test asked for a ready app, so requiring main.js
    // registers its policy and stops there rather than trying to open windows
    // in a runtime that has none.
    whenReady: () => (ready ? Promise.resolve() : new Promise(() => {})),
  },
  shell: {
    openExternal: async (url) => { opened.push(url) },
  },
  clipboard: {
    writeText: async (text) => { copied.push(text) },
  },
  dialog: {
    showErrorBox: (title, content) => { errorBoxes.push({ title, content }) },
    showMessageBox: async (...args) => {
      messageBoxes.push(args)
      return { response: messageBoxResponse }
    },
    showSaveDialog: async () => saveDialog,
  },
  BrowserWindow: FakeBrowserWindow,
  BaseWindow: FakeBaseWindow,
  WebContentsView: FakeWebContentsView,
  session: {
    // The app's windows' own, made afresh by every `loadShell`.
    defaultSession: null,
    fromPartition: (partition) => {
      if (!sessions.has(partition)) sessions.set(partition, new FakeSession(partition))
      return sessions.get(partition)
    },
  },
  Tray: FakeTray,
  nativeImage: {
    createFromBuffer: () => ({ addRepresentation() {}, setTemplateImage() {} }),
    createEmpty: () => ({ empty: true }),
    createFromBitmap: () => ({ bitmap: true }),
  },
  powerMonitor: new EventEmitter(),
  // Squirrel's, which the shell listens on for a quit that installs an update.
  autoUpdater: new EventEmitter(),
  nativeTheme: { themeSource: 'system' },
  screen: {
    getDisplayMatching: () => display,
    getDisplayNearestPoint: () => display,
    getCursorScreenPoint: () => ({ x: 0, y: 0 }),
  },
  Menu: {
    buildFromTemplate: (t) => t,
    setApplicationMenu: (menu) => { applicationMenu = menu },
    getApplicationMenu: () => (applicationMenu
      ? { items: applicationMenu, getMenuItemById: (id) => findMenuItem(applicationMenu, (i) => i.id === id) }
      : null),
  },
  ipcMain: {
    on: (channel, handler) => { ipcListeners.set(channel, handler) },
    handle: (channel, handler) => { ipcHandlers.set(channel, handler) },
  },
  // The renderer half, for running the real preload rather than reading it.
  contextBridge: { exposeInMainWorld: (key, api) => { exposed[key] = api } },
  ipcRenderer: {
    // What main sends the page: a test emits on `rendererBus` as main would send.
    on: (channel, listener) => rendererBus.on(channel, listener),
    removeListener: (channel, listener) => rendererBus.removeListener(channel, listener),
    invoke: async () => undefined,
    sendSync: (channel) => (channel === 'shell:window-facts' ? preloadFacts : undefined),
  },
}

/** The first item in a menu template, at any depth, that `match` takes. */
function findMenuItem(template, match) {
  for (const item of template || []) {
    if (match(item)) return item
    const inner = findMenuItem(item.submenu, match)
    if (inner) return inner
  }
  return null
}

/** An item of the application menu the shell installed, by its label. */
const appMenuItem = (label) => findMenuItem(applicationMenu, (i) => i.label === label)

const load = Module._load
Module._load = function (request, ...rest) {
  if (request === 'electron') return electronStub
  return load.call(this, request, ...rest)
}

/**
 * Load the shell modules under a given edition. Config is read at require time,
 * so the cache has to be dropped between editions.
 */
/** Every shell loaded here, so `cleanup` can close what each one opened. */
const SHELLS = []
// And every browser host, whose gate a ready shell on macOS starts at launch.
const HOSTS = []

/**
 * `platform` is what `process.platform` reads while the modules load, which is
 * when main reads its platform traits; it is put back before this returns.
 */
function loadShell({ platform, ...options } = {}) {
  if (!platform) return loadShellAs(options)
  const real = Object.getOwnPropertyDescriptor(process, 'platform')
  Object.defineProperty(process, 'platform', { value: platform })
  try {
    return loadShellAs(options)
  } finally {
    Object.defineProperty(process, 'platform', real)
  }
}

function loadShellAs({
  edition = 'oss', appOrigin, platformOrigin, serverUrl = null, loginPath, settings, ready: readyApp = false,
  buildConfig, language,
} = {}) {
  if (edition === 'saas') {
    fs.writeFileSync(BUILD_CONFIG, JSON.stringify({
      edition: 'saas',
      appOrigin: appOrigin || 'https://app.example.com',
      platformOrigin: platformOrigin || 'https://platform.example.com',
      pairingOrigin: 'https://api.example.com',
      ...(loginPath ? { loginPath } : {}),
    }))
  } else if (buildConfig) {
    // What a packaged OSS build carries beside the committed defaults.
    fs.writeFileSync(BUILD_CONFIG, JSON.stringify({ edition: 'oss', ...buildConfig }))
  } else {
    fs.rmSync(BUILD_CONFIG, { force: true })
  }

  for (const key of Object.keys(require.cache)) {
    if (key.startsWith(SRC)) delete require.cache[key]
  }
  appName = FALLBACK_NAME
  appHandlers.clear()
  windows.length = 0
  focusOrder.length = 0
  quits.length = 0
  switches.clear()
  trays.length = 0
  applicationMenu = null
  electronStub.session.defaultSession = new FakeSession('')
  ready = readyApp
  fs.rmSync(path.join(userData, 'settings.json'), { force: true })
  // Written before the store is required, so a test can hand it the contents of
  // a settings.json rather than a shape the store itself produced. That is the
  // only way to reach a hand-edited file, which is the input that matters here.
  if (settings) fs.writeFileSync(path.join(userData, 'settings.json'), JSON.stringify(settings))

  const store = require(path.join(SRC, 'store.js'))
  if (serverUrl) store.set('serverUrl', serverUrl)

  const shell = {
    store,
    config: require(path.join(SRC, 'config.js')),
    origins: require(path.join(SRC, 'origins.js')),
    backend: require(path.join(SRC, 'backend.js')),
    policy: require(path.join(SRC, 'policy.js')),
    oauth: require(path.join(SRC, 'oauth.js')),
    deeplink: require(path.join(SRC, 'deeplink.js')),
    theme: require(path.join(SRC, 'theme.js')),
    outage: require(path.join(SRC, 'outage.js')),
    pdf: require(path.join(SRC, 'pdf.js')),
    captive: require(path.join(SRC, 'captive.js')),
    remoteControl: require(path.join(SRC, 'remoteControl.js')),
    main: require(path.join(SRC, 'main.js')),
    pageFacts: require(path.join(SRC, 'pageFacts.js')),
  }
  // `oauth` and the browser host are the modules here that can own an OS
  // resource, a listening port each. A callback
  // listener outlives the suite that opened it -- and a suite need not have
  // asked for one, since a sign-in refused for want of a port starts one so the
  // next attempt is not refused for a condition that already cleared. Left open,
  // it holds the runner's event loop past the last test and the file is reported
  // cancelled rather than passed.
  SHELLS.push(shell.oauth)
  HOSTS.push(shell.main.browserHost)
  // Before the launch gets to read it: nothing runs until this returns.
  if (language) {
    electronStub.session.defaultSession.cookies.set({ url: shell.origins.appOrigin(), name: 'locale', value: language })
  }
  return shell
}

/** A saas install that has signed in before, so a launch opens the app. */
function signedIn({ consoleSharesMainWindow }) {
  const shell = loadShell({ edition: 'saas' })
  shell.store.set('reachedApp', true)
  shell.store.set('appChrome', true)
  shell.store.set('platformChrome', consoleSharesMainWindow)
  return shell
}

/** What macOS does with a link to the registered scheme: `open-url`, for the shell to claim. */
const openUrl = (url) => emitApp('open-url', { preventDefault() {} }, url)

/** The console's window of its own, as against the main window. */
const isAccount = (win) => win.options.title === 'Account'

/** What Chromium hands `will-navigate` for a page-initiated main-frame load. */
function navigateFrom(win, url) {
  const event = { isMainFrame: true, defaultPrevented: false, preventDefault() { this.defaultPrevented = true } }
  win.webContents.emit('will-navigate', event, url)
  return event
}

/** Run `fn` with console.warn captured, and answer with every line it wrote. */
function quietly(fn) {
  const warned = []
  const realWarn = console.warn
  console.warn = (...a) => warned.push(a.join(' '))
  try {
    fn()
  } finally {
    console.warn = realWarn
  }
  return warned
}

/** Run `fn` with console.log and console.warn captured, and answer with every line, in order. */
function logged(fn) {
  const lines = []
  const { log, warn } = console
  console.log = (...a) => lines.push(a.join(' '))
  console.warn = (...a) => lines.push(a.join(' '))
  try {
    fn()
  } finally {
    console.log = log
    console.warn = warn
  }
  return lines
}

/**
 * An IPC event from `win`'s page at `url`: the window is moved there and its
 * main frame runs as `origin` (the URL's own unless said otherwise), which is
 * what the shell's sender checks read.
 */
function from(win, url, origin = new URL(url).origin) {
  win.loadURL(url)
  win.webContents.mainFrame = { origin }
  return { sender: win.webContents, senderFrame: win.webContents.mainFrame }
}

/** A `close` event, which records whether a handler refused it. */
const closeEvent = () => ({ prevented: false, preventDefault() { this.prevented = true } })

/** What Electron does to a window in a quit's sweep: asks, and closes it if nobody refused. */
function sweep(win) {
  const event = closeEvent()
  win.emit('close', event)
  if (!event.prevented) win.close()
  return event
}

/** The menu bar window the shell has open, if any. */
function menubarWindow() {
  const isMenubar = (w) => !w.destroyed && new URL(w.loaded.at(-1) || 'about:blank').pathname === '/desktop/menubar'
  return windows.filter(isMenubar).at(-1) || null
}

/**
 * A shell whose app is ready: `whenReady` has run, so the menu bar window and
 * its icon exist, and closing or quitting is decided as it is at a desk. A test
 * ends it the way the app ends, with `emitApp('will-quit')`.
 */
async function readyShell(options) {
  const shell = loadShell({ ...options, ready: true })
  // The ready handler awaits the sign-in callback server before it opens anything.
  for (let i = 0; i < 50 && !menubarWindow(); i += 1) {
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
  if (!menubarWindow()) throw new Error('the ready app made no menu bar window')
  // The page calls in as it mounts, which is what lets the panel open.
  const bar = menubarWindow()
  ipcListeners.get('shell:set-tray-items')(from(bar, bar.loaded.at(-1)), [], { refreshMs: 300000 })
  return shell
}

/** Intervals that run when told to, by period. */
function fakeTimers() {
  const live = new Map()
  let id = 0
  return {
    setInterval(fn, ms) { live.set(++id, { fn, ms }); return id },
    clearInterval(handle) { live.delete(handle) },
    periods: () => [...live.values()].map((t) => t.ms).sort((a, b) => a - b),
    fire(ms) { for (const t of [...live.values()]) if (t.ms === ms) t.fn() },
  }
}

// Electron's Notification, as much of it as notify.js touches. Not on the stub
// unless a test puts it there (`useNotifications`): without it the shell reads
// notifications as unsupported, which is what every other test wants.
const notifications = []
class FakeNotification extends EventEmitter {
  static isSupported() { return FakeNotification.supported }
  static remove(ids) { FakeNotification.removed.push(...[].concat(ids)) }
  constructor(options) {
    super()
    this.options = options
    this.closed = false
    notifications.push(this)
  }

  show() { this.shown = true }
  close() { this.closed = true; this.emit('close', {}) }
}
FakeNotification.supported = true
FakeNotification.removed = []

/** Put the fake Notification on the stub, with nothing posted yet. */
function useNotifications() {
  notifications.length = 0
  FakeNotification.removed.length = 0
  FakeNotification.supported = true
  electronStub.Notification = FakeNotification
}

function dropNotifications() {
  delete electronStub.Notification
}

/**
 * Load the packaged entry rather than main, with a config written to fail
 * validation. The entry's whole job is what happens when a require throws, so it
 * is the one thing that cannot be exercised through `loadShell`.
 */
function loadEntryWith(buildConfig) {
  fs.writeFileSync(BUILD_CONFIG, JSON.stringify(buildConfig))
  for (const key of Object.keys(require.cache)) {
    if (key.startsWith(SRC)) delete require.cache[key]
  }
  errorBoxes.length = 0
  exits.length = 0
  require(path.join(SRC, 'index.js'))
  return { errorBoxes, exits }
}

/**
 * Run the real remote-page preload and answer with what it exposed. `facts` is
 * what main answers its `shell:window-facts` with. It reads `location` to decide
 * whether it is on the outage page, so a remote page is stood in for while it
 * runs.
 */
function loadPreload(facts = null) {
  const file = path.join(SRC, 'preload.js')
  delete require.cache[file]
  for (const key of Object.keys(exposed)) delete exposed[key]
  const had = Object.prototype.hasOwnProperty.call(globalThis, 'location')
  const saved = globalThis.location
  globalThis.location = { protocol: 'https:' }
  preloadFacts = facts
  try {
    require(file)
  } finally {
    preloadFacts = null
    if (had) globalThis.location = saved
    else delete globalThis.location
  }
  return { ...exposed }
}

/** Directories a test made and wants the shared teardown to take away again. */
const TEMP_DIRS = []

/** A temp directory this suite will not leave behind. */
function tempDir(prefix) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix))
  TEMP_DIRS.push(dir)
  return dir
}

/** Runs `fn` while `process.platform` reads `platform`, as the updater reads it per event and download. */
function onPlatform(platform, fn) {
  const real = Object.getOwnPropertyDescriptor(process, 'platform')
  Object.defineProperty(process, 'platform', { value: platform })
  try {
    return fn()
  } finally {
    Object.defineProperty(process, 'platform', real)
  }
}

function cleanup() {
  for (const oauth of SHELLS.splice(0)) oauth.stopCallbackServer()
  for (const host of HOSTS.splice(0)) host?.stop()
  if (STASHED_BUILD_CONFIG) fs.writeFileSync(BUILD_CONFIG, STASHED_BUILD_CONFIG)
  else fs.rmSync(BUILD_CONFIG, { force: true })
  fs.rmSync(userData, { recursive: true, force: true })
  fs.rmSync(home, { recursive: true, force: true })
  for (const dir of TEMP_DIRS) fs.rmSync(dir, { recursive: true, force: true })
}

module.exports = {
  loadShell, loadEntryWith, loadPreload, rendererBus, cleanup, opened, copied, electronStub, setOnline, setSaveDialog, tempDir, onPlatform,
  emitApp, windows, focusOrder, signedIn, openUrl, isAccount, navigateFrom, quietly,
  loginItems, resetLoginItems, messageBoxes, setMessageBox, ipcHandlers, ipcListeners, quits, switches, trays, display,
  logged, from, closeEvent, sweep, menubarWindow, readyShell, fakeTimers, appMenuItem, findMenuItem,
  notifications, FakeNotification, useNotifications, dropNotifications,
  setSystemLocale, home, baseWindows, sessions, FakeWebContentsView, FakeViewContents,
}
