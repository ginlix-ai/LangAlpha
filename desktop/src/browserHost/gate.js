'use strict'

const crypto = require('node:crypto')
const http = require('node:http')
const { WebSocketServer } = require('ws')

// The CDP endpoint the agent's browser engine attaches to. It speaks the
// browser-level half of the protocol itself, over the host's tabs and nothing
// else, and hands each tab's session-level traffic to that tab's own debugger.
// Electron's own DevTools port would list every webContents in the app, the
// app's windows and their signed-in session among them, so it is never opened.
//
// `host` is the tabs (host.js), and `video` the shown tab as H.264 (video.js),
// served at the token's path with `/video` added: no Electron is touched here,
// so the whole protocol surface is testable against fakes.
//
//   pid, version() -> { product, userAgent, jsVersion }
//   tabs() -> [{ id, url, title, active, openerId }], tab(id) -> one or null
//   createTab({ url, background }) -> Promise<id>
//   closeTab(id), activateTab(id) -> bool; viewSize(id) -> { width, height }
//   debuggerOf(id) -> a webContents.debugger
//   getCookies() -> Promise<CDP cookies>, setCookies(cdp), clearCookies()
//   setDownloadBehavior({ behavior, downloadPath })
//   setChoices({ signins, revision }), eraseSignins() -> Promise
//   noteClosedForRoom(count): the runtime closed that many tabs to make room
//   agentInput(id, busy, method): the agent is dispatching that Input command to that tab
//   events 'tab-created', 'tab-changed', 'tab-destroyed' (id),
//   'download' (a Browser.download* method, its params)
//
//   video.serve(socket, { kbps }): sends the shown tab on `socket` until it
//   closes, closing the socket served before it; video.stop() closes the one served

const PATH_PREFIX = '/devtools/browser/'
const VIDEO_SUFFIX = '/video'
// What the runtime may ask the video's bitrate to be, in kbps.
const VIDEO_KBPS = Object.freeze({ min: 500, max: 40_000, fallback: 6000 })

// A screenshot of a large retina page is tens of megabytes of base64, and a
// client may send one back (an upload, a large script). Past this the peer is
// misbehaving.
const MAX_MESSAGE = 256 * 1024 * 1024

// Outgoing messages go out in frames of at most this size: some clients cap a
// single frame far below their message cap (16 MiB is a common default).
const FRAME_CHUNK = 1024 * 1024

const CLOSE_GRACE_MS = 1000

// Chromium captures and encodes a tab's next screencast frame once an earlier
// one is acknowledged, and the engine acknowledges each at once, so the app
// would encode every frame the page paints, up to 60 a second, for a stream no
// viewer of a tab the app hosts takes past 30 (the person on this Mac sees the
// page natively). The gate spaces the acknowledgements a frame's time apart.
// This caps the rate a viewer's `maxFps` (the web's `STREAM_FPS`) asks the
// engine for.
const SCREENCAST_FRAME_MS = 1000 / 30

class CdpError extends Error {
  constructor(code, message) {
    super(message)
    this.code = code
  }
}

const notFound = (method) => new CdpError(-32601, `'${method}' wasn't found`)
const noTarget = () => new CdpError(-32602, 'No target with given id found')
const noSession = () => new CdpError(-32001, 'Session with given id not found.')
const notAllowed = (method) => new CdpError(-32000, `${method} is not allowed through this endpoint`)

/** A new id in Chrome's shape (32 upper-case hex), for gate sessions. */
const newSessionId = () => crypto.randomBytes(16).toString('hex').toUpperCase()

/**
 * Session-level commands the gate answers itself, over the tabs' own session.
 * Sent to a tab's debugger, each would resolve an omitted browser context to
 * the default one, which in Electron is the app's own session: its cookies, its
 * downloads.
 */
const ANSWERED_FOR_TABS = new Set([
  'Storage.getCookies', 'Storage.setCookies', 'Storage.clearCookies', 'Browser.setDownloadBehavior', 'Page.setDownloadBehavior',
])

/**
 * Whether a session-level command may reach a tab's debugger.
 *
 * Electron's debugger is a trusted client, so a page session it holds can
 * call the browser-wide Target and Browser methods. Through those a tab's
 * session would list, attach to and drive the app's own windows, or close the
 * app. The page itself only needs its own children (iframes, workers) and a few
 * harmless reads. A method that names a browser context, or that would fall
 * back to the default one (the app's), is answered by the gate or refused.
 */
function sessionAllows(method, params, { ownTargetId, isChild }) {
  const p = params || {}
  if (ANSWERED_FOR_TABS.has(method)) return false
  if (method.startsWith('Target.')) {
    if (method === 'Target.setAutoAttach') return true
    if (method === 'Target.getTargetInfo') return !p.targetId || p.targetId === ownTargetId
    if (method === 'Target.detachFromTarget') return typeof p.sessionId === 'string' && isChild(p.sessionId)
    return false
  }
  if (method.startsWith('Browser.')) return method === 'Browser.getVersion'
  if (p.browserContextId !== undefined) return false
  // A trace records the whole browser, the app's own windows among it.
  if (method.startsWith('Tracing.')) return false
  if (method.startsWith('Tethering.')) return false
  return true
}

function sameToken(given, token) {
  const a = Buffer.from(String(given))
  const b = Buffer.from(String(token))
  return a.length === b.length && crypto.timingSafeEqual(a, b)
}

/** One text message, in frames no client refuses for their size. */
function sendText(socket, text) {
  if (socket.readyState !== socket.OPEN) return
  const data = Buffer.from(text, 'utf8')
  if (data.length <= FRAME_CHUNK) {
    socket.send(text)
    return
  }
  for (let at = 0; at < data.length; at += FRAME_CHUNK) {
    const end = Math.min(at + FRAME_CHUNK, data.length)
    socket.send(data.subarray(at, end), { binary: false, fin: end === data.length })
  }
}

/** Turn a request away before any upgrade. */
function refuse(socket) {
  if (socket.destroyed) return
  socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n')
  socket.destroy()
}

/** The bitrate a video upgrade's query asks for, kept to what an encoder takes. */
function videoKbps(query) {
  const asked = Number(new URLSearchParams(query).get('kbps'))
  if (!Number.isInteger(asked) || asked <= 0) return VIDEO_KBPS.fallback
  return Math.min(VIDEO_KBPS.max, Math.max(VIDEO_KBPS.min, asked))
}

function createGate({ host, token, video, log = console }) {
  if (!token) throw new Error('the gate needs a token')
  if (!video) throw new Error('the gate needs a video')

  // One per WebSocket: { socket, discover, autoAttach, send(text) }.
  const conns = new Set()
  // Gate session id -> { conn, tab }, `tab` being the attached tab below.
  const sessions = new Map()
  // Tab id -> what the gate holds of a tab while any session is on it: its
  // debugger and the listeners on it, the gate sessions on it, and the child
  // sessions (iframes, workers) its debugger reported. Made in `hold`, dropped
  // in `release`.
  const attached = new Map()
  let server = null

  // --- target infos

  const onTab = (conn, id) => [...(attached.get(id)?.sessions || [])].some((s) => sessions.get(s)?.conn === conn)

  function targetInfo(tab, conn) {
    const info = {
      targetId: tab.id,
      type: 'page',
      title: tab.title || '',
      url: tab.url || '',
      attached: Boolean(conn) && onTab(conn, tab.id),
      canAccessOpener: false,
    }
    // As Chrome names it: Back on a tab a link opened shows its opener, and
    // making room never closes the opener of the tab shown.
    if (tab.openerId) info.openerId = tab.openerId
    if (tab.browserContextId) info.browserContextId = tab.browserContextId
    return info
  }

  const browserInfo = () => ({
    targetId: 'browser', type: 'browser', title: '', url: '', attached: true, canAccessOpener: false,
  })

  /** The attached tab a child session belongs to, or null. */
  function childOwner(childId) {
    for (const tab of attached.values()) if (tab.children.has(childId)) return tab
    return null
  }

  // --- the debugger, held while any session is on its tab

  function hold(id) {
    if (attached.has(id)) return attached.get(id)
    const dbg = host.debuggerOf(id)
    if (!dbg) throw noTarget()
    if (!dbg.isAttached()) {
      try {
        dbg.attach('1.3')
      } catch (err) {
        throw new CdpError(-32000, `Could not attach to the tab: ${err.message}`)
      }
    }
    // `ackedAt`: when the last screencast acknowledgement reaches the debugger.
    const tab = { id, dbg, sessions: new Set(), children: new Set(), ackedAt: -Infinity }
    tab.onMessage = (_event, method, params, childId) => deliverEvent(tab, method, params, childId)
    tab.onDetach = () => dropTab(id)
    dbg.on('message', tab.onMessage)
    dbg.on('detach', tab.onDetach)
    attached.set(id, tab)
    return tab
  }

  function release(tab) {
    if (attached.get(tab.id) !== tab) return
    attached.delete(tab.id)
    tab.dbg.removeListener('message', tab.onMessage)
    tab.dbg.removeListener('detach', tab.onDetach)
    try {
      if (tab.dbg.isAttached()) tab.dbg.detach()
    } catch {
      // The tab is already gone.
    }
  }

  function deliverEvent(tab, method, params, childId) {
    if (method === 'Target.attachedToTarget' && params?.sessionId) tab.children.add(params.sessionId)
    if (!childId) {
      for (const id of tab.sessions) sessions.get(id)?.conn.send(JSON.stringify({ method, params, sessionId: id }))
    } else {
      // A child's event goes once to each connection on the tab, under the child's own id.
      const seen = new Set()
      for (const id of tab.sessions) {
        const conn = sessions.get(id)?.conn
        if (!conn || seen.has(conn)) continue
        seen.add(conn)
        conn.send(JSON.stringify({ method, params, sessionId: childId }))
      }
    }
    if (method === 'Target.detachedFromTarget' && params?.sessionId) tab.children.delete(params.sessionId)
  }

  // --- sessions

  function attach(conn, id, { auto = false } = {}) {
    const info = host.tab(id)
    if (!info) throw noTarget()
    const tab = hold(id)
    const sessionId = newSessionId()
    sessions.set(sessionId, { conn, tab })
    tab.sessions.add(sessionId)
    if (auto) conn.autoSessions.add(sessionId)
    emit(conn, 'Target.attachedToTarget', {
      sessionId, targetInfo: targetInfo(info, conn), waitingForDebugger: false,
    })
    return sessionId
  }

  function detach(sessionId, { notify = true } = {}) {
    const entry = sessions.get(sessionId)
    if (!entry) return
    sessions.delete(sessionId)
    entry.tab.sessions.delete(sessionId)
    entry.conn.autoSessions.delete(sessionId)
    if (notify) emit(entry.conn, 'Target.detachedFromTarget', { sessionId, targetId: entry.tab.id })
    if (entry.tab.sessions.size === 0) release(entry.tab)
  }

  /** Every session on a tab goes: the tab closed, or its debugger was taken. */
  function dropTab(id) {
    const tab = attached.get(id)
    if (!tab) return
    for (const sessionId of [...tab.sessions]) detach(sessionId)
    release(tab)
  }

  function emit(conn, method, params) {
    conn.send(JSON.stringify({ method, params }))
  }

  // --- what the gate answers over the tabs' own session, at either level

  async function answerForTabs(conn, method, p) {
    // The gate's tabs share one context; it has no other to name.
    if (p.browserContextId !== undefined) throw new CdpError(-32602, 'Failed to find browser context with id')
    switch (method) {
      case 'Storage.getCookies':
        return { cookies: await host.getCookies() }
      case 'Storage.setCookies': {
        if (!Array.isArray(p.cookies)) throw new CdpError(-32602, 'Invalid parameters: cookies must be an array')
        const taken = await host.setCookies(p.cookies)
        // As Chrome does, the client hears of a cookie refused; those set before it stay set.
        if (taken !== p.cookies.length) throw new CdpError(-32602, `Invalid cookie fields: set ${taken} of ${p.cookies.length}`)
        return {}
      }
      case 'Storage.clearCookies':
        await host.clearCookies()
        return {}
      case 'Browser.setDownloadBehavior':
      case 'Page.setDownloadBehavior':
        try {
          host.setDownloadBehavior({ behavior: p.behavior, downloadPath: p.downloadPath })
        } catch (err) {
          throw new CdpError(-32602, err.message)
        }
        // As Chrome does: the client that asks for events hears every download.
        if (method === 'Browser.setDownloadBehavior') conn.downloadEvents = Boolean(p.eventsEnabled)
        return {}
      default:
        throw notFound(method)
    }
  }

  // --- browser-level methods

  async function browserCommand(conn, method, params) {
    const p = params || {}
    if (ANSWERED_FOR_TABS.has(method) && method !== 'Page.setDownloadBehavior') return answerForTabs(conn, method, p)
    switch (method) {
      case 'Browser.getVersion': {
        const v = host.version()
        return { protocolVersion: '1.3', product: v.product, revision: '', userAgent: v.userAgent, jsVersion: v.jsVersion }
      }
      // The engine sends these as it would to its own Chrome. The app's tabs
      // outlive the engine and close with the runtime's word, their session
      // refuses every permission whatever is granted, and their size is the
      // view's: so each is answered, and none acts.
      case 'Browser.close':
      case 'Browser.grantPermissions':
      case 'Browser.resetPermissions':
      case 'Browser.setContentsSize':
        return {}
      case 'Browser.getWindowForTarget': {
        const id = p.targetId || host.tabs().find((t) => t.active)?.id
        if (p.targetId && !host.tab(p.targetId)) throw noTarget()
        const size = (id && host.viewSize(id)) || { width: 0, height: 0 }
        return { windowId: 1, bounds: { left: 0, top: 0, width: size.width, height: size.height, windowState: 'normal' } }
      }
      case 'Target.setDiscoverTargets':
        conn.discover = Boolean(p.discover)
        if (conn.discover) for (const tab of host.tabs()) emit(conn, 'Target.targetCreated', { targetInfo: targetInfo(tab, conn) })
        return {}
      case 'Target.getTargets':
        return { targetInfos: host.tabs().map((tab) => targetInfo(tab, conn)) }
      case 'Target.getTargetInfo': {
        if (!p.targetId) return { targetInfo: browserInfo() }
        const tab = host.tab(p.targetId)
        if (!tab) throw noTarget()
        return { targetInfo: targetInfo(tab, conn) }
      }
      case 'Target.createTarget': {
        const url = typeof p.url === 'string' && p.url ? p.url : 'about:blank'
        const targetId = await host.createTab({ url, background: Boolean(p.background) })
        return { targetId }
      }
      case 'Target.closeTarget':
        if (!host.tab(p.targetId)) throw noTarget()
        host.closeTab(p.targetId)
        return { success: true }
      case 'Target.activateTarget':
        if (!host.activateTab(p.targetId)) throw noTarget()
        return {}
      case 'Target.attachToTarget':
        if (p.flatten === false) throw new CdpError(-32000, 'Only flatten sessions are supported')
        return { sessionId: attach(conn, p.targetId) }
      case 'Target.detachFromTarget': {
        const entry = sessions.get(p.sessionId)
        if (!entry || entry.conn !== conn) throw noSession()
        detach(p.sessionId)
        return {}
      }
      case 'Target.setAutoAttach':
        // As Chrome's browser target does: every tab, now and as it opens, gets
        // a session of this connection's, and turned off, those sessions go.
        conn.autoAttach = Boolean(p.autoAttach) && p.flatten !== false
        if (conn.autoAttach) {
          for (const tab of host.tabs()) if (!onTab(conn, tab.id)) attach(conn, tab.id, { auto: true })
        } else {
          for (const sessionId of [...conn.autoSessions]) detach(sessionId)
        }
        return {}
      case 'Target.getBrowserContexts':
        return { browserContextIds: [] }
      case 'Target.createBrowserContext':
        throw new CdpError(-32000, 'Not supported')
      case 'LangAlpha.setChoices':
        await host.setChoices({ signins: Boolean(p.signins), revision: Number.isFinite(p.revision) ? p.revision : 0 })
        return {}
      case 'LangAlpha.eraseSignins':
        await host.eraseSignins()
        return {}
      // The runtime closed tabs shown least lately past its limit, which the
      // person's view of the tabs says, as the stream says it to its viewers.
      case 'LangAlpha.noteClosedForRoom':
        if (!Number.isInteger(p.count) || p.count < 1) throw new CdpError(-32602, 'Invalid parameters: count must be a positive integer')
        host.noteClosedForRoom(p.count)
        return {}
      // Version 2 shows the tab Page.bringToFront names and counts the tabs
      // closed to make room, so the runtime may follow the tab it shows.
      // Version 3 serves that tab as video; a Mac without a hardware encoder
      // answers `unavailable` on the video socket.
      case 'LangAlpha.status':
        return {
          version: 3,
          pid: host.pid,
          tabs: host.tabs().map(({ id, url, title, active }) => ({ targetId: id, url, title, active })),
        }
      default:
        throw notFound(method)
    }
  }

  // --- session-level methods, routed to the tab's debugger

  /**
   * Commands of a tab's own session (not a child's) that the gate answers its
   * own way once `sessionAllows` has let them through. A child's go to the
   * debugger.
   */
  const TOP_LEVEL = {
    // The engine switches tabs this way, and the tab Chrome brings to the front
    // is the one the app shows; the tab's own debugger would only focus it
    // where it is parked, out of sight.
    'Page.bringToFront': (tab) => {
      host.activateTab(tab.id)
      return {}
    },
    // Each acknowledgement lets Chromium capture one more frame, so spacing
    // them spaces the frames. On the monotonic clock, which a wall clock set
    // back cannot hold the stream on.
    'Page.screencastFrameAck': (tab, method, params) => {
      const now = performance.now()
      const at = Math.max(now, tab.ackedAt + SCREENCAST_FRAME_MS)
      tab.ackedAt = at
      if (at === now) return toDebugger(tab, method, params)
      // Answered now, so the engine sends the frame on without waiting.
      setTimeout(() => {
        if (attached.get(tab.id) === tab) tab.dbg.sendCommand(method, params || {}).catch(() => {})
      }, at - now)
      return {}
    },
  }

  async function sessionCommand(conn, sessionId, method, params) {
    let tab
    let childId
    const own = sessions.get(sessionId)
    if (own) {
      if (own.conn !== conn) throw noSession()
      tab = own.tab
    } else {
      tab = childOwner(sessionId)
      if (!tab || !onTab(conn, tab.id)) throw noSession()
      childId = sessionId
    }
    if (attached.get(tab.id) !== tab) throw noSession()
    if (ANSWERED_FOR_TABS.has(method)) return answerForTabs(conn, method, params || {})
    const isChild = (id) => tab.children.has(id)
    if (!sessionAllows(method, params, { ownTargetId: tab.id, isChild })) throw notAllowed(method)
    const answer = !childId && Object.hasOwn(TOP_LEVEL, method) ? TOP_LEVEL[method] : toDebugger
    return answer(tab, method, params, childId)
  }

  async function toDebugger(tab, method, params, childId) {
    const input = method.startsWith('Input.')
    if (input) host.agentInput?.(tab.id, true, method)
    try {
      return await tab.dbg.sendCommand(method, params || {}, childId)
    } catch (err) {
      throw new CdpError(-32000, err.message || String(err))
    } finally {
      if (input) host.agentInput?.(tab.id, false, method)
    }
  }

  async function onMessage(conn, raw) {
    let msg
    try {
      msg = JSON.parse(raw)
    } catch {
      conn.send(JSON.stringify({ error: { code: -32700, message: 'Message must be a valid JSON' } }))
      return
    }
    if (!msg || typeof msg !== 'object' || !Number.isInteger(msg.id) || typeof msg.method !== 'string') {
      conn.send(JSON.stringify({ id: msg?.id, error: { code: -32600, message: 'Message must have integer id and string method' } }))
      return
    }
    const { id, method, params, sessionId } = msg
    const reply = (body) => conn.send(JSON.stringify(sessionId ? { id, ...body, sessionId } : { id, ...body }))
    try {
      const result = sessionId
        ? await sessionCommand(conn, sessionId, method, params)
        : await browserCommand(conn, method, params)
      reply({ result: result || {} })
    } catch (err) {
      const code = err instanceof CdpError ? err.code : -32000
      reply({ error: { code, message: err.message || String(err) } })
    }
  }

  function connect(socket) {
    const conn = {
      socket, discover: false, autoAttach: false, autoSessions: new Set(), downloadEvents: false, send: (text) => sendText(socket, text),
    }
    conns.add(conn)
    socket.on('message', (data) => {
      onMessage(conn, String(data)).catch((err) => log.warn?.(`[browser] gate message failed: ${err.message}`))
    })
    // A peer that breaks the protocol is closed by the library; its error says nothing more.
    socket.on('error', () => {})
    socket.on('close', () => {
      conns.delete(conn)
      for (const [id, entry] of [...sessions]) if (entry.conn === conn) detach(id, { notify: false })
    })
  }

  // --- tab events from the host

  function onTabCreated(id) {
    const tab = host.tab(id)
    if (!tab) return
    for (const conn of conns) {
      if (conn.discover) emit(conn, 'Target.targetCreated', { targetInfo: targetInfo(tab, conn) })
      if (conn.autoAttach && !onTab(conn, id)) {
        try {
          attach(conn, id, { auto: true })
        } catch (err) {
          log.warn?.(`[browser] could not attach a new tab: ${err.message}`)
        }
      }
    }
  }

  function onTabChanged(id) {
    const tab = host.tab(id)
    if (!tab) return
    for (const conn of conns) if (conn.discover) emit(conn, 'Target.targetInfoChanged', { targetInfo: targetInfo(tab, conn) })
  }

  function onTabDestroyed(id) {
    dropTab(id)
    for (const conn of conns) if (conn.discover) emit(conn, 'Target.targetDestroyed', { targetId: id })
  }

  // Browser-level, as Chrome sends them, to the connections that asked.
  function onDownload(method, params) {
    for (const conn of conns) if (conn.downloadEvents) emit(conn, method, params)
  }

  host.on('tab-created', onTabCreated)
  host.on('tab-changed', onTabChanged)
  host.on('tab-destroyed', onTabDestroyed)
  host.on('download', onDownload)

  // --- the listener

  const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_MESSAGE, perMessageDeflate: false })

  function ownHost(value) {
    const port = server?.address()?.port
    return port !== undefined && (value === `127.0.0.1:${port}` || value === `localhost:${port}`)
  }

  function onUpgrade(req, socket, head) {
    // A page in any browser sends Origin on a WebSocket and cannot leave it off;
    // the engine and the runtime never send one.
    if (req.headers.origin !== undefined) return refuse(socket)
    // A client that reached this port under another name (a rebound DNS name)
    // is not one of ours: the engine and the runtime dial the loopback address.
    if (!ownHost(req.headers.host)) return refuse(socket)
    const url = String(req.url || '')
    if (!url.startsWith(PATH_PREFIX)) return refuse(socket)
    const rest = url.slice(PATH_PREFIX.length)
    const asks = rest.indexOf('?')
    const path = asks < 0 ? rest : rest.slice(0, asks)
    const query = asks < 0 ? null : rest.slice(asks + 1)
    if (path.endsWith(VIDEO_SUFFIX) && sameToken(path.slice(0, -VIDEO_SUFFIX.length), token)) {
      wss.handleUpgrade(req, socket, head, (ws) => {
        ws.on('error', () => {})
        video.serve(ws, { kbps: videoKbps(query || '') })
      })
      return undefined
    }
    if (query !== null || !sameToken(path, token)) return refuse(socket)
    wss.handleUpgrade(req, socket, head, connect)
    return undefined
  }

  function listen(port = 0) {
    return new Promise((resolve, reject) => {
      server = http.createServer((_req, res) => {
        res.writeHead(403, { Connection: 'close', 'Content-Length': '0' })
        res.end()
      })
      server.on('upgrade', onUpgrade)
      server.on('clientError', (_err, socket) => socket.destroy())
      server.once('error', reject)
      server.listen(port, '127.0.0.1', () => {
        server.removeListener('error', reject)
        // The app's life is its windows and its quit, never this port.
        server.unref()
        resolve(server.address().port)
      })
    })
  }

  function close() {
    host.removeListener('tab-created', onTabCreated)
    host.removeListener('tab-changed', onTabChanged)
    host.removeListener('tab-destroyed', onTabDestroyed)
    host.removeListener('download', onDownload)
    for (const conn of [...conns]) conn.socket.close(1001)
    video.stop()
    for (const tab of [...attached.values()]) release(tab)
    if (!server) return Promise.resolve()
    const s = server
    server = null
    return new Promise((resolve) => {
      // A peer that never answers the close is not left holding the port open:
      // the server's clients are every socket it upgraded, the video's too.
      const grace = setTimeout(() => {
        for (const socket of wss.clients) socket.terminate()
      }, CLOSE_GRACE_MS)
      grace.unref()
      s.close(() => {
        clearTimeout(grace)
        resolve()
      })
    })
  }

  return { listen, close, url: (port) => `ws://127.0.0.1:${port}${PATH_PREFIX}${token}` }
}

module.exports = {
  createGate, sessionAllows, videoKbps, CdpError, PATH_PREFIX, VIDEO_SUFFIX, MAX_MESSAGE, FRAME_CHUNK, SCREENCAST_FRAME_MS,
}
