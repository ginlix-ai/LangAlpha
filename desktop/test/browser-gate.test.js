'use strict'

// The CDP gate the agent's browser engine attaches to (browserHost/gate.js).
// What matters most is what it refuses: a page in any browser on this Mac, a
// wrong token, and every way of reaching a webContents that is not one of the
// agent's tabs, the app's own signed-in windows above all. Run against a fake
// host and a real socket.

const { test, describe, after, beforeEach, afterEach } = require('node:test')
const assert = require('node:assert/strict')
const http = require('node:http')
const net = require('node:net')
const crypto = require('node:crypto')
const { EventEmitter } = require('node:events')

const { cleanup } = require('./helpers')
const { createGate, sessionAllows, videoKbps, FRAME_CHUNK, SCREENCAST_FRAME_MS } = require('../src/browserHost/gate.js')

after(cleanup)

const TOKEN = 'k'.repeat(43)

class FakeDebugger extends EventEmitter {
  constructor() {
    super()
    this.attached = false
    this.sent = []
    this.answer = () => ({})
  }

  attach() { this.attached = true }
  detach() { this.attached = false }
  isAttached() { return this.attached }
  async sendCommand(method, params, sessionId) {
    this.sent.push({ method, params, sessionId })
    return this.answer(method, params, sessionId)
  }
}

function fakeHost() {
  const host = new EventEmitter()
  const tabs = new Map()
  let n = 0
  host.pid = 4242
  host.choices = []
  host.inputs = []
  host.cookieCalls = []
  host.downloadBehaviors = []
  host.closedForRoom = 0
  host.add = (url = 'about:blank', openerId = undefined) => {
    n += 1
    const id = `T${n}`
    tabs.set(id, { id, url, title: `tab ${n}`, active: false, openerId, dbg: new FakeDebugger() })
    host.emit('tab-created', id)
    return id
  }
  host.drop = (id) => {
    tabs.delete(id)
    host.emit('tab-destroyed', id)
  }
  const info = (t) => ({ id: t.id, url: t.url, title: t.title, active: t.active, openerId: t.openerId })
  Object.assign(host, {
    version: () => ({ product: 'Chrome/140.0.0.0', userAgent: 'UA', jsVersion: '14.0' }),
    tabs: () => [...tabs.values()].map(info),
    tab: (id) => (tabs.has(id) ? info(tabs.get(id)) : null),
    createTab: async ({ url }) => host.add(url),
    closeTab: (id) => { host.drop(id); return true },
    activateTab: (id) => {
      if (!tabs.has(id)) return false
      for (const t of tabs.values()) t.active = t.id === id
      return true
    },
    viewSize: () => ({ width: 1280, height: 800 }),
    debuggerOf: (id) => tabs.get(id)?.dbg || null,
    getCookies: async () => [{ name: 'a', value: '1' }],
    setCookies: async (cookies) => {
      host.cookieCalls.push(['set', cookies])
      return cookies.filter((c) => c.name !== 'refused').length
    },
    clearCookies: async () => { host.cookieCalls.push(['clear']) },
    setDownloadBehavior: (p) => {
      if (!['allow', 'allowAndName', 'deny', 'default'].includes(p.behavior)) throw new Error(`Unknown download behavior: ${p.behavior}`)
      host.downloadBehaviors.push(p)
    },
    setChoices: async (c) => { host.choices.push(c) },
    eraseSignins: async () => {},
    agentInput: (id, busy, method) => host.inputs.push([id, busy, method]),
    noteClosedForRoom: (count) => { host.closedForRoom += count },
    dbgOf: (id) => tabs.get(id).dbg,
  })
  return host
}

/** A CDP client over the platform's own WebSocket: commands by promise, events queued. */
function client(url, ms = 2000) {
  return new Promise((resolve, reject) => {
    const sock = new WebSocket(url)
    // An upgrade the gate never finishes fails the test too: no command deadline runs before it.
    const upgrade = setTimeout(() => {
      reject(new Error('the gate never finished the upgrade'))
      sock.close()
    }, ms)
    const pending = new Map()
    const events = []
    const waiters = []
    let id = 0
    sock.onmessage = (m) => {
      const msg = JSON.parse(m.data)
      if (msg.id !== undefined && pending.has(msg.id)) {
        const waiting = pending.get(msg.id)
        pending.delete(msg.id)
        waiting.done(msg)
        return
      }
      events.push(msg)
      for (const w of [...waiters]) w()
    }
    // A command the gate never answers fails the test rather than hanging it.
    const failAll = (why) => {
      for (const [, waiting] of pending) waiting.fail(new Error(why))
      pending.clear()
    }
    sock.onerror = () => {
      clearTimeout(upgrade)
      reject(new Error('connect failed'))
      failAll('the socket failed')
    }
    sock.addEventListener('close', () => {
      clearTimeout(upgrade)
      failAll('the socket closed before a reply')
    })
    sock.addEventListener('open', () => clearTimeout(upgrade))
    sock.onopen = () => resolve({
      raw: sock,
      events,
      send(method, params = {}, sessionId, ms = 2000) {
        id += 1
        const at = id
        const msg = { id: at, method, params }
        if (sessionId) msg.sessionId = sessionId
        return new Promise((done, fail) => {
          const timer = setTimeout(() => {
            pending.delete(at)
            fail(new Error(`no reply to ${method}`))
          }, ms)
          pending.set(at, {
            done: (reply) => { clearTimeout(timer); done(reply) },
            fail: (err) => { clearTimeout(timer); fail(err) },
          })
          sock.send(JSON.stringify(msg))
        })
      },
      /** The first event (already in or still to come) that `match` takes. */
      event(match, ms = 2000) {
        return new Promise((done, fail) => {
          const look = () => {
            const at = events.findIndex(match)
            if (at === -1) return false
            const [hit] = events.splice(at, 1)
            done(hit)
            return true
          }
          if (look()) return
          const timer = setTimeout(() => fail(new Error('no such event')), ms)
          const w = () => {
            if (look()) {
              clearTimeout(timer)
              waiters.splice(waiters.indexOf(w), 1)
            }
          }
          waiters.push(w)
        })
      },
      /** Close and wait for the closing handshake to finish. */
      close() {
        return new Promise((done) => {
          if (sock.readyState === sock.CLOSED) return done()
          sock.addEventListener('close', () => done())
          sock.close()
          return undefined
        })
      },
    })
  })
}

/** Fails a probe the gate never answers, rather than hang the run past every hook. */
function answered(req, name, reject, ms = 2000) {
  const timer = setTimeout(() => {
    // Named first: the destroy's own error then settles nothing.
    reject(new Error(`no answer to ${name}`))
    req.destroy()
  }, ms)
  req.on('close', () => clearTimeout(timer))
}

/** A raw upgrade request: what the gate answers before any WebSocket exists. */
function upgradeStatus(port, pathName, headers = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1',
      port,
      path: pathName,
      headers: {
        Connection: 'Upgrade',
        Upgrade: 'websocket',
        'Sec-WebSocket-Key': crypto.randomBytes(16).toString('base64'),
        'Sec-WebSocket-Version': '13',
        ...headers,
      },
    })
    req.on('upgrade', (res, socket) => {
      socket.destroy()
      resolve(res.statusCode)
    })
    req.on('response', (res) => {
      res.resume()
      resolve(res.statusCode)
    })
    req.on('error', () => resolve('error'))
    answered(req, `the upgrade at ${pathName}`, reject)
    req.end()
  })
}

describe('the browser gate', () => {
  let host
  let gate
  let port
  let url

  beforeEach(async () => {
    host = fakeHost()
    gate = createGate({ host, token: TOKEN, log: { warn() {} } })
    port = await gate.listen()
    url = gate.url(port)
  })

  afterEach(() => gate.close())

  test('listens on loopback, at the token path only', async () => {
    assert.equal(url, `ws://127.0.0.1:${port}/devtools/browser/${TOKEN}`)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`), 101)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN.slice(1)}x`), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}/`), 403)
    assert.equal(await upgradeStatus(port, '/devtools/browser/'), 403)
    assert.equal(await upgradeStatus(port, `/json/version`), 403)
  })

  test('refuses any request that carries an Origin, the right token or not', async () => {
    // Every page in a browser sends one on a WebSocket, so this is what keeps a
    // web page on this Mac from driving the agent's tabs.
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`, { Origin: 'https://example.com' }), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`, { Origin: 'null' }), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`, { Origin: '' }), 403)
  })

  test('refuses a request that names this port under any host but loopback', async () => {
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`, { Host: `localhost:${port}` }), 101)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`, { Host: `rebound.example.com:${port}` }), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`, { Host: '127.0.0.1:1' }), 403)
  })

  test('answers no plain HTTP, so there is no /json listing to read', async () => {
    const status = await new Promise((resolve, reject) => {
      const req = http.get({ host: '127.0.0.1', port, path: `/devtools/browser/${TOKEN}/json/version` }, (res) => {
        res.resume()
        resolve(res.statusCode)
      })
      req.on('error', reject)
      answered(req, 'the plain HTTP request', reject)
    })
    assert.equal(status, 403)
  })

  test('speaks the browser-level methods over the tabs alone', async () => {
    const a = host.add('https://a.example/')
    const c = await client(url)
    const version = await c.send('Browser.getVersion')
    assert.deepEqual(version.result, { protocolVersion: '1.3', product: 'Chrome/140.0.0.0', revision: '', userAgent: 'UA', jsVersion: '14.0' })
    const { result } = await c.send('Target.getTargets')
    assert.deepEqual(result.targetInfos.map((t) => [t.targetId, t.type, t.url, t.attached]), [[a, 'page', 'https://a.example/', false]])
    assert.equal((await c.send('Browser.close')).result && true, true)
    assert.deepEqual((await c.send('Browser.getWindowForTarget', { targetId: a })).result,
      { windowId: 1, bounds: { left: 0, top: 0, width: 1280, height: 800, windowState: 'normal' } })
    assert.equal((await c.send('Target.getTargetInfo')).result.targetInfo.type, 'browser')
    assert.equal((await c.send('Target.createBrowserContext')).error.message, 'Not supported')
    assert.equal((await c.send('Network.enable')).error.code, -32601)
    assert.deepEqual((await c.send('LangAlpha.status')).result,
      { version: 3, pid: 4242, video: false, tabs: [{ targetId: a, url: 'https://a.example/', title: 'tab 1', active: false }] })
    await c.send('LangAlpha.setChoices', { signins: true, revision: 7 })
    assert.deepEqual(host.choices, [{ signins: true, revision: 7 }])
    assert.deepEqual((await c.send('Storage.getCookies')).result, { cookies: [{ name: 'a', value: '1' }] })
    await c.close()
  })

  test("the tab the engine brings to the front is the one the app shows, and a tab names its opener", async () => {
    const a = host.add('https://a.example/')
    const b = host.add('https://b.example/', a)
    host.activateTab(a)
    const c = await client(url)
    const infos = (await c.send('Target.getTargets')).result.targetInfos
    assert.equal(infos.find((i) => i.targetId === b).openerId, a)
    assert.equal('openerId' in infos.find((i) => i.targetId === a), false)
    const { result: { sessionId } } = await c.send('Target.attachToTarget', { targetId: b, flatten: true })
    assert.deepEqual((await c.send('Page.bringToFront', {}, sessionId)).result, {})
    assert.equal(host.tab(b).active, true)
    // Answered by the gate: the tab's own debugger would only focus it where it is parked.
    assert.equal(host.dbgOf(b).sent.some((m) => m.method === 'Page.bringToFront'), false)
    await c.close()
  })

  test('acknowledges screencast frames to the tab no faster than 30 a second', async () => {
    const id = host.add()
    const c = await client(url)
    const { result: { sessionId } } = await c.send('Target.attachToTarget', { targetId: id, flatten: true })
    const dbg = host.dbgOf(id)
    // When each reached the tab: a loaded machine can only make one later.
    const reached = []
    const send = dbg.sendCommand.bind(dbg)
    dbg.sendCommand = (method, ...rest) => {
      if (method === 'Page.screencastFrameAck') reached.push(performance.now())
      return send(method, ...rest)
    }
    // The first goes straight through.
    await c.send('Page.screencastFrameAck', { sessionId: 1 }, sessionId)
    assert.equal(reached.length, 1)
    // The next two are answered at once, so the engine sends their frames on,
    // and reach the tab a frame's time apart.
    assert.deepEqual((await c.send('Page.screencastFrameAck', { sessionId: 2 }, sessionId)).result, {})
    assert.deepEqual((await c.send('Page.screencastFrameAck', { sessionId: 3 }, sessionId)).result, {})
    assert.equal(reached.length, 1)
    const until = Date.now() + 2000
    while (reached.length < 3 && Date.now() < until) await new Promise((resolve) => setTimeout(resolve, 5))
    assert.equal(reached.length, 3)
    // Each is due a frame after the one before it, so the third is two frames
    // after the first however late the second ran; two milliseconds short, for
    // the whole milliseconds timers and Date.now keep.
    assert.ok(reached[2] - reached[0] >= 2 * SCREENCAST_FRAME_MS - 2, `${reached[2] - reached[0]}ms`)
    assert.ok(reached[1] - reached[0] >= SCREENCAST_FRAME_MS - 2, `${reached[1] - reached[0]}ms`)
    await c.close()
  })

  test('hears how many tabs the runtime closed to make room', async () => {
    const c = await client(url)
    await c.send('LangAlpha.noteClosedForRoom', { count: 2 })
    assert.equal(host.closedForRoom, 2)
    assert.equal((await c.send('LangAlpha.noteClosedForRoom', { count: 0 })).error.code, -32602)
    assert.equal(host.closedForRoom, 2)
    await c.close()
  })

  test('never attaches to a target that is not a tab', async () => {
    host.add()
    const c = await client(url)
    for (const targetId of ['browser', 'MAINWINDOW', '', undefined]) {
      const res = await c.send('Target.attachToTarget', { targetId, flatten: true })
      assert.ok(res.error, `attached to ${targetId}`)
    }
    assert.ok((await c.send('Target.closeTarget', { targetId: 'MAINWINDOW' })).error)
    assert.ok((await c.send('Target.activateTarget', { targetId: 'MAINWINDOW' })).error)
    assert.ok((await c.send('Runtime.evaluate', { expression: '1' }, 'NOSUCHSESSION')).error)
    await c.close()
  })

  test('creates a tab, reports it, and routes a session to its debugger', async () => {
    const c = await client(url)
    await c.send('Target.setDiscoverTargets', { discover: true })
    const { result } = await c.send('Target.createTarget', { url: 'https://b.example/' })
    const created = await c.event((e) => e.method === 'Target.targetCreated')
    assert.equal(created.params.targetInfo.targetId, result.targetId)

    const attachP = c.send('Target.attachToTarget', { targetId: result.targetId, flatten: true })
    const attachedEvent = await c.event((e) => e.method === 'Target.attachedToTarget')
    const { result: { sessionId } } = await attachP
    assert.equal(attachedEvent.params.sessionId, sessionId)
    assert.equal(attachedEvent.params.targetInfo.attached, true)

    const dbg = host.dbgOf(result.targetId)
    assert.equal(dbg.attached, true)
    dbg.answer = (method) => ({ echoed: method })
    const reply = await c.send('Page.navigate', { url: 'https://c.example/' }, sessionId)
    assert.deepEqual(reply.result, { echoed: 'Page.navigate' })
    assert.equal(reply.sessionId, sessionId)
    assert.deepEqual(dbg.sent.at(-1), { method: 'Page.navigate', params: { url: 'https://c.example/' }, sessionId: undefined })

    // The tab's own events come back under this connection's session id.
    dbg.emit('message', {}, 'Page.loadEventFired', { timestamp: 1 }, '')
    const loaded = await c.event((e) => e.method === 'Page.loadEventFired')
    assert.equal(loaded.sessionId, sessionId)

    // A child the tab's auto-attach reported is addressable by its own id.
    dbg.emit('message', {}, 'Target.attachedToTarget', { sessionId: 'CHILD1', targetInfo: { type: 'iframe' } }, '')
    await c.event((e) => e.method === 'Target.attachedToTarget' && e.params.sessionId === 'CHILD1')
    await c.send('Runtime.enable', {}, 'CHILD1')
    assert.deepEqual(dbg.sent.at(-1), { method: 'Runtime.enable', params: {}, sessionId: 'CHILD1' })
    dbg.emit('message', {}, 'Runtime.executionContextCreated', { context: {} }, 'CHILD1')
    assert.equal((await c.event((e) => e.method === 'Runtime.executionContextCreated')).sessionId, 'CHILD1')

    // The agent's input is said to the host, so it is not taken for a person's.
    await c.send('Input.dispatchMouseEvent', { type: 'mousePressed', x: 1, y: 1 }, sessionId)
    const sent = 'Input.dispatchMouseEvent'
    assert.deepEqual(host.inputs, [[result.targetId, true, sent], [result.targetId, false, sent]])

    await c.send('Target.closeTarget', { targetId: result.targetId })
    await c.event((e) => e.method === 'Target.detachedFromTarget' && e.params.sessionId === sessionId)
    await c.event((e) => e.method === 'Target.targetDestroyed' && e.params.targetId === result.targetId)
    assert.equal(dbg.attached, false)
    await c.close()
  })

  test("a tab's session cannot reach past its own tab", async () => {
    const a = host.add()
    const c = await client(url)
    const { result: { sessionId } } = await c.send('Target.attachToTarget', { targetId: a, flatten: true })
    const dbg = host.dbgOf(a)
    const before = dbg.sent.length
    for (const [method, params] of [
      ['Target.getTargets', {}],
      ['Target.setDiscoverTargets', { discover: true }],
      ['Target.attachToTarget', { targetId: 'MAINWINDOW', flatten: true }],
      ['Target.createTarget', { url: 'about:blank' }],
      ['Target.getTargetInfo', { targetId: 'MAINWINDOW' }],
      ['Target.exposeDevToolsProtocol', { targetId: 'MAINWINDOW' }],
      ['Browser.close', {}],
      ['Browser.setWindowBounds', { windowId: 1, bounds: {} }],
      ['Storage.getCookies', { browserContextId: 'DEFAULT' }],
      ['Tethering.bind', { port: 9222 }],
    ]) {
      const res = await c.send(method, params, sessionId)
      assert.ok(res.error, `${method} reached the tab's debugger`)
    }
    assert.equal(dbg.sent.length, before, 'a refused command reached the debugger')
    assert.equal((await c.send('Target.setAutoAttach', { autoAttach: true, flatten: true }, sessionId)).error, undefined)
    await c.close()
  })

  test("a tab's session reads and sets cookies, and downloads, in the tabs' own session, never the app's", async () => {
    // Sent to a tab's debugger with no context named, these fall back to the
    // default context, which in Electron is the app's own signed-in session.
    const a = host.add()
    const c = await client(url)
    const { result: { sessionId } } = await c.send('Target.attachToTarget', { targetId: a, flatten: true })
    const dbg = host.dbgOf(a)
    const before = dbg.sent.length
    assert.deepEqual((await c.send('Storage.getCookies', {}, sessionId)).result, { cookies: [{ name: 'a', value: '1' }] })
    assert.deepEqual((await c.send('Storage.setCookies', { cookies: [{ name: 'b', value: '2' }] }, sessionId)).result, {})
    assert.deepEqual((await c.send('Storage.clearCookies', {}, sessionId)).result, {})
    const set = await c.send('Browser.setDownloadBehavior', { behavior: 'allowAndName', downloadPath: '/tmp/dl', eventsEnabled: true }, sessionId)
    assert.deepEqual(set.result, {})
    await c.send('Page.setDownloadBehavior', { behavior: 'deny' }, sessionId)
    assert.equal((await c.send('Storage.getCookies', { browserContextId: 'X' }, sessionId)).error.code, -32602)
    assert.equal((await c.send('Tracing.start', {}, sessionId)).error.code, -32000)
    assert.equal(dbg.sent.length, before, 'a command for the default context reached the debugger')
    assert.deepEqual(host.cookieCalls, [['set', [{ name: 'b', value: '2' }]], ['clear']])
    // A cookie the session refused is reported, as Chrome does, not taken for done.
    const partial = await c.send('Storage.setCookies', { cookies: [{ name: 'c', value: '3' }, { name: 'refused', value: '4' }] }, sessionId)
    assert.equal(partial.error.code, -32602)
    assert.match(partial.error.message, /set 1 of 2/)
    assert.equal((await c.send('Storage.setCookies', { cookies: 'nope' })).error.code, -32602)
    assert.deepEqual(host.downloadBehaviors, [
      { behavior: 'allowAndName', downloadPath: '/tmp/dl' }, { behavior: 'deny', downloadPath: undefined },
    ])
    await c.close()
  })

  test('reports downloads to the connection that asked for events, browser-level as Chrome does', async () => {
    const asked = await client(url)
    const other = await client(url)
    await asked.send('Browser.setDownloadBehavior', { behavior: 'default', eventsEnabled: true })
    assert.equal((await asked.send('Browser.setDownloadBehavior', { behavior: 'sideways' })).error.code, -32602)
    await asked.send('Browser.setDownloadBehavior', { behavior: 'allow', downloadPath: '/tmp/dl', eventsEnabled: true })
    host.emit('download', 'Browser.downloadWillBegin', { guid: 'g1', frameId: '', url: 'https://a.example/f', suggestedFilename: 'f' })
    host.emit('download', 'Browser.downloadProgress', { guid: 'g1', totalBytes: 3, receivedBytes: 3, state: 'completed', filePath: '/tmp/dl/f' })
    const began = await asked.event((m) => m.method === 'Browser.downloadWillBegin')
    assert.equal(began.sessionId, undefined)
    assert.equal(began.params.guid, 'g1')
    const done = await asked.event((m) => m.method === 'Browser.downloadProgress')
    assert.deepEqual([done.params.state, done.params.filePath], ['completed', '/tmp/dl/f'])
    await other.send('Browser.getVersion')
    assert.equal(other.events.some((m) => String(m.method).startsWith('Browser.download')), false, 'a connection that never asked heard a download')
    await asked.close()
    await other.close()
  })

  test('each connection holds its own sessions', async () => {
    const a = host.add()
    const one = await client(url)
    const two = await client(url)
    const { result: { sessionId } } = await one.send('Target.attachToTarget', { targetId: a, flatten: true })
    assert.ok((await two.send('Runtime.enable', {}, sessionId)).error, 'one connection used the other\'s session')
    assert.ok((await two.send('Target.detachFromTarget', { sessionId })).error)
    const { result: second } = await two.send('Target.attachToTarget', { targetId: a, flatten: true })
    assert.notEqual(second.sessionId, sessionId)
    const infos = (await two.send('Target.getTargets')).result.targetInfos
    assert.equal(infos[0].attached, true)

    // The debugger stays while anyone is on the tab, and goes with the last.
    await one.close()
    await new Promise((r) => setTimeout(r, 50))
    assert.equal(host.dbgOf(a).attached, true)
    await two.close()
    await new Promise((r) => setTimeout(r, 50))
    assert.equal(host.dbgOf(a).attached, false)
  })

  test('auto-attach at the browser level attaches every tab, now and new', async () => {
    const a = host.add()
    const c = await client(url)
    await c.send('Target.setAutoAttach', { autoAttach: true, waitForDebuggerOnStart: true, flatten: true })
    const first = await c.event((e) => e.method === 'Target.attachedToTarget')
    assert.equal(first.params.targetInfo.targetId, a)
    assert.equal(first.params.waitingForDebugger, false)
    const b = host.add()
    const second = await c.event((e) => e.method === 'Target.attachedToTarget')
    assert.equal(second.params.targetInfo.targetId, b)

    // Turned off, the sessions it made go; one attached by hand stays.
    const other = await client(url)
    const { result: { sessionId: byHand } } = await c.send('Target.attachToTarget', { targetId: a, flatten: true })
    await c.event((e) => e.method === 'Target.attachedToTarget' && e.params.sessionId === byHand)
    const theirs = (await other.send('Target.attachToTarget', { targetId: a, flatten: true })).result.sessionId
    await c.send('Target.setAutoAttach', { autoAttach: false, flatten: true })
    const gone = new Set([
      (await c.event((e) => e.method === 'Target.detachedFromTarget')).params.sessionId,
      (await c.event((e) => e.method === 'Target.detachedFromTarget')).params.sessionId,
    ])
    assert.deepEqual(gone, new Set([first.params.sessionId, second.params.sessionId]))
    assert.equal((await c.send('Runtime.evaluate', {}, first.params.sessionId)).error.code, -32001)
    assert.equal((await c.send('Runtime.evaluate', {}, byHand)).error, undefined, 'a session attached by hand went with auto-attach')
    assert.equal((await other.send('Runtime.evaluate', {}, theirs)).error, undefined, "another connection's session went")
    await other.close()
    await c.close()
  })

  test('a message too big for one frame arrives whole', async () => {
    const a = host.add()
    const c = await client(url)
    const { result: { sessionId } } = await c.send('Target.attachToTarget', { targetId: a, flatten: true })
    const big = 'x'.repeat(5 * 1024 * 1024 + 7)
    host.dbgOf(a).answer = () => ({ data: big })
    const reply = await c.send('Page.captureScreenshot', {}, sessionId)
    assert.equal(reply.result.data.length, big.length)
    await c.close()
  })
})

/** A client frame, masked as the protocol asks of every client unless `mask` is false. */
function clientFrame(text, { opcode = 0x1, mask = true } = {}) {
  const payload = Buffer.from(text)
  const head = payload.length < 126 ? Buffer.from([0x80 | opcode, payload.length]) : null
  assert.ok(head, 'a test frame is under 126 bytes')
  if (!mask) return Buffer.concat([head, payload])
  head[1] |= 0x80
  const key = crypto.randomBytes(4)
  return Buffer.concat([head, key, payload.map((b, i) => b ^ key[i & 3])])
}

/** Frames off a raw socket: [{ fin, opcode, length, payload }], as they arrive. */
function frames(socket) {
  const out = []
  let buf = Buffer.alloc(0)
  socket.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk])
    for (;;) {
      if (buf.length < 2) return
      let length = buf[1] & 0x7f
      let at = 2
      if (length === 126) { if (buf.length < 4) return; length = buf.readUInt16BE(2); at = 4 }
      else if (length === 127) { if (buf.length < 10) return; length = Number(buf.readBigUInt64BE(2)); at = 10 }
      if (buf.length < at + length) return
      out.push({ fin: Boolean(buf[0] & 0x80), opcode: buf[0] & 0x0f, length, payload: buf.subarray(at, at + length) })
      buf = buf.subarray(at + length)
    }
  })
  return out
}

/**
 * A raw WebSocket to the gate, past the handshake, kept in `sockets` for the
 * test's cleanup. A handshake that closes, fails or never ends fails the test.
 */
async function rawSocket(port, sockets, ms = 2000) {
  const socket = net.connect({ host: '127.0.0.1', port })
  sockets.push(socket)
  socket.on('error', () => {})
  await new Promise((resolve, reject) => {
    let head = ''
    const timer = setTimeout(() => finish(new Error('no handshake')), ms)
    const onData = (d) => {
      head += d.toString('latin1')
      const end = head.indexOf('\r\n\r\n')
      if (end === -1) return
      const rest = Buffer.from(head.slice(end + 4), 'latin1')
      if (rest.length) process.nextTick(() => socket.emit('data', rest))
      finish()
    }
    const onClose = () => finish(new Error('closed during the handshake'))
    function finish(err) {
      clearTimeout(timer)
      socket.removeListener('data', onData)
      socket.removeListener('close', onClose)
      socket.removeListener('error', onClose)
      if (err) reject(err)
      else resolve()
    }
    socket.on('data', onData)
    socket.once('close', onClose)
    socket.once('error', onClose)
    socket.once('connect', () => socket.write([
      `GET /devtools/browser/${TOKEN} HTTP/1.1`, `Host: 127.0.0.1:${port}`, 'Upgrade: websocket', 'Connection: Upgrade',
      `Sec-WebSocket-Key: ${crypto.randomBytes(16).toString('base64')}`, 'Sec-WebSocket-Version: 13', '', '',
    ].join('\r\n')))
  })
  return socket
}

/**
 * A gate on `host`, listening, and raw sockets to it. Cleanup is registered
 * before any of them exists, and destroys the sockets before it waits on the
 * gate, which would otherwise wait out its grace for them.
 */
async function wireGate(t, host) {
  const gate = createGate({ host, token: TOKEN, log: { warn() {} } })
  const sockets = []
  t.after(async () => {
    for (const socket of sockets) socket.destroy()
    await gate.close()
  })
  const port = await gate.listen()
  return { port, rawSocket: () => rawSocket(port, sockets) }
}

const until = async (check) => {
  for (let i = 0; i < 400 && !check(); i += 1) await new Promise((r) => setTimeout(r, 5))
}

describe('on the wire', () => {
  test('a large reply goes out in frames no client refuses for their size', async (t) => {
    const host = fakeHost()
    const a = host.add()
    const wire = await wireGate(t, host)
    const socket = await wire.rawSocket()
    const got = frames(socket)
    socket.write(clientFrame(JSON.stringify({ id: 1, method: 'Target.attachToTarget', params: { targetId: a, flatten: true } })))
    await until(() => got.some((f) => f.payload.includes('"id":1')))
    // Distinct throughout, so a frame repeated or dropped shows in the text, not only its length.
    const data = Array.from({ length: (3 * FRAME_CHUNK) / 4 }, (_, i) => i.toString(36).padStart(4, '0')).join('')
    host.dbgOf(a).answer = () => ({ data })
    const sessionId = JSON.parse(got.find((f) => f.payload.includes('"id":1')).payload).result.sessionId
    got.length = 0
    socket.write(clientFrame(JSON.stringify({ id: 2, method: 'Page.captureScreenshot', sessionId })))
    await until(() => got.at(-1)?.fin)
    assert.ok(got.length > 3, `${got.length} frames`)
    assert.ok(got.every((f) => f.length <= FRAME_CHUNK))
    assert.equal(got[0].opcode, 0x1)
    assert.ok(got.slice(1).every((f) => f.opcode === 0x0), 'the rest are continuations')
    assert.equal(JSON.parse(Buffer.concat(got.map((f) => f.payload))).result.data, data)
  })

  test('a client that does not mask is closed on', async (t) => {
    const wire = await wireGate(t, fakeHost())
    const socket = await wire.rawSocket()
    const got = frames(socket)
    socket.write(clientFrame('{}', { mask: false }))
    await until(() => got.some((f) => f.opcode === 0x8))
    const close = got.find((f) => f.opcode === 0x8)
    assert.ok(close, 'no close frame')
    assert.equal(close.payload.readUInt16BE(0), 1002)
  })
})

/** A video the gate serves: records each serve call. */
function fakeVideo() {
  const video = { calls: [], serve(socket, opts) { video.calls.push({ socket, opts }) } }
  return video
}

/** Waits until `check` holds, polling briefly. */
async function eventually(check, ms = 2000) {
  const end = Date.now() + ms
  while (!check()) {
    if (Date.now() > end) throw new Error('the condition never held')
    await new Promise((r) => setTimeout(r, 5))
  }
}

/** A WebSocket that has opened, with the close code it saw. */
function openSocket(url) {
  return new Promise((resolve, reject) => {
    const sock = new WebSocket(url)
    const seen = { closed: false, code: null }
    sock.addEventListener('close', (e) => { seen.closed = true; seen.code = e.code })
    sock.addEventListener('open', () => resolve({ sock, seen }))
    sock.addEventListener('error', () => reject(new Error('connect failed')))
  })
}

describe('the browser gate video path', () => {
  let host
  let video
  let gate
  let port
  let base

  beforeEach(async () => {
    host = fakeHost()
    video = fakeVideo()
    gate = createGate({ host, token: TOKEN, video, log: { warn() {} } })
    port = await gate.listen()
    base = `ws://127.0.0.1:${port}/devtools/browser/${TOKEN}`
  })

  afterEach(() => gate.close())

  test('LangAlpha.status says the gate serves video when given one', async () => {
    const c = await client(base)
    assert.equal((await c.send('LangAlpha.status')).result.video, true)
    await c.close()
  })

  test('the video path is served at the token with /video, and only there', async () => {
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}/video`), 101)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN.slice(1)}x/video`), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/wrong/video`), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}/video/`), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}/videos`), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser//video`), 403)
  })

  test('the video path refuses any request that carries an Origin', async () => {
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}/video`, { Origin: 'https://example.com' }), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}/video`, { Origin: 'null' }), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}/video`, { Origin: '' }), 403)
    assert.equal(video.calls.length, 0)
  })

  test('the plain DevTools path takes no query', async () => {
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}?kbps=1000`), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}?`), 403)
    assert.equal(await upgradeStatus(port, `/devtools/browser/${TOKEN}`), 101)
  })

  test('without a video the video path is refused and status says so', async () => {
    const bare = createGate({ host, token: TOKEN, log: { warn() {} } })
    const barePort = await bare.listen()
    try {
      assert.equal(await upgradeStatus(barePort, `/devtools/browser/${TOKEN}/video`), 403)
      assert.equal(await upgradeStatus(barePort, `/devtools/browser/${TOKEN}/video?kbps=3000`), 403)
      const c = await client(bare.url(barePort))
      assert.equal((await c.send('LangAlpha.status')).result.video, false)
      await c.close()
    } finally {
      await bare.close()
    }
  })

  test('a served socket reaches the video with the bitrate it asked for, kept to what an encoder takes', async () => {
    const sockets = []
    for (const [query, kbps] of [
      ['', 6000], ['?kbps=2500', 2500], ['?kbps=abc', 6000], ['?kbps=0', 6000], ['?kbps=-5', 6000], ['?kbps=1.5', 6000],
      ['?kbps=100', 500], ['?kbps=99999', 40_000], ['?other=1', 6000],
    ]) {
      const before = video.calls.length
      sockets.push((await openSocket(`${base}/video${query}`)).sock)
      await eventually(() => video.calls.length === before + 1)
      assert.deepEqual(video.calls.at(-1).opts, { kbps }, query)
    }
    for (const s of sockets) s.close()
  })

  test('videoKbps clamps and falls back', () => {
    assert.equal(videoKbps(''), 6000)
    assert.equal(videoKbps('kbps=abc'), 6000)
    assert.equal(videoKbps('kbps=499'), 500)
    assert.equal(videoKbps('kbps=500'), 500)
    assert.equal(videoKbps('kbps=40000'), 40_000)
    assert.equal(videoKbps('kbps=40001'), 40_000)
    assert.equal(videoKbps('kbps=7000'), 7000)
  })

  test('a second video socket closes the first', async () => {
    const first = await openSocket(`${base}/video`)
    await eventually(() => video.calls.length === 1)
    const second = await openSocket(`${base}/video`)
    await eventually(() => first.seen.closed)
    assert.equal(first.seen.code, 1000)
    assert.equal(second.seen.closed, false)
    assert.equal(video.calls.length, 2)
    second.sock.close()
  })

  test('closing the gate closes an open video socket', async () => {
    const one = await openSocket(`${base}/video`)
    await eventually(() => video.calls.length === 1)
    await gate.close()
    await eventually(() => one.seen.closed)
    assert.equal(one.seen.code, 1001)
  })
})

describe('which session commands reach a tab', () => {
  const own = { ownTargetId: 'T1', isChild: (id) => id === 'C1' }
  test('the page domains and its own children pass; the browser-wide ones do not', () => {
    for (const method of ['Page.navigate', 'Runtime.evaluate', 'Input.dispatchMouseEvent', 'Network.getAllCookies', 'Target.setAutoAttach', 'Browser.getVersion']) {
      assert.equal(sessionAllows(method, {}, own), true, method)
    }
    assert.equal(sessionAllows('Target.getTargetInfo', {}, own), true)
    assert.equal(sessionAllows('Target.getTargetInfo', { targetId: 'T1' }, own), true)
    assert.equal(sessionAllows('Target.getTargetInfo', { targetId: 'T2' }, own), false)
    assert.equal(sessionAllows('Target.detachFromTarget', { sessionId: 'C1' }, own), true)
    assert.equal(sessionAllows('Target.detachFromTarget', { sessionId: 'C2' }, own), false)
    assert.equal(sessionAllows('Storage.getUsageAndQuota', { origin: 'https://a.example' }, own), true)
    // Sent to a tab's debugger these fall back to the default browser context,
    // which is the app's own session; the gate answers them over the tabs'.
    for (const method of ['Storage.getCookies', 'Storage.setCookies', 'Storage.clearCookies', 'Browser.setDownloadBehavior', 'Page.setDownloadBehavior']) {
      assert.equal(sessionAllows(method, {}, own), false, method)
    }
    for (const method of [
      'Target.attachToBrowserTarget', 'Target.sendMessageToTarget', 'Target.autoAttachRelated', 'Browser.crash', 'Browser.grantPermissions',
      'Tethering.bind', 'Tracing.start', 'Tracing.end',
    ]) {
      assert.equal(sessionAllows(method, {}, own), false, method)
    }
    assert.equal(sessionAllows('Storage.clearDataForOrigin', { origin: 'x', storageTypes: 'all', browserContextId: 'X' }, own), false)
  })
})
