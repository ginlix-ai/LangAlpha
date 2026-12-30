'use strict'

// The tab the app shows as H.264 for the runtime (browserHost/video.js): which
// tab is captured at what size, what is sent and what is dropped, and what the
// encoder window's session lets through. Run against fakes of the host, the
// encoder page, the socket and Electron.

const { test, describe, after, mock } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const { EventEmitter } = require('node:events')

const { cleanup } = require('./helpers')
const { createVideo, captureSize, encoderWindow, PORT_CHANNEL, MAX_MACROBLOCKS } = require('../src/browserHost/video.js')

after(cleanup)

// Every socket a test made: closed at the end, so no watch leaves a timer holding the run open.
const sockets = []
after(() => { for (const s of sockets) s.emit('close') })

const quiet = { log() {}, warn() {} }
const tick = () => new Promise((resolve) => setImmediate(resolve))

/** A tab as the host hands it out, on a window of a 2x display. */
function fakeTab(id) {
  const parent = new EventEmitter()
  parent.getBounds = () => ({ x: 0, y: 0, width: 1400, height: 900 })
  parent.isDestroyed = () => false
  const wc = { mainFrame: { processId: 7, routingId: Number(id.slice(1)) }, invalidated: 0, invalidate() { this.invalidated += 1 } }
  return { id, view: new EventEmitter(), wc, parent }
}

function fakeHost() {
  const host = new EventEmitter()
  const tabs = { T1: fakeTab('T1'), T2: fakeTab('T2') }
  const sizes = { T1: { width: 1280, height: 800 }, T2: { width: 1000, height: 500 } }
  let front = tabs.T1
  Object.assign(host, {
    tabs,
    sizes,
    active: () => front,
    viewSize: (id) => sizes[id] || null,
    show(id) {
      front = id ? tabs[id] : null
      host.emit('active')
    },
  })
  return host
}

function fakeScreen(scaleFactor = 2) {
  const screen = new EventEmitter()
  screen.getDisplayMatching = () => ({ scaleFactor })
  screen.getPrimaryDisplay = () => ({ scaleFactor: 1 })
  return screen
}

function fakeSocket() {
  const socket = new EventEmitter()
  sockets.push(socket)
  Object.assign(socket, {
    OPEN: 1,
    readyState: 1,
    bufferedAmount: 0,
    sent: [],
    closed: [],
    send(data, opts) { socket.sent.push({ data, opts }) },
    close(code, reason) {
      socket.closed.push(code)
      socket.closeReason = reason
      socket.readyState = 3
      socket.emit('close')
    },
    texts: () => socket.sent.filter((s) => !s.opts).map((s) => JSON.parse(s.data)),
    binaries: () => socket.sent.filter((s) => s.opts?.binary).map((s) => s.data),
    say: (message, binary = false) => socket.emit('message', Buffer.from(typeof message === 'string' ? message : JSON.stringify(message)), binary),
  })
  return socket
}

/** The encoder window as video.js sees it: what it is told, and the page's replies played by the test. */
function fakeEncoders() {
  const made = []
  const makeEncoder = ({ onMessage }) => {
    const enc = {
      posts: [],
      grants: [],
      destroyed: false,
      say: onMessage,
      post: (m) => enc.posts.push(m),
      grant: (f) => enc.grants.push(f),
      destroy: () => { enc.destroyed = true },
      ofType: (type) => enc.posts.filter((p) => p.type === type),
    }
    made.push(enc)
    return enc
  }
  return { made, makeEncoder }
}

function setup({ scale = 2, resizeMs = 1_000_000 } = {}) {
  const host = fakeHost()
  const screen = fakeScreen(scale)
  const { made, makeEncoder } = fakeEncoders()
  const video = createVideo({ host, electron: { screen }, log: quiet, makeEncoder, resizeMs })
  const socket = fakeSocket()
  video.serve(socket, { kbps: 4000 })
  const enc = made[0]
  /** Serve, and the page answers the first capture. */
  const captured = (id = 1) => enc.say({ type: 'captured', id })
  return { host, screen, video, socket, enc, made, captured }
}

describe('the video of the shown tab', () => {
  test('a socket gets the front tab and a capture at the view\'s pixels, at the asked bitrate', () => {
    const { socket, enc, host } = setup()
    assert.deepEqual(socket.texts(), [{ type: 'front', targetId: 'T1' }])
    assert.deepEqual(enc.posts, [{ type: 'capture', id: 1, width: 2560, height: 1600, fps: 30, kbps: 4000 }])
    assert.deepEqual(enc.grants, [host.tabs.T1.wc.mainFrame])
  })

  test('a capture that is granted takes the grant back and wakes a page at rest', () => {
    const { enc, host, captured } = setup()
    captured()
    assert.deepEqual(enc.grants, [host.tabs.T1.wc.mainFrame, null])
    assert.equal(host.tabs.T1.wc.invalidated, 1)
  })

  test('a reply for any other capture than the one asked for is dropped', () => {
    const { enc, host, socket } = setup()
    enc.say({ type: 'captured', id: 99 })
    assert.equal(host.tabs.T1.wc.invalidated, 0)
    assert.deepEqual(enc.grants, [host.tabs.T1.wc.mainFrame])
    enc.say(null)
    enc.say('captured')
    assert.equal(socket.sent.length, 1)
  })

  test('the encoding\'s format goes out as a video message with the page\'s size now', () => {
    const { enc, socket, captured, host } = setup()
    captured()
    host.sizes.T1 = { width: 1200, height: 700 }
    enc.say({ type: 'format', id: 1, codec: 'avc1.640033', width: 2560, height: 1600 })
    assert.deepEqual(socket.texts().at(-1), {
      type: 'video', codec: 'avc1.640033', width: 2560, height: 1600, pageWidth: 1200, pageHeight: 700,
    })
  })

  test('a unit goes out as a binary message; a unit or format of a stale id does not', () => {
    const { enc, socket, captured } = setup()
    captured()
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1, 2, 3]) })
    assert.equal(socket.binaries().length, 1)
    assert.deepEqual([...socket.binaries()[0]], [1, 2, 3])
    assert.deepEqual(socket.sent.at(-1).opts, { binary: true })
    const before = socket.sent.length
    enc.say({ type: 'unit', id: 2, key: true, data: new Uint8Array([9]) })
    enc.say({ type: 'format', id: 2, codec: 'x', width: 2, height: 2 })
    enc.say({ type: 'unit', id: 1, key: true })
    assert.equal(socket.sent.length, before)
  })

  test('nothing is sent before the first capture has answered', () => {
    const { enc, socket } = setup()
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    enc.say({ type: 'format', id: 1, codec: 'x', width: 2, height: 2 })
    assert.equal(socket.binaries().length, 0)
    assert.equal(socket.texts().length, 1)
  })

  test('a paint from the page of the running capture invalidates the tab', () => {
    const { enc, host, captured } = setup()
    captured()
    enc.say({ type: 'paint', id: 1 })
    enc.say({ type: 'paint', id: 5 })
    assert.equal(host.tabs.T1.wc.invalidated, 2)
  })

  test('a tab that closed before the encoder answered is not asked to paint', () => {
    const { enc, host, captured } = setup()
    host.tabs.T1.wc.isDestroyed = () => true
    host.tabs.T1.wc.invalidate = () => { throw new Error('Object has been destroyed') }
    captured()
    enc.say({ type: 'paint', id: 1 })
  })

  test('a keyframe asked for on the socket is asked of the encoder; anything else is ignored', () => {
    const { enc, socket, captured } = setup()
    captured()
    socket.say({ type: 'keyframe' })
    assert.equal(enc.ofType('keyframe').length, 1)
    socket.say({ type: 'keyframe' }, true)
    socket.say('not json')
    socket.say({ type: 'other' })
    socket.say('null')
    assert.equal(enc.ofType('keyframe').length, 1)
  })

  test('a view that resizes has its capture resized in place, not captured again', () => {
    const { enc, host, captured } = setup()
    captured()
    host.sizes.T1 = { width: 1000, height: 600 }
    host.tabs.T1.view.emit('bounds-changed')
    assert.equal(enc.ofType('capture').length, 1)
    assert.deepEqual(enc.ofType('resize'), [{ type: 'resize', id: 1, width: 2000, height: 1200 }])
  })

  test('a size changed again within the hold is followed once it passes', (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const { enc, host, captured } = setup({ resizeMs: 100 })
    captured()
    const view = host.tabs.T1.view
    host.sizes.T1 = { width: 1000, height: 600 }
    view.emit('bounds-changed')
    host.sizes.T1 = { width: 900, height: 500 }
    view.emit('bounds-changed')
    assert.equal(enc.ofType('resize').length, 1)
    t.mock.timers.tick(100)
    assert.deepEqual(enc.ofType('resize').at(-1), { type: 'resize', id: 1, width: 1800, height: 1000 })
    assert.equal(enc.ofType('resize').length, 2)
  })

  test('a window that moves to a display of another density is captured at that density', () => {
    const host = fakeHost()
    const screen = fakeScreen(2)
    const { made, makeEncoder } = fakeEncoders()
    createVideo({ host, electron: { screen }, log: quiet, makeEncoder, resizeMs: 1_000_000 }).serve(fakeSocket(), { kbps: 1000 })
    made[0].say({ type: 'captured', id: 1 })
    screen.getDisplayMatching = () => ({ scaleFactor: 1 })
    host.tabs.T1.parent.emit('moved')
    assert.deepEqual(made[0].ofType('resize'), [{ type: 'resize', id: 1, width: 1280, height: 800 }])
  })

  test('another tab in front is announced at once and captured once the one in flight has answered', () => {
    const { enc, socket, host, captured } = setup()
    host.show('T2')
    assert.deepEqual(socket.texts().at(-1), { type: 'front', targetId: 'T2' })
    assert.equal(enc.ofType('capture').length, 1, 'one capture asked at a time')
    captured(1)
    const captures = enc.ofType('capture')
    assert.equal(captures.length, 2)
    assert.deepEqual(captures[1], { type: 'capture', id: 2, width: 2000, height: 1000, fps: 30, kbps: 4000 })
    assert.equal(enc.grants.at(-1), host.tabs.T2.wc.mainFrame)
    assert.equal(enc.ofType('resize').length, 0)
  })

  test('another tab in front after a capture is running gets a new capture with a new id', () => {
    const { enc, socket, host, captured } = setup()
    captured()
    host.show('T2')
    assert.deepEqual(socket.texts().at(-1), { type: 'front', targetId: 'T2' })
    assert.equal(enc.ofType('capture').at(-1).id, 2)
    // The old capture goes on until the new one has answered, and is dropped after.
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    assert.equal(socket.binaries().length, 1)
    enc.say({ type: 'captured', id: 2 })
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    assert.equal(socket.binaries().length, 1)
    enc.say({ type: 'format', id: 2, codec: 'c', width: 2000, height: 1000 })
    assert.deepEqual(socket.texts().slice(-2), [
      { type: 'front', targetId: 'T2' },
      { type: 'video', codec: 'c', width: 2000, height: 1000, pageWidth: 1000, pageHeight: 500 },
    ])
  })

  test('no tab in front is announced, and the capture stopped', () => {
    const { enc, socket, host, captured } = setup()
    captured()
    host.show(null)
    assert.deepEqual(socket.texts().at(-1), { type: 'front', targetId: null })
    assert.equal(enc.ofType('stop').length, 1)
    host.show(null)
    assert.equal(enc.ofType('stop').length, 1, 'nothing running to stop')
  })

  test('a tab with no size is none in front', () => {
    const host = fakeHost()
    host.sizes.T1 = { width: 0, height: 0 }
    const { made, makeEncoder } = fakeEncoders()
    const socket = fakeSocket()
    createVideo({ host, electron: { screen: fakeScreen() }, log: quiet, makeEncoder }).serve(socket, { kbps: 1 })
    assert.equal(made[0].ofType('capture').length, 0)
    assert.equal(socket.texts().length, 0)
  })

  test('a page that cannot capture or encode ends it: unavailable, a close and the encoder gone', () => {
    for (const reason of ['unsupported', 'encoder', 'gone', 'load']) {
      const { enc, socket, host } = setup()
      enc.say({ type: 'broken', reason })
      assert.deepEqual(socket.texts().at(-1), { type: 'unavailable' }, reason)
      assert.deepEqual(socket.closed, [1000], reason)
      assert.equal(enc.destroyed, true, reason)
      assert.equal(host.listenerCount('active'), 0, reason)
    }
  })

  test('a failed capture is asked for again after a moment', (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const { enc, socket } = setup()
    enc.say({ type: 'failed', id: 1, reason: 'denied' })
    assert.deepEqual(enc.grants.at(-1), null)
    assert.equal(enc.ofType('capture').length, 1)
    t.mock.timers.tick(249)
    assert.equal(enc.ofType('capture').length, 1)
    t.mock.timers.tick(1)
    assert.equal(enc.ofType('capture').length, 2)
    assert.equal(enc.ofType('capture')[1].id, 2)
    assert.equal(socket.closed.length, 0)
  })

  test('three failures in a row end it, and an encoding that starts clears the count', (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const { enc, socket } = setup()
    enc.say({ type: 'failed', id: 1, reason: 'denied' })
    t.mock.timers.tick(250)
    enc.say({ type: 'failed', id: 2, reason: 'denied' })
    t.mock.timers.tick(250)
    assert.equal(socket.closed.length, 0)
    // The third asked for starts and its format arrives: the count starts over.
    enc.say({ type: 'captured', id: 3 })
    enc.say({ type: 'format', id: 3, codec: 'c', width: 2, height: 2 })
    enc.say({ type: 'failed', id: 3, reason: 'denied' })
    t.mock.timers.tick(250)
    enc.say({ type: 'failed', id: 4, reason: 'denied' })
    t.mock.timers.tick(250)
    assert.equal(socket.closed.length, 0)
    enc.say({ type: 'failed', id: 5, reason: 'timeout' })
    assert.deepEqual(socket.texts().at(-1), { type: 'unavailable' })
    assert.deepEqual(socket.closed, [1000])
    assert.equal(enc.destroyed, true)
  })

  test('a failure of an id nothing asked for is ignored', () => {
    const { enc, socket } = setup()
    enc.say({ type: 'failed', id: 42, reason: 'denied' })
    assert.equal(socket.closed.length, 0)
    assert.equal(enc.ofType('capture').length, 1)
  })

  test('a track that ended is captured again after a moment', (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const { enc, captured } = setup()
    captured()
    enc.say({ type: 'ended', id: 7 })
    t.mock.timers.tick(250)
    assert.equal(enc.ofType('capture').length, 1)
    enc.say({ type: 'ended', id: 1 })
    t.mock.timers.tick(250)
    assert.equal(enc.ofType('capture').length, 2)
  })

  test('a socket that closes ends the watch: the encoder is gone and nothing is heard any more', () => {
    const { enc, socket, host, screen } = setup()
    enc.say({ type: 'captured', id: 1 })
    assert.equal(host.listenerCount('active'), 1)
    assert.equal(host.tabs.T1.view.listenerCount('bounds-changed'), 1)
    assert.equal(host.tabs.T1.parent.listenerCount('moved'), 1)
    assert.equal(screen.listenerCount('display-metrics-changed'), 1)
    socket.emit('close')
    assert.equal(enc.destroyed, true)
    assert.equal(host.listenerCount('active'), 0)
    assert.equal(host.tabs.T1.view.listenerCount('bounds-changed'), 0)
    assert.equal(host.tabs.T1.parent.listenerCount('moved'), 0)
    assert.equal(screen.listenerCount('display-metrics-changed'), 0)
    // A late reply from the page is not acted on.
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    assert.equal(socket.binaries().length, 0)
  })

  test('stop() closes the socket and ends the watch', () => {
    const { enc, video, host, socket } = setup()
    video.stop()
    assert.deepEqual(socket.closed, [1001])
    assert.equal(enc.destroyed, true)
    assert.equal(host.listenerCount('active'), 0)
    video.stop()
    assert.deepEqual(socket.closed, [1001])
  })

  test('a runtime that falls behind skips deltas, asks once for a keyframe, and is sent the next key unit', () => {
    const { enc, socket, captured } = setup()
    captured()
    enc.say({ type: 'format', id: 1, codec: 'c', width: 2, height: 2 })
    const unit = (key) => enc.say({ type: 'unit', id: 1, key, data: new Uint8Array([key ? 1 : 0]) })
    unit(true)
    assert.equal(socket.binaries().length, 1)
    socket.bufferedAmount = 4 * 1024 * 1024 + 1
    unit(true)
    unit(false)
    assert.equal(socket.binaries().length, 1, 'nothing sent while behind, a key unit included')
    assert.equal(enc.ofType('keyframe').length, 0)
    socket.bufferedAmount = 0
    unit(false)
    assert.equal(socket.binaries().length, 1, 'a delta is skipped once it has read up')
    assert.equal(enc.ofType('keyframe').length, 1)
    unit(false)
    assert.equal(enc.ofType('keyframe').length, 1, 'asked once')
    assert.equal(socket.binaries().length, 1)
    unit(true)
    assert.equal(socket.binaries().length, 2)
    assert.deepEqual([...socket.binaries()[1]], [1])
    unit(false)
    assert.equal(socket.binaries().length, 3, 'deltas flow again')
  })

  test('a socket that reads up while the page paints nothing asks for a keyframe on its own', (t) => {
    t.mock.timers.enable({ apis: ['setInterval'] })
    const { enc, socket, captured } = setup()
    captured()
    enc.say({ type: 'format', id: 1, codec: 'c', width: 2, height: 2 })
    socket.bufferedAmount = 4 * 1024 * 1024 + 1
    enc.say({ type: 'unit', id: 1, key: false, data: new Uint8Array([0]) })
    t.mock.timers.tick(100)
    assert.equal(enc.ofType('keyframe').length, 0, 'asked while still behind')
    socket.bufferedAmount = 0
    t.mock.timers.tick(100)
    assert.equal(enc.ofType('keyframe').length, 1, 'the last update dropped stays lost on a page at rest')
    t.mock.timers.tick(1000)
    assert.equal(enc.ofType('keyframe').length, 1, 'asked again')
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    assert.deepEqual([...socket.binaries().at(-1)], [1])
  })

  test('a page resized within a capture of the same size is announced again with a keyframe', (t) => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const { enc, host, socket, captured } = setup({ resizeMs: 10 })
    captured()
    host.sizes.T1 = { width: 2560, height: 1600 }
    host.tabs.T1.view.emit('bounds-changed')
    t.mock.timers.tick(10)
    enc.say({ type: 'format', id: 1, codec: 'c', width: 3870, height: 2418 })
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    // Both capped to one capture size at 2x.
    host.sizes.T1 = { width: 2880, height: 1800 }
    host.tabs.T1.view.emit('bounds-changed')
    assert.equal(enc.ofType('resize').length, 1, 'the capture was resized to the size it has')
    assert.deepEqual(socket.texts().at(-1), {
      type: 'video', codec: 'c', width: 3870, height: 2418, pageWidth: 2880, pageHeight: 1800,
    })
    assert.equal(enc.ofType('keyframe').length, 1)
    enc.say({ type: 'unit', id: 1, key: false, data: new Uint8Array([0]) })
    assert.equal(socket.binaries().length, 1, 'a delta went out before the keyframe of the new announcement')
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    assert.equal(socket.binaries().length, 2)
  })

  test('nothing is sent on a socket that is no longer open', () => {
    const { enc, socket, captured } = setup()
    captured()
    socket.readyState = 2
    enc.say({ type: 'unit', id: 1, key: true, data: new Uint8Array([1]) })
    enc.say({ type: 'format', id: 1, codec: 'c', width: 2, height: 2 })
    assert.equal(socket.binaries().length, 0)
    assert.equal(socket.texts().length, 1)
  })

  test('a second serve closes the first socket and ends its watch', () => {
    const host = fakeHost()
    const { made, makeEncoder } = fakeEncoders()
    const video = createVideo({ host, electron: { screen: fakeScreen() }, log: quiet, makeEncoder })
    const first = fakeSocket()
    const second = fakeSocket()
    video.serve(first, { kbps: 1000 })
    video.serve(second, { kbps: 2000 })
    assert.deepEqual(first.closed, [1000])
    assert.equal(first.closeReason, 'replaced')
    assert.deepEqual(second.closed, [])
    assert.equal(made.length, 2)
    assert.equal(made[0].destroyed, true)
    assert.equal(made[1].destroyed, false)
    assert.equal(host.listenerCount('active'), 1)
    assert.equal(made[1].ofType('capture')[0].kbps, 2000)
    // The first socket's close heard late does not end the second's watch.
    first.emit('close')
    assert.equal(made[1].destroyed, false)
    assert.equal(host.listenerCount('active'), 1)
  })
})

describe('captureSize', () => {
  const blocks = ({ width, height }) => Math.ceil(width / 16) * Math.ceil(height / 16)

  test('a view is captured at its own pixels', () => {
    assert.deepEqual(captureSize({ width: 1280, height: 800 }, 2), { width: 2560, height: 1600 })
    assert.deepEqual(captureSize({ width: 1280, height: 800 }, 1), { width: 1280, height: 800 })
  })

  test('an odd size is made even', () => {
    assert.deepEqual(captureSize({ width: 101, height: 51 }, 1), { width: 100, height: 50 })
    assert.deepEqual(captureSize({ width: 333, height: 201 }, 1), { width: 332, height: 200 })
  })

  test('a view of nothing is a picture of two pixels', () => {
    assert.deepEqual(captureSize({ width: 0, height: 0 }, 2), { width: 2, height: 2 })
  })

  test('a size that fits level 5.1 exactly is left alone', () => {
    assert.deepEqual(captureSize({ width: 2560, height: 1440 }, 2), { width: 4096, height: 2304 })
    assert.equal(blocks({ width: 4096, height: 2304 }), MAX_MACROBLOCKS)
  })

  test('a size past the macroblock limit is scaled down, keeping the aspect ratio', () => {
    const size = captureSize({ width: 2560, height: 1600 }, 2)
    assert.ok(size.width < 5120 && size.height < 3200)
    assert.equal(size.width % 2, 0)
    assert.equal(size.height % 2, 0)
    assert.ok(Math.abs(size.width / size.height - 1.6) < 0.01, `${size.width}x${size.height}`)
  })

  test('a size past the macroblock limit is scaled down to within it', () => {
    for (const [page, scale] of [[{ width: 2560, height: 1600 }, 2], [{ width: 3000, height: 2000 }, 2], [{ width: 3456, height: 2234 }, 2]]) {
      const size = captureSize(page, scale)
      assert.ok(blocks(size) <= MAX_MACROBLOCKS, `${page.width}x${page.height} at ${scale} gives ${size.width}x${size.height}: ${blocks(size)} macroblocks`)
    }
  })
})

/** Electron as encoderWindow uses it: a session that records its handlers, a window, a message channel. */
function fakeElectron() {
  const made = { windows: [], channels: [], loadFails: false }
  const ses = {
    permissionRequest: null,
    permissionCheck: null,
    displayMedia: undefined,
    setPermissionRequestHandler(h) { ses.permissionRequest = h },
    setPermissionCheckHandler(h) { ses.permissionCheck = h },
    setDisplayMediaRequestHandler(h) { ses.displayMedia = h },
  }
  class BrowserWindow {
    constructor(options) {
      this.options = options
      this.destroyed = false
      const handlers = {}
      this.handlers = handlers
      this.posted = []
      this.webContents = {
        mainFrame: { processId: 3, routingId: 5 },
        once: (event, fn) => { handlers[event] = fn },
        on: (event, fn) => { handlers[event] = fn },
        postMessage: (...args) => this.posted.push(args),
      }
      this.loaded = []
      made.windows.push(this)
    }

    loadFile(file) {
      this.loaded.push(file)
      return made.loadFails ? Promise.reject(new Error('no file')) : Promise.resolve()
    }

    isDestroyed() { return this.destroyed }
    destroy() { this.destroyed = true }
  }
  class MessageChannelMain {
    constructor() {
      const port = () => ({
        handlers: {}, started: false, closed: false, posted: [],
        on(event, fn) { this.handlers[event] = fn },
        start() { this.started = true },
        postMessage(m) { this.posted.push(m) },
        close() { this.closed = true },
      })
      this.port1 = port()
      this.port2 = port()
      made.channels.push(this)
    }
  }
  return { made, ses, electron: { session: { fromPartition: (name) => { made.partition = name; return ses } }, BrowserWindow, MessageChannelMain } }
}

describe('the encoder window', () => {
  function make() {
    const fake = fakeElectron()
    const messages = []
    const encoder = encoderWindow({ electron: fake.electron, onMessage: (m) => messages.push(m) })
    return { ...fake, encoder, messages, win: fake.made.windows[0], channel: fake.made.channels[0] }
  }
  const frame = () => ({ destroyed: false, isDestroyed() { return this.destroyed } })
  const ask = (ses, request) => new Promise((resolve) => ses.displayMedia(request, resolve))
  const own = { processId: 3, routingId: 5 }

  test('a hidden window of its own on a session of its own, loaded with the encoder page', () => {
    const { win, made } = make()
    assert.equal(win.options.show, false)
    assert.equal(win.options.webPreferences.sandbox, true)
    assert.equal(win.options.webPreferences.contextIsolation, true)
    assert.equal(win.options.webPreferences.nodeIntegration, false)
    assert.equal(win.options.webPreferences.backgroundThrottling, false)
    assert.equal(win.options.webPreferences.preload, path.join(__dirname, '..', 'src', 'browserHost', 'encoderPreload.js'))
    assert.match(made.partition, /^langalpha-browser-video$/)
    assert.deepEqual(win.loaded, [path.join(__dirname, '..', 'src', 'browserHost', 'encoder.html')])
  })

  test('the display-media request of its own page gets the granted frame, once', async () => {
    const { ses, encoder } = make()
    const granted = frame()
    encoder.grant(granted)
    assert.deepEqual(await ask(ses, { frame: { ...own } }), { video: granted })
    assert.deepEqual(await ask(ses, { frame: { ...own } }), {}, 'a grant answers one request')
  })

  test('a request of any other frame, or with nothing granted, gets nothing', async () => {
    const { ses, encoder } = make()
    assert.deepEqual(await ask(ses, { frame: { ...own } }), {})
    for (const request of [
      { frame: { processId: 3, routingId: 6 } },
      { frame: { processId: 4, routingId: 5 } },
      { frame: null },
      {},
    ]) {
      encoder.grant(frame())
      assert.deepEqual(await ask(ses, request), {}, JSON.stringify(request))
    }
    // A refused request does not leave the grant for the next one.
    encoder.grant(frame())
    await ask(ses, { frame: { processId: 9, routingId: 9 } })
    assert.deepEqual(await ask(ses, { frame: { ...own } }), {})
  })

  test('a frame that is gone, or a grant taken back, gets nothing', async () => {
    const { ses, encoder } = make()
    const gone = frame()
    gone.destroyed = true
    encoder.grant(gone)
    assert.deepEqual(await ask(ses, { frame: { ...own } }), {})
    encoder.grant(frame())
    encoder.grant(null)
    assert.deepEqual(await ask(ses, { frame: { ...own } }), {})
  })

  test('the window destroyed answers no request', async () => {
    const { ses, encoder, win } = make()
    encoder.grant(frame())
    win.destroyed = true
    assert.deepEqual(await ask(ses, { frame: { ...own } }), {})
  })

  test('a capture of video only is allowed to the window\'s own page, main frame', () => {
    const { ses, win } = make()
    const decide = (wc, permission, details) => new Promise((resolve) => ses.permissionRequest(wc, permission, resolve, details))
    return Promise.all([
      decide(win.webContents, 'display-capture', { isMainFrame: true, mediaTypes: ['video'] }),
      decide(win.webContents, 'display-capture', { isMainFrame: true, mediaTypes: [] }),
      decide(win.webContents, 'display-capture', { isMainFrame: true }),
      decide(win.webContents, 'display-capture', { isMainFrame: true, mediaTypes: ['audio'] }),
      decide(win.webContents, 'display-capture', { isMainFrame: true, mediaTypes: ['video', 'audio'] }),
      decide(win.webContents, 'display-capture', { isMainFrame: false, mediaTypes: ['video'] }),
      decide(win.webContents, 'display-capture', undefined),
      decide(win.webContents, 'geolocation', { isMainFrame: true }),
      decide(win.webContents, 'notifications', { isMainFrame: true, mediaTypes: ['video'] }),
      decide(win.webContents, 'clipboard-read', { isMainFrame: true }),
      decide({}, 'display-capture', { isMainFrame: true, mediaTypes: ['video'] }),
      decide(win.webContents, 'media', { isMainFrame: true, mediaTypes: ['video'] }),
    ]).then((answers) => {
      assert.deepEqual(answers, [true, true, true, false, false, false, false, false, false, false, false, false])
    })
  })

  test('a permission check is always refused', () => {
    const { ses } = make()
    assert.equal(ses.permissionCheck({}, 'media'), false)
    assert.equal(ses.permissionCheck(), false)
  })

  test('the port goes to the page once it has loaded, and its messages reach the caller', () => {
    const { win, channel, messages, encoder } = make()
    assert.equal(channel.port1.started, true)
    assert.equal(win.posted.length, 0)
    win.handlers['did-finish-load']()
    assert.deepEqual(win.posted, [[PORT_CHANNEL, null, [channel.port2]]])
    channel.port1.handlers.message({ data: { type: 'captured', id: 1 } })
    assert.deepEqual(messages, [{ type: 'captured', id: 1 }])
    encoder.post({ type: 'stop' })
    assert.deepEqual(channel.port1.posted, [{ type: 'stop' }])
  })

  test('a renderer that is gone, or a page that will not load, breaks the encoder for the caller', async () => {
    const { win, messages } = make()
    win.handlers['render-process-gone']()
    assert.deepEqual(messages, [{ type: 'broken', reason: 'gone' }])
    const fake = fakeElectron()
    fake.made.loadFails = true
    const heard = []
    encoderWindow({ electron: fake.electron, onMessage: (m) => heard.push(m) })
    await tick()
    assert.deepEqual(heard, [{ type: 'broken', reason: 'load' }])
  })

  test('destroy clears the handler, closes the port and destroys the window', async () => {
    const { ses, encoder, win, channel } = make()
    encoder.grant(frame())
    encoder.destroy()
    assert.equal(ses.displayMedia, null)
    assert.equal(channel.port1.closed, true)
    assert.equal(win.destroyed, true)
    encoder.destroy()
  })
})

describe('the encoder\'s session', () => {
  test('ownsSession is true only for a session an encoder window made', () => {
    const fake = fakeElectron()
    const host = fakeHost()
    const video = createVideo({ host, electron: { ...fake.electron, screen: fakeScreen() }, log: quiet })
    assert.equal(video.ownsSession(fake.ses), false, 'before any encoder was made')
    const socket = fakeSocket()
    video.serve(socket, { kbps: 1000 })
    assert.equal(video.ownsSession(fake.ses), true)
    assert.equal(video.ownsSession({}), false)
    assert.equal(video.ownsSession(null), false)
    assert.equal(video.ownsSession(undefined), false)
    socket.emit('close')
  })

  test('the port channel is the one the encoder\'s preload listens on', () => {
    const preload = fs.readFileSync(path.join(__dirname, '..', 'src', 'browserHost', 'encoderPreload.js'), 'utf8')
    const channels = [...preload.matchAll(/ipcRenderer\.(?:once|on)\(\s*'([^']+)'/g)].map((m) => m[1])
    assert.deepEqual(channels, [PORT_CHANNEL])
  })
})
