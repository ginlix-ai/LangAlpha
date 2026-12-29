'use strict'

const path = require('node:path')
const electron = require('electron')

const { alive } = require('../sender')

// The tab the app shows, as H.264, for the computer's runtime to send its
// viewers on other devices (the person on this Mac sees the tab natively).
//
// Chromium captures the tab itself: the encoder window's page asks for display
// media, which only its own session answers, with the tab's main frame, and
// encodes the frames with WebCodecs on the hardware encoder. It costs a tenth
// of a core where the JPEG screencast takes most of one, sends nothing while
// the page is at rest, and goes on while the tab is parked or the app's window
// is hidden or on another Space. Capture runs only while the runtime's socket
// is open, since a captured tab counts as visible to its page.
//
// The socket (the gate's video path, gate.js) carries the wire the runtime's
// video hub uses. To the runtime, text `front` `{targetId}` (null for none) as
// soon as the captured tab changes, the only message that names the tab;
// `video` `{codec, width, height, pageWidth, pageHeight}` before each
// encoding's first unit, its size in pixels and the page's in CSS pixels; a
// binary message for each unit, a flags byte (1 for a keyframe), the capture
// time in microseconds as eight big-endian bytes, then the unit in Annex B,
// each keyframe with its parameter sets; and `unavailable` before a close
// that means the tab cannot be sent as video here. From the runtime,
// `{"type":"keyframe"}`. One consumer at a time: a socket served closes the
// one before it.

const PAGE = path.join(__dirname, 'encoder.html')
const PRELOAD = path.join(__dirname, 'encoderPreload.js')
// How main hands the encoder's page its end of the port; encoderPreload.js
// listens on the same name.
const PORT_CHANNEL = 'browser-video:port'
// In memory, made for the encoder alone: its display-media handler is the only
// one in the app, and no page of the app's or the tabs' can reach it.
const PARTITION = 'langalpha-browser-video'
const encoderSessions = new WeakSet()

const FPS = 30
// The most macroblocks a picture of H.264 at level 5.1 holds: a view larger
// than that (a large window on a 5K display) is captured scaled down to it.
const MAX_MACROBLOCKS = 36_864
// A view a drag resizes has its capture resized at most this often. Promptly,
// since a capture asking for more pixels than the view has would have
// Chromium draw the page denser to fill them.
const RESIZE_MS = 100
// A capture that failed is asked for again after this long.
const RETRY_MS = 250
// Bytes the runtime may leave unread before deltas are skipped, until it has
// read them and a keyframe starts it again.
const MAX_BUFFERED = 4 * 1024 * 1024
// How often a socket left behind is looked at again, for a page that has
// stopped painting and so sends no unit that would find it caught up.
const DRAIN_CHECK_MS = 100
// Captures that fail in a row before the tab is given up on.
const MAX_FAILURES = 3

// How far the runtime has read: caught up, behind (deltas are skipped), or read
// up again and waiting for the keyframe asked for (deltas are still skipped).
const CAUGHT_UP = 'caught-up'
const BEHIND = 'behind'
const AWAITING_KEY = 'awaiting-key'

/**
 * The size to capture a view of `page` CSS pixels at, drawn at `scale`: its
 * own pixels, in even numbers, within what the encoder takes. Asking for more
 * than the view's pixels would have Chromium draw the page at a higher density
 * to fill them, which the native view would show too.
 */
function captureSize(page, scale) {
  const width = Math.max(2, Math.round(page.width * scale))
  const height = Math.max(2, Math.round(page.height * scale))
  const blocks = (w, h) => Math.ceil(w / 16) * Math.ceil(h / 16)
  if (blocks(width, height) <= MAX_MACROBLOCKS) return { width: width & ~1, height: height & ~1 }
  // Scaled down as a whole, then a pixel pair at a time for the blocks rounded up.
  let w = Math.floor(width * Math.sqrt((MAX_MACROBLOCKS * 256) / (width * height)))
  const tall = (x) => Math.max(2, Math.round((x * height) / width))
  while (w > 2 && blocks(w, tall(w)) > MAX_MACROBLOCKS) w -= 2
  return { width: Math.max(2, w & ~1), height: tall(w) & ~1 }
}

/**
 * The hidden window whose page captures and encodes (encoder.html), and the
 * port to it. `grant(frame)` is what its next display-media request is answered
 * with, once; any other request, and one with nothing granted, is refused.
 */
function encoderWindow({ electron: e = electron, onMessage }) {
  const ses = e.session.fromPartition(PARTITION)
  encoderSessions.add(ses)
  const win = new e.BrowserWindow({
    show: false,
    width: 64,
    height: 64,
    skipTaskbar: true,
    webPreferences: {
      session: ses,
      preload: PRELOAD,
      sandbox: true,
      contextIsolation: true,
      nodeIntegration: false,
      // Hidden for good, and encoding all the same.
      backgroundThrottling: false,
      spellcheck: false,
    },
  })
  // Chromium asks for `display-capture` before it asks the display-media
  // handler: granted to the encoder's own page, never with audio, and nothing
  // else is, a camera (`media`) included.
  ses.setPermissionRequestHandler((wc, permission, callback, details) => {
    const types = details?.mediaTypes || []
    callback(permission === 'display-capture' && wc === win.webContents && details?.isMainFrame === true &&
      types.every((type) => type === 'video'))
  })
  ses.setPermissionCheckHandler(() => false)
  let granted = null
  ses.setDisplayMediaRequestHandler((request, callback) => {
    const own = alive(win) && sameFrame(request.frame, win.webContents.mainFrame)
    const frame = own ? granted : null
    granted = null
    if (frame && !frame.isDestroyed?.()) callback({ video: frame })
    else callback({})
  })
  const { port1, port2 } = new e.MessageChannelMain()
  port1.on('message', (event) => onMessage(event.data))
  port1.start()
  // Messages posted before the page takes its end wait in the channel.
  win.webContents.once('did-finish-load', () => win.webContents.postMessage(PORT_CHANNEL, null, [port2]))
  win.webContents.on('render-process-gone', () => onMessage({ type: 'broken', reason: 'gone' }))
  win.loadFile(PAGE).catch(() => onMessage({ type: 'broken', reason: 'load' }))
  return {
    post: (message) => port1.postMessage(message),
    grant(frame) { granted = frame },
    destroy() {
      granted = null
      port1.close()
      ses.setDisplayMediaRequestHandler(null)
      if (alive(win)) win.destroy()
    },
  }
}

/** Has *tab* paint again, unless it closed while the encoder's word was on its way. */
function repaint(tab) {
  if (!tab.wc.isDestroyed?.()) tab.wc.invalidate?.()
}

function sameFrame(a, b) {
  return Boolean(a && b) && a.processId === b.processId && a.routingId === b.routingId
}

/**
 * `serve(socket, { kbps })` sends the shown tab on `socket` until it closes,
 * closing the socket served before it; `stop()` closes the one served.
 * `ownsSession` names the encoder's session, which the app's policy for its
 * own pages must leave alone.
 */
function createVideo({ host, electron: e = electron, log = console, makeEncoder = encoderWindow, resizeMs = RESIZE_MS }) {
  let watching = null

  function serve(socket, { kbps }) {
    watching?.close(1000, 'replaced')
    watching = watch(socket, kbps)
  }

  function watch(socket, kbps) {
    // The tab wanted now, the capture being asked for, and the one running:
    // { tab, id, page, width, height } with `serial` for the last two.
    let want = null
    let asking = null
    let current = null
    let serial = 0
    let failures = 0
    let ended = false
    let reading = CAUGHT_UP
    let retry = null
    let draining = null
    // The running capture's codec and size, as its last `format` gave them.
    let format = null
    // The size changes heard: followed at once, then at most each `resizeMs`.
    let resizing = null
    let resizeDue = false
    // What a change of the tab's size or density is heard on.
    let heard = { view: null, win: null }

    const encoder = makeEncoder({ electron: e, onMessage })

    const send = (message) => {
      if (socket.readyState === socket.OPEN) socket.send(JSON.stringify(message))
    }

    function scaleOf(win) {
      try {
        const display = alive(win) ? e.screen.getDisplayMatching(win.getBounds()) : e.screen.getPrimaryDisplay()
        return display?.scaleFactor || 1
      } catch {
        return 1
      }
    }

    /** The front tab and the size it is captured at, or null for none. */
    function front() {
      const tab = host.active()
      if (!tab) return null
      const page = host.viewSize(tab.id) || { width: 0, height: 0 }
      if (!page.width || !page.height) return null
      return { tab, id: tab.id, page: { width: page.width, height: page.height }, ...captureSize(page, scaleOf(tab.parent)) }
    }

    const sameCapture = (a, b) => Boolean(a && b) && a.tab === b.tab && a.width === b.width && a.height === b.height &&
      a.page.width === b.page.width && a.page.height === b.page.height

    function follow() {
      if (ended) return
      const next = front()
      listen(next?.tab || null)
      if ((next?.id ?? null) !== (want?.id ?? null)) send({ type: 'front', targetId: next?.id ?? null })
      want = next
      pump()
    }

    function resized() {
      if (resizing) {
        resizeDue = true
        return
      }
      follow()
      resizing = setTimeout(() => {
        resizing = null
        if (resizeDue) {
          resizeDue = false
          resized()
        }
      }, resizeMs)
    }

    function later() {
      clearTimeout(retry)
      retry = setTimeout(follow, RETRY_MS)
    }

    /** Hear the tab's view resize, and its window move to a display of another density. */
    function listen(tab) {
      const view = tab?.view || null
      const win = alive(tab?.parent) ? tab.parent : null
      if (heard.view !== view) {
        heard.view?.removeListener?.('bounds-changed', resized)
        view?.on?.('bounds-changed', resized)
      }
      if (heard.win !== win) {
        heard.win?.removeListener?.('moved', resized)
        win?.on?.('moved', resized)
      }
      heard = { view, win }
    }

    /** One capture asked for at a time; the page asks only for the one granted. */
    function pump() {
      if (ended || asking) return
      if (!want) {
        if (current) encoder.post({ type: 'stop' })
        current = null
        return
      }
      if (sameCapture(want, current)) return
      if (want.tab === current?.tab) {
        const sized = want.width !== current.width || want.height !== current.height
        current = { ...want, serial: current.serial }
        // The same tab at another size: its capture is resized in place.
        if (sized) encoder.post({ type: 'resize', id: current.serial, width: current.width, height: current.height })
        else if (format) {
          // Only the page's size changed, which the frames never show (the
          // capture's is capped): told to the runtime with a keyframe to start on.
          announce(current.page)
          reading = AWAITING_KEY
          encoder.post({ type: 'keyframe' })
        }
        return
      }
      serial += 1
      asking = { ...want, serial }
      encoder.grant(asking.tab.wc.mainFrame)
      encoder.post({ type: 'capture', id: serial, width: asking.width, height: asking.height, fps: FPS, kbps })
    }

    function onMessage(message) {
      if (ended || !message || typeof message !== 'object') return
      switch (message.type) {
        case 'captured':
          if (message.id !== asking?.serial) return
          current = asking
          asking = null
          format = null
          encoder.grant(null)
          // A page at rest paints nothing a capture would see until something changes.
          repaint(current.tab)
          pump()
          return
        case 'broken':
          // No hardware encoder, or the page or its renderer gone: given up on.
          fail(message.reason)
          return
        case 'failed':
          // A capture asked for, or a resize of the one running: asked for again.
          if (message.id !== asking?.serial && message.id !== current?.serial) return
          if (message.id === asking?.serial) {
            asking = null
            encoder.grant(null)
          }
          current = null
          failures += 1
          if (failures >= MAX_FAILURES) fail(message.reason)
          else later()
          return
        case 'ended':
          // The track a tab's crash ends, say: it is captured again.
          if (message.id !== current?.serial) return
          current = null
          later()
          return
        case 'format': {
          if (message.id !== current?.serial) return
          failures = 0
          reading = CAUGHT_UP
          format = { codec: message.codec, width: message.width, height: message.height }
          // The view's size now: the frames of a view resizing change size
          // before its capture is told the new one.
          announce(host.viewSize(current.id) || current.page)
          return
        }
        case 'unit':
          if (message.id === current?.serial) forward(message.key === true, message.data)
          return
        case 'paint':
          if (message.id === current?.serial) repaint(current.tab)
          return
        default:
      }
    }

    function announce(page) {
      send({ type: 'video', ...format, pageWidth: page.width, pageHeight: page.height })
    }

    function forward(key, data) {
      if (socket.readyState !== socket.OPEN || !data) return
      if (socket.bufferedAmount > MAX_BUFFERED) {
        reading = BEHIND
        if (!draining) {
          draining = setInterval(drained, DRAIN_CHECK_MS)
          draining.unref?.()
        }
        return
      }
      if (reading !== CAUGHT_UP && !key) {
        // Read up again: a keyframe starts the runtime anew.
        if (reading === BEHIND) drained()
        return
      }
      stopDraining()
      reading = CAUGHT_UP
      // A view of the unit's bytes, not a copy, on the thread that draws the app.
      socket.send(Buffer.from(data.buffer, data.byteOffset, data.byteLength), { binary: true })
    }

    /** A socket read up again asks for a keyframe, whether or not the page paints. */
    function drained() {
      if (socket.readyState === socket.OPEN && socket.bufferedAmount > MAX_BUFFERED) return
      stopDraining()
      if (reading !== BEHIND || socket.readyState !== socket.OPEN) return
      reading = AWAITING_KEY
      encoder.post({ type: 'keyframe' })
    }

    function stopDraining() {
      clearInterval(draining)
      draining = null
    }

    function fail(reason) {
      log.warn?.(`[browser] the tab cannot be sent as video: ${reason}`)
      send({ type: 'unavailable' })
      close(1000)
    }

    function close(code, reason) {
      socket.close(code, reason)
      end()
    }

    function end() {
      if (ended) return
      ended = true
      clearTimeout(retry)
      clearTimeout(resizing)
      stopDraining()
      listen(null)
      host.removeListener('active', follow)
      e.screen?.removeListener?.('display-metrics-changed', resized)
      encoder.destroy()
      if (watching?.close === close) watching = null
    }

    socket.on('message', (data, binary) => {
      if (binary) return
      let message
      try {
        message = JSON.parse(String(data))
      } catch {
        return
      }
      if (message?.type === 'keyframe') encoder.post({ type: 'keyframe' })
    })
    socket.on('close', end)
    host.on('active', follow)
    e.screen?.on?.('display-metrics-changed', resized)
    follow()
    return { close }
  }

  return {
    serve,
    stop: () => watching?.close(1001),
    ownsSession: (ses) => Boolean(ses) && encoderSessions.has(ses),
  }
}

module.exports = { createVideo, captureSize, encoderWindow, PORT_CHANNEL, PARTITION, FPS, MAX_MACROBLOCKS }
