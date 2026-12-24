'use strict'

// The encoder window's page (video.js): captures the tab main grants it and
// encodes its frames as H.264 on the hardware encoder. Main asks for one
// capture at a time over a port, each with an id that everything sent back
// for it carries, so nothing of a capture main has moved on from reaches the
// runtime.
//
// To main: `captured` and `failed` (with a reason) for a capture asked for,
// `ended` for one that stopped by itself, `format` before an encoding's first
// unit, `unit` with a whole binary message of the wire (video.js), `paint`
// when a keyframe was asked for before any frame came, and `broken` (with a
// reason, no id) when nothing can be encoded here.
//
// `createEncoderPage` takes the page's globals as arguments, so Node can run
// it against fakes; the page calls it with the real ones below.

// Frames the encoder may hold before the next is dropped: a page that paints
// faster than the encoder keeps up loses frames, never latency.
const FRAMES_AHEAD = 2

function createEncoderPage({ VideoEncoder, VideoFrame, MediaStreamTrackProcessor, getDisplayMedia, performance, say }) {
  // The capture running: { id, fps, kbps, track } and, once frames come, its encoder.
  let capture = null
  let encoder = null
  let size = null
  let announced = false
  let keyNext = true
  // The last frame, kept for a keyframe asked for while the page is at rest,
  // which sends no frame of its own.
  let last = null

  function handle(message) {
    switch (message?.type) {
      case 'capture':
        return start(message)
      case 'resize':
        return resize(message)
      case 'stop':
        return stop()
      case 'keyframe':
        return keyframe()
      default:
        return undefined
    }
  }

  const constraints = (width, height, fps) => ({
    width: { ideal: width, max: width }, height: { ideal: height, max: height }, frameRate: { ideal: fps, max: fps },
  })

  function config(width, height, { fps, kbps }) {
    return {
      codec: 'avc1.42E033',
      width,
      height,
      bitrate: kbps * 1000,
      bitrateMode: 'variable',
      framerate: fps,
      latencyMode: 'realtime',
      hardwareAcceleration: 'prefer-hardware',
      avc: { format: 'annexb' },
    }
  }

  async function start({ id, width, height, fps, kbps }) {
    stop()
    const asked = { id, fps, kbps }
    // No software fallback: where the hardware encoder is missing the tab is
    // sent as frames, which cost the machine no more than this would.
    const supported = await VideoEncoder.isConfigSupported(config(width, height, asked)).catch(() => null)
    if (!supported?.supported) {
      say({ type: 'broken', reason: 'unsupported' })
      return
    }
    let stream
    try {
      stream = await getDisplayMedia({ video: constraints(width, height, fps), audio: false })
    } catch (err) {
      say({ type: 'failed', id, reason: err?.name || 'capture' })
      return
    }
    const track = stream.getVideoTracks()[0]
    capture = { ...asked, track }
    const mine = capture
    track.onended = () => {
      if (capture === mine) say({ type: 'ended', id })
    }
    say({ type: 'captured', id })
    read(mine)
  }

  /** The view resized: its frames come at its new size, and the encoder follows them. */
  async function resize({ id, width, height }) {
    const mine = capture
    if (mine?.id !== id) return
    try {
      await mine.track.applyConstraints(constraints(width, height, mine.fps))
    } catch (err) {
      if (capture === mine) {
        say({ type: 'failed', id, reason: err?.name || 'resize' })
        stop()
      }
    }
  }

  async function read(mine) {
    const frames = new MediaStreamTrackProcessor({ track: mine.track }).readable.getReader()
    for (;;) {
      let next
      try {
        next = await frames.read()
      } catch {
        return
      }
      if (next.done) return
      if (capture !== mine) {
        next.value.close()
        frames.cancel().catch(() => {})
        return
      }
      last?.close()
      last = next.value.clone()
      encode(next.value, false)
    }
  }

  function encode(frame, key) {
    const width = frame.displayWidth & ~1
    const height = frame.displayHeight & ~1
    try {
      if (!encoder || size.width !== width || size.height !== height) configure(width, height)
      key = key || keyNext
      if (!key && encoder.encodeQueueSize > FRAMES_AHEAD) return
      keyNext = false
      // Stamped now, so a keyframe made again from the last frame comes after it.
      const stamped = new VideoFrame(frame, { timestamp: Math.round((performance.timeOrigin + performance.now()) * 1000) })
      try {
        encoder.encode(stamped, { keyFrame: key })
      } finally {
        stamped.close()
      }
    } catch {
      say({ type: 'broken', reason: 'encoder' })
      stop()
    } finally {
      frame.close()
    }
  }

  function configure(width, height) {
    encoder?.close()
    const mine = capture
    size = { width, height }
    announced = false
    keyNext = true
    const made = new VideoEncoder({
      output: (chunk) => {
        if (encoder === made) out(chunk, mine)
      },
      error: () => {
        if (encoder !== made) return
        say({ type: 'broken', reason: 'encoder' })
        stop()
      },
    })
    made.configure(config(width, height, mine))
    encoder = made
  }

  function out(chunk, mine) {
    const key = chunk.type === 'key'
    if (!announced && !key) return
    const message = new Uint8Array(9 + chunk.byteLength)
    const head = new DataView(message.buffer)
    head.setUint8(0, key ? 1 : 0)
    head.setBigUint64(1, BigInt(Math.max(0, Math.round(chunk.timestamp))))
    chunk.copyTo(message.subarray(9))
    if (!announced) {
      announced = true
      say({ type: 'format', id: mine.id, codec: codecOf(message.subarray(9)), width: size.width, height: size.height })
    }
    // Copied, not transferred: a port to main carries no buffers by transfer.
    say({ type: 'unit', id: mine.id, key, data: message })
  }

  function keyframe() {
    if (!capture) return
    if (last && encoder) {
      encode(last.clone(), true)
      return
    }
    keyNext = true
    say({ type: 'paint', id: capture.id })
  }

  function stop() {
    capture?.track.stop()
    capture = null
    try {
      encoder?.close()
    } catch {
      // Closed by its own error already.
    }
    encoder = null
    size = null
    last?.close()
    last = null
  }

  return { handle }
}

/** The codec string a decoder takes, from the profile and level in the keyframe's sequence parameter set. */
function codecOf(unit) {
  for (let at = 0; at + 6 < unit.length; at++) {
    if (unit[at] === 0 && unit[at + 1] === 0 && unit[at + 2] === 1 && (unit[at + 3] & 0x1f) === 7) {
      return 'avc1.' + [...unit.subarray(at + 4, at + 7)].map((b) => b.toString(16).padStart(2, '0')).join('').toUpperCase()
    }
  }
  return 'avc1.42E033'
}

if (typeof module === 'object' && module.exports) {
  module.exports = { createEncoderPage, FRAMES_AHEAD }
} else {
  let port = null
  const page = createEncoderPage({
    VideoEncoder,
    VideoFrame,
    MediaStreamTrackProcessor,
    getDisplayMedia: (options) => navigator.mediaDevices.getDisplayMedia(options),
    performance,
    say: (message) => port?.postMessage(message),
  })
  window.addEventListener('message', (event) => {
    if (event.source !== window || event.data !== 'langalpha-video-port' || !event.ports?.[0] || port) return
    port = event.ports[0]
    port.onmessage = (message) => page.handle(message.data)
  })
}
