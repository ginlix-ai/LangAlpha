'use strict'

// The encoder window's page (browserHost/encoder.js): what it encodes, drops
// and sends main for the frames a capture brings. Run in Node against fakes of
// WebCodecs, the track's frames and display media.

const { test, describe, after } = require('node:test')
const assert = require('node:assert/strict')

const { cleanup } = require('./helpers')
const { createEncoderPage, FRAMES_AHEAD } = require('../src/browserHost/encoder.js')

after(cleanup)

const tick = () => new Promise((resolve) => setImmediate(resolve))

/** A frame of the capture, named so the test can tell which one an encode came from. */
class FakeFrame {
  constructor(name, width = 2560, height = 1600) {
    Object.assign(this, { name, displayWidth: width, displayHeight: height, closed: false })
  }

  clone() { return new FakeFrame(this.name, this.displayWidth, this.displayHeight) }
  close() { this.closed = true }
}

/** A chunk the encoder hands out: `bytes` after the parameter sets a keyframe carries. */
function chunk(type, bytes = [0xaa]) {
  const data = type === 'key' ? [0, 0, 0, 1, 0x67, 0x64, 0x00, 0x33, ...bytes] : bytes
  return { type, byteLength: data.length, timestamp: 1000, copyTo: (target) => target.set(data) }
}

function fakes() {
  const encoders = []
  class VideoEncoder {
    static async isConfigSupported(config) { return { supported: true, config } }

    constructor({ output, error }) {
      Object.assign(this, { output, error, config: null, encoded: [], encodeQueueSize: 0, closed: false })
      encoders.push(this)
    }

    configure(config) { this.config = config }
    encode(frame, { keyFrame }) { this.encoded.push({ name: frame.name, key: keyFrame }) }
    close() { this.closed = true }
  }
  class VideoFrame {
    constructor(frame) { this.name = frame.name }
    close() {}
  }
  // The track's frames, handed to the page's reader as the test pushes them.
  const queued = []
  let waiting = null
  const push = (frame) => {
    if (waiting) {
      waiting({ done: false, value: frame })
      waiting = null
    } else queued.push(frame)
  }
  class MediaStreamTrackProcessor {
    constructor() {
      this.readable = {
        getReader: () => ({
          read: () => (queued.length ? Promise.resolve({ done: false, value: queued.shift() })
            : new Promise((resolve) => { waiting = resolve })),
          cancel: async () => {},
        }),
      }
    }
  }
  const track = { stopped: false, stop() { this.stopped = true }, applyConstraints: async () => {} }
  const getDisplayMedia = async () => ({ getVideoTracks: () => [track] })
  const said = []
  const page = createEncoderPage({
    VideoEncoder,
    VideoFrame,
    MediaStreamTrackProcessor,
    getDisplayMedia,
    performance: { timeOrigin: 0, now: () => 1 },
    say: (message) => said.push(message),
  })
  /** Asks for a capture of 2560x1600 and waits until it has answered. */
  const capture = async () => {
    page.handle({ type: 'capture', id: 1, width: 2560, height: 1600, fps: 30, kbps: 4000 })
    for (let i = 0; i < 5; i += 1) await tick()
    assert.deepEqual(said, [{ type: 'captured', id: 1 }])
  }
  /** A frame of the track, read and encoded. */
  const frame = async (name, width, height) => {
    push(new FakeFrame(name, width, height))
    await tick()
  }
  return { page, encoders, said, capture, frame, track }
}

describe('the encoder page', () => {
  test('a keyframe asked for while the page is at rest is encoded from the last frame', async () => {
    const { page, encoders, capture, frame } = fakes()
    await capture()
    await frame('a')
    await frame('b')
    assert.deepEqual(encoders[0].encoded, [{ name: 'a', key: true }, { name: 'b', key: false }])
    page.handle({ type: 'keyframe' })
    assert.deepEqual(encoders[0].encoded.at(-1), { name: 'b', key: true })
    assert.equal(encoders.length, 1)
  })

  test('a delta is dropped while the encoder holds more than FRAMES_AHEAD; a keyframe is not', async () => {
    const { page, encoders, capture, frame } = fakes()
    await capture()
    await frame('a')
    encoders[0].encodeQueueSize = FRAMES_AHEAD + 1
    await frame('b')
    assert.deepEqual(encoders[0].encoded.map((e) => e.name), ['a'])
    page.handle({ type: 'keyframe' })
    assert.deepEqual(encoders[0].encoded.at(-1), { name: 'b', key: true })
    encoders[0].encodeQueueSize = FRAMES_AHEAD
    await frame('c')
    assert.deepEqual(encoders[0].encoded.at(-1), { name: 'c', key: false })
  })

  test('a frame of a new size closes the encoder and starts one at that size, which announces it anew', async () => {
    const { encoders, said, capture, frame } = fakes()
    await capture()
    await frame('a')
    encoders[0].output(chunk('key'))
    assert.deepEqual(said.filter((m) => m.type === 'format').map((m) => [m.width, m.height]), [[2560, 1600]])
    await frame('b', 2001, 1201)
    assert.equal(encoders[0].closed, true)
    assert.equal(encoders.length, 2)
    assert.equal(encoders[1].config.width, 2000)
    assert.equal(encoders[1].config.height, 1200)
    assert.deepEqual(encoders[1].encoded, [{ name: 'b', key: true }])
    // The old encoder's late output is not sent.
    const before = said.length
    encoders[0].output(chunk('key'))
    assert.equal(said.length, before)
    encoders[1].output(chunk('key'))
    assert.deepEqual(said.slice(before).map((m) => [m.type, m.width, m.height]), [['format', 2000, 1200], ['unit', undefined, undefined]])
  })

  test('units wait for an encoding\'s first keyframe, which sends its format then itself', async () => {
    const { encoders, said, capture, frame } = fakes()
    await capture()
    await frame('a')
    encoders[0].output(chunk('delta'))
    assert.deepEqual(said, [{ type: 'captured', id: 1 }])
    encoders[0].output(chunk('key', [0xbb]))
    const [format, unit] = said.slice(1)
    assert.deepEqual(format, { type: 'format', id: 1, codec: 'avc1.640033', width: 2560, height: 1600 })
    assert.equal(unit.type, 'unit')
    assert.equal(unit.id, 1)
    assert.equal(unit.key, true)
    // A flags byte, the capture time as eight big-endian bytes, then the unit.
    assert.equal(unit.data[0], 1)
    assert.equal(new DataView(unit.data.buffer).getBigUint64(1), 1000n)
    assert.deepEqual([...unit.data.subarray(9)], [0, 0, 0, 1, 0x67, 0x64, 0x00, 0x33, 0xbb])
    encoders[0].output(chunk('delta', [0xcc]))
    assert.deepEqual(said.at(-1).data[0], 0)
    assert.equal(said.length, 4)
  })

  test('an encoder that errors breaks the page for main and stops the capture', async () => {
    const { encoders, said, capture, frame, track } = fakes()
    await capture()
    await frame('a')
    encoders[0].error(new Error('lost'))
    assert.deepEqual(said.at(-1), { type: 'broken', reason: 'encoder' })
    assert.equal(track.stopped, true)
  })
})
