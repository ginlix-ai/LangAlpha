'use strict'

const crypto = require('node:crypto')
const fs = require('node:fs')
const path = require('node:path')

const { canConnect } = require('../ports')

// The record that tells the computer's browser runtime where this app's gate
// listens: `browser-host` in the helper's folder, which the runtime reads from
// every command the helper runs. Only ever written into a folder that exists:
// the folder is remote control's, made by a pairing and deleted with one, and a
// record must not bring it back.

const NAME = 'browser-host'

const recordPath = (dir) => path.join(dir, NAME)

/** 32 random bytes, base64url, no padding. */
const newToken = () => crypto.randomBytes(32).toString('base64url')

function parse(text) {
  const out = {}
  for (const line of String(text).split('\n')) {
    const at = line.indexOf('=')
    if (at > 0) out[line.slice(0, at).trim()] = line.slice(at + 1).trim()
  }
  return out
}

function read(dir) {
  try {
    return parse(fs.readFileSync(recordPath(dir), 'utf8'))
  } catch {
    return null
  }
}

/**
 * Write the record, staged under a temp name in the same folder and renamed
 * into place, so the runtime never reads half of one. Answers whether it was
 * written: false when the folder is not there.
 */
function write(dir, { pid, port, token }) {
  if (!fs.existsSync(dir)) return false
  const staged = path.join(dir, `.${NAME}.${pid}.${crypto.randomBytes(4).toString('hex')}`)
  try {
    fs.writeFileSync(staged, `version=1\npid=${pid}\nport=${port}\ntoken=${token}\n`, { mode: 0o600, flag: 'wx' })
    fs.renameSync(staged, recordPath(dir))
    return true
  } catch (err) {
    fs.rmSync(staged, { force: true })
    if (err.code === 'ENOENT') return false
    throw err
  }
}

/** Whether the record there is this one: same pid, port and token. */
function isCurrent(dir, { pid, port, token }) {
  const rec = read(dir)
  return Boolean(rec) && rec.pid === String(pid) && rec.port === String(port) && rec.token === token
}

/**
 * Take the record away, but only one that still names `pid`: a later launch
 * may have written its own over it.
 */
function remove(dir, pid) {
  const rec = read(dir)
  if (!rec || rec.pid !== String(pid)) return false
  fs.rmSync(recordPath(dir), { force: true })
  return true
}

function pidAlive(pid) {
  try {
    process.kill(pid, 0)
    return true
  } catch (err) {
    return err.code === 'EPERM'
  }
}

/**
 * Whether a record names a host that is there: its process alive and its port
 * listening, which together rule out a pid reused after a crash.
 */
function isLive(rec, { timeoutMs = 1000 } = {}) {
  const pid = Number(rec?.pid)
  const port = Number(rec?.port)
  if (!Number.isInteger(pid) || pid <= 0 || !Number.isInteger(port) || port <= 0 || !pidAlive(pid)) {
    return Promise.resolve(false)
  }
  return canConnect(port, '127.0.0.1', timeoutMs)
}

module.exports = { write, read, remove, isCurrent, isLive, recordPath, newToken, parse }
