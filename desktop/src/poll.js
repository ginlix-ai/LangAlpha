'use strict'

const { setTimeout: sleep } = require('node:timers/promises')

// Kept out of stack/, which the hosted edition does not ship, because the
// browser host waits the same way.

const pause = (ms, signal) => sleep(ms, undefined, { signal, ref: false })

/**
 * Asks `check` every `every` ms until it answers yes, for at most `ms` or `tries`,
 * and gives up early once `alive` says no. An abort rejects, even right after a
 * yes, so a run cancelled while it waited never counts as ready. `wait` is the
 * pause between asks, for a test to run them at once.
 */
async function pollUntil(check, { ms = Infinity, tries = Infinity, every, signal, alive = () => true, wait = pause }) {
  // A monotonic clock, which on a Mac stands still while it sleeps, so a lid closed
  // mid-wait does not spend it.
  const deadline = performance.now() + ms
  for (let i = 0; i < tries && performance.now() < deadline && alive(); i++) {
    signal?.throwIfAborted()
    const yes = await check()
    signal?.throwIfAborted()
    if (yes) return true
    if (i + 1 < tries) await wait(every, signal)
  }
  return false
}

module.exports = { pollUntil }
