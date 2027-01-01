'use strict'

/** Whether process `pid` is running, another user's included. */
function isRunning(pid) {
  try {
    process.kill(pid, 0)
    return true
  } catch (err) {
    // EPERM is a process that exists and is not ours to signal.
    return err.code === 'EPERM'
  }
}

module.exports = { isRunning }
