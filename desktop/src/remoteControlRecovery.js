'use strict'

const fs = require('node:fs')
const path = require('node:path')
const { execFile } = require('node:child_process')

const { parseVersion, isOlder, pidOf, freshWatch, watchHelper, olderHelperDue } = require('./remoteControlState')

// ---------------------------------------------------------------------------
// Getting the helper running again: when the person asks, when it has been gone
// for a while, and when an older copy of it than this app's is still running.
//
// launchd keeps the helper up, but can leave one down, and it goes on running
// the copy it started from an app since renamed or thrown away. So a restart
// asks launchd for a new one first, and where that brings none takes the login
// item away and registers it again, which also has launchd use the copy in this
// app. In that order because macOS posts a notification each time an item is
// registered.
//
// Pausing, turning off and pairing again are the person's, and win: each ends a
// restart under way before it does its own work, so a restart never puts back
// an item the person took away.
// ---------------------------------------------------------------------------

/**
 * How long each command may take. `launchctl kickstart` answers once launchd
 * started the new helper, which it holds back until 10 seconds after the last
 * start: 20 seconds in all right after a crash.
 */
const LIMIT = { kickstart: 30_000, look: 5_000 }

// A register right after an unregister can be refused while macOS still lets
// go of the old one.
const REGISTER_TRIES = 3

/** The binary's name in `Contents/MacOS`, as `scripts/launch-agent.mjs` puts it there. */
const HELPER_BINARY = 'langalpha-helper'

/**
 * In the helper's folder while a restart has the login item away, so an app
 * that was killed meanwhile puts it back at its next launch rather than take
 * the Mac for one the person paused.
 */
const AWAY = 'item-away'

/** The helper this app carries, beside the app's own executable, from where its plist is. */
function helperIn(agentPlist) {
  return path.join(path.dirname(agentPlist), '..', '..', 'MacOS', HELPER_BINARY)
}

/** Runs `file`, answering its exit status, or null where it did not run or was cut off, and what it printed. */
function exec(file, args, timeout) {
  return new Promise((resolve) => {
    execFile(file, args, { timeout, encoding: 'utf8' }, (err, stdout) => {
      const code = err ? err.code : 0
      resolve({ code: Number.isInteger(code) ? code : null, stdout })
    })
  })
}

/** Two looks this far apart had the Mac asleep between them: `watch` looks every 5 seconds. */
const ASLEEP_GAP = 15_000
/** What such a gap counts as: one look's worth, so waking spends none of the time a helper is given. */
const LOOK_GAP = 5_000

/**
 * A clock that all but stands still while the Mac sleeps, when no helper runs:
 * `performance.now()` runs on through it. Read at every look.
 */
function awakeClock(read = () => performance.now()) {
  let last = read()
  let awake = 0
  return () => {
    const at = read()
    awake += at - last < ASLEEP_GAP ? at - last : LOOK_GAP
    last = at
    return awake
  }
}

/**
 * `dir` is the helper's folder, and `helper` the path of the one this app carries. `service`, `setLoginItem`,
 * `stateOf`, `liveState` (`stateOf` while the helper that wrote it runs),
 * `isServing` and `waitFor` are remote control's own. `busy` says the person is
 * being asked something or is pairing, when nothing restarts by itself.
 * `onChange` is called when `state()` may have changed. `now` is an `awakeClock`.
 */
function createRecovery({
  label, dir, helper, timing, service, setLoginItem, stateOf, liveState, isServing, waitFor, busy, onChange,
  run = exec, now = awakeClock(),
}) {
  // The restart under way: what ends it, and the promise every caller shares.
  let current = null
  // The item is off because a restart took it away, not because it was paused.
  // It outlasts a restart that could not put it back, for the next to try, and
  // this run of the app, by the file. A folder with no pairing in it owes none.
  let taken = fs.existsSync(path.join(dir, AWAY)) && !!stateOf()?.tunnel_id
  let watched = freshWatch()
  // The version of the helper in this app, asked for once: the promise of it.
  let ours
  // The running helper seen to be older, by pid, and since when; and whether
  // this launch restarted one for that yet.
  let older = null
  let olderTried = false
  // Its file sessions at the last look, with the CPU time each had used, where
  // they were all it ran and had no file open.
  let sessions = null
  let checking = false
  // The app is quitting, so nothing more is started.
  let closed = false

  function setTaken(value) {
    if (taken === value) return
    taken = value
    const file = path.join(dir, AWAY)
    try {
      if (value) fs.writeFileSync(file, '', { mode: 0o600 })
      else fs.rmSync(file, { force: true })
    } catch (err) {
      console.warn(`[remote] could not note whether the login item is away: ${err.code || err.message}`)
    }
  }

  /** Whether a restart's item is still to be put back: not once anything has. */
  function isAway() {
    if (taken && service() !== 'off') setTaken(false)
    return taken
  }

  /** The login item as the person left it: one a restart has away for the moment is still on. */
  function reported() {
    return isAway() ? 'on' : service()
  }

  function state() {
    if (current) return 'restarting'
    return watched.spent ? 'failed' : null
  }

  /** A running helper that is not `pid`, by its state. */
  function otherThan(pid) {
    const found = liveState()
    const its = pidOf(found)
    return its && its !== pid ? found : undefined
  }

  async function kickstart() {
    const { code } = await run('/bin/launchctl', ['kickstart', '-k', `gui/${process.getuid()}/${label}`], LIMIT.kickstart)
    if (code !== 0) console.warn(`[remote] launchd did not restart the helper (${code ?? 'no answer'})`)
    return code === 0
  }

  async function register(signal) {
    for (let tries = 1; ; tries += 1) {
      if (service() === 'off') setLoginItem(true)
      if (!isAway()) return true
      if (tries === REGISTER_TRIES) return false
      await waitFor(() => false, timing.register, signal)
      if (signal.aborted) return false
    }
  }

  /** Takes the item away and registers it again. Stands down at once where `signal` says so. */
  async function registerAgain(signal) {
    const pid = pidOf(stateOf())
    // Already away where the last restart could not put it back.
    if (!isAway()) {
      // Turned off, or held for approval, in System Settings meanwhile.
      if (service() !== 'on') return
      setTaken(true)
      setLoginItem(false)
      if (!isAway()) {
        console.error('[remote] the login item did not unregister, so the helper was not restarted')
        return
      }
    }
    // The folder is locked by the helper serving it, and a new one started
    // before the old has gone would only exit.
    if (pid) await waitFor(() => !isServing(pid), timing.exit, signal)
    if (signal.aborted) return
    if (await register(signal)) {
      // None starts while macOS holds the item for approval.
      if (service() === 'on') await waitFor(() => otherThan(pid), timing.restart, signal)
    } else if (!signal.aborted) {
      console.error('[remote] the login item did not register again')
    }
  }

  /** `enough` is whether the helper launchd started will do, by its state. */
  async function bringBack(signal, enough) {
    if (!isAway()) {
      const pid = pidOf(stateOf())
      const started = await kickstart() && await waitFor(() => otherThan(pid), timing.restart, signal)
      if (signal.aborted || (started && enough(started))) return
    }
    await registerAgain(signal)
  }

  /** Restarts the helper. A call during a restart shares it. */
  function restart(enough = () => true) {
    if (current) return current.done
    if (closed) return Promise.resolve()
    const abort = new AbortController()
    const mine = { abort }
    current = mine
    // Gone for a while again before the next one by itself.
    watched = { ...watched, goneSince: null }
    mine.done = bringBack(abort.signal, enough)
      .catch((err) => console.error(`[remote] the helper was not restarted: ${err.message}`))
      .finally(() => {
        if (current !== mine) return
        current = null
        onChange()
      })
    onChange()
    return mine.done
  }

  /** Ends a restart under way and forgets the ones before it. */
  function end() {
    current?.abort.abort()
    current = null
    watched = freshWatch()
    older = null
  }

  /** The same, with the item left as it is, off if it was away: for a pause or a turning off. */
  function cancel() {
    end()
    setTaken(false)
  }

  /**
   * The same, with an item a restart has away put back: for a pairing or a
   * resume about to use it. One that will not register is still owed, so a
   * pairing that then fails leaves it to the restarts by itself.
   */
  function standDown() {
    end()
    if (isAway()) setLoginItem(true)
  }

  /**
   * For the app's quit. An item a restart has away is put back, with the tries
   * any restart gives it, or the Mac would be paused until the person noticed:
   * the promise of that, or null with nothing to put back. A pause meanwhile
   * ends it as it does any restart.
   */
  function close() {
    if (closed && current) return current.done
    closed = true
    end()
    if (!isAway()) return null
    const abort = new AbortController()
    const mine = { abort }
    current = mine
    mine.done = register(abort.signal).then((back) => {
      if (!back && !abort.signal.aborted) console.error('[remote] the login item did not register again before the quit')
      if (current === mine) current = null
    })
    return mine.done
  }

  /**
   * Whether the processes `pids` are all file sessions doing nothing. LangAlpha
   * keeps one open between file calls, so one being there says nothing. A
   * transfer or a listing has a file open, and calls too short to be seen at it
   * use CPU time from one look to the next.
   */
  async function onlyQuietSessions(pids) {
    const before = sessions
    sessions = null
    const list = pids.join(',')
    const { code, stdout } = await run('/bin/ps', ['-o', 'pid=,time=,comm=', '-p', list], LIMIT.look)
    if (code !== 0 || !stdout.trim().split('\n').every((line) => line.trim().endsWith('/sftp-server'))) return false
    // Past the three every process is started with. With none to list, lsof
    // prints nothing and exits 0, as the processes themselves were found.
    const files = await run('/usr/sbin/lsof', ['-nP', '-a', '-p', list, '-d', '3-99999', '-Fn'], LIMIT.look)
    if (files.code !== 0 || files.stdout.trim()) return false
    sessions = stdout
    return stdout === before
  }

  /**
   * Whether nothing a restart would cut runs on helper `pid`: a command or a
   * file transfer, each in a child process of its own, or a forward, its own
   * connection to a port on this Mac. pgrep and lsof exit 1 on finding none, and
   * any other answer counts as something running.
   */
  async function idle(pid) {
    const children = await run('/usr/bin/pgrep', ['-P', String(pid)], LIMIT.look)
    const pids = children.stdout.split('\n').filter(Boolean)
    const quiet = children.code === 1 || (children.code === 0 && pids.length > 0 && await onlyQuietSessions(pids))
    if (!quiet) return false
    const { code, stdout } = await run('/usr/sbin/lsof', ['-nP', '-a', '-p', String(pid), '-iTCP', '-sTCP:ESTABLISHED', '-Fn'], LIMIT.look)
    return code === 1 || (code === 0 && !/->(127\.|\[::1\])/.test(stdout))
  }

  async function readOurs() {
    const { code, stdout } = await run(helper, ['--version'], LIMIT.look)
    return code === 0 ? parseVersion(stdout) : null
  }

  /**
   * Replaces a running helper older than this app's, once in a launch. Not at
   * once: one whose own file an update replaced restarts by itself.
   */
  async function replaceOlder() {
    const found = liveState()
    const pid = pidOf(found)
    if (!pid || olderTried || checking) return
    checking = true
    try {
      ours ??= readOurs()
      const carried = await ours
      if (!isOlder(parseVersion(found.version), carried)) {
        older = null
        return
      }
      if (older?.pid !== pid) older = { pid, since: now() }
      const due = olderHelperDue(now() - older.since)
      if (due === 'wait' || (due === 'when_idle' && !(await idle(pid)))) return
      // Asked while the answers above were awaited.
      if (current || busy() || service() !== 'on' || pidOf(liveState()) !== pid) return
      olderTried = true
      console.warn(`[remote] the running helper is ${found.version}, older than this app's; restarting it`)
      await restart((started) => !isOlder(parseVersion(started.version), carried))
    } finally {
      checking = false
    }
  }

  /** One look at the helper, at every tick, over the status as it stands. */
  function look(status) {
    const at = now()
    if (current || busy()) return
    const seen = watchHelper(watched, { now: at, status, pid: pidOf(stateOf()) })
    if (seen.memory.spent && !watched.spent) console.error('[remote] the helper stays gone after every restart')
    watched = seen.memory
    if (seen.restart) {
      console.warn('[remote] the helper is gone; restarting it')
      void restart()
    } else if (status.service === 'on' && status.paired) {
      void replaceOlder()
    }
  }

  return { state, service: reported, restart, cancel, standDown, close, look }
}

module.exports = { createRecovery, helperIn, awakeClock, HELPER_BINARY }
