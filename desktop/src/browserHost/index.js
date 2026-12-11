'use strict'

const electron = require('electron')

const record = require('./record')
const { createProfile, isBrowserSession } = require('./profile')
const { createHost } = require('./host')
const { createView } = require('./view')
const { createGate } = require('./gate')
const { createVideo } = require('./video')
const { createChromeSignin, continueOf, needsChrome } = require('./googleSignin')
const { gatedIpc, alive } = require('../sender')

// The agent's browser, hosted by this app on a Mac that is one of the person's
// computers: the tabs' session (profile.js), the tabs (host.js), the tab as the
// person sees it (view.js), the CDP gate the agent's engine attaches to
// (gate.js), the shown tab as video for the computer's other viewers
// (video.js), the record that tells the computer's runtime where the gate is
// (record.js), Google's sign-in in the person's own browser (googleSignin.js),
// and the bridge the app's page draws the active tab through.

/** What the runtime launches the app with to have it host the browser and nothing more. */
const BROWSER_HOST_FLAG = '--browser-host'

// The record is rewritten if it goes missing: remote control makes its folder
// with a pairing and deletes it with one, so a Mac paired after the host started
// has no record until it is written again.
const RECORD_HEAL_MS = 15_000

const MAX_EDGE = 100_000

function validBounds(b) {
  if (!b || typeof b !== 'object') return false
  const ok = (v) => typeof v === 'number' && Number.isFinite(v) && Math.abs(v) < MAX_EDGE
  return ok(b.x) && ok(b.y) && ok(b.width) && ok(b.height) && b.width > 0 && b.height > 0
}

/**
 * `enabled`: whether this app hosts the agent's browser at all. Only on a Mac,
 * the one place the computer's runtime looks for it. `hostOnly`: this launch is
 * the runtime starting a closed app for its browser alone.
 */
function createBrowserHost({
  helperDir,
  getMainWindow,
  enabled = process.platform === 'darwin',
  hostOnly = process.argv.includes(BROWSER_HOST_FLAG),
  electron: e = electron,
  makeSignin = createChromeSignin,
  log = console,
} = {}) {
  const hosting = enabled || hostOnly
  const profile = createProfile({ electron: e, log })
  const signin = makeSignin({
    profileRoot: () => e.app.getPath('userData'),
    onState: () => host.notify(),
    log,
  })
  const host = createHost({
    electron: e,
    profile,
    log,
    describePage: (page) => ({
      ...page,
      needsChrome: Boolean(page.url) && needsChrome(page.url),
      chromeSignin: signin.isOpen() ? 'open' : null,
    }),
  })
  const view = createView({ host, electron: e, log })
  const video = createVideo({ host, electron: e, log })

  const main = () => {
    const win = getMainWindow()
    return alive(win) ? win : null
  }
  host.on('page', (page) => main()?.webContents.send('shell:browser-page', page))
  view.on('touched', () => main()?.webContents.send('shell:browser-touched'))
  view.on('active', () => main()?.webContents.send('shell:browser-active'))
  view.on('key', (action) => {
    const win = main()
    if (!win) return
    // The keys go back to the app's page: a new tab's start page takes them in
    // its address field, and a page handed back is not the person's to type
    // on, where the shield would otherwise take the keys and a key there would
    // take the page again.
    win.webContents.focus?.()
    win.webContents.send('shell:browser-key', action)
  })

  // The gate once it listens: { gate, port, token, heal }, or null when it could
  // not start or was stopped while starting.
  let running = null
  let stopped = false

  /**
   * Write the record unless another live host holds it: a dev run and an
   * installed build of the same edition share the folder, and two hosts each
   * taking it back every few seconds would leave the runtime reading either.
   */
  async function writeRecord({ port, token }) {
    if (stopped) return
    const dir = helperDir()
    const rec = { pid: process.pid, port, token }
    if (record.isCurrent(dir, rec)) return
    const other = record.read(dir)
    if (other && other.pid !== String(process.pid) && (await record.isLive(other))) return
    if (stopped) return
    try {
      if (record.write(dir, rec)) log.log?.(`[browser] the host record names port ${port}`)
    } catch (err) {
      log.warn?.(`[browser] could not write the host record: ${err.code || err.message}`)
    }
  }

  function teardown(run) {
    clearInterval(run.heal)
    run.gate.close()
  }

  async function start() {
    const token = record.newToken()
    const gate = createGate({ host, token, video, log })
    let port
    try {
      port = await gate.listen()
    } catch (err) {
      // The gate is already following the host's tabs, and the next try makes another.
      gate.close()
      throw err
    }
    const run = { gate, port, token, heal: null }
    if (stopped) {
      teardown(run)
      return null
    }
    await writeRecord(run)
    // Stopped while another host's record was probed.
    if (stopped) {
      teardown(run)
      return null
    }
    run.heal = setInterval(() => { writeRecord(run) }, RECORD_HEAL_MS)
    run.heal.unref?.()
    return run
  }

  /**
   * Start the gate and write the record, once. Answers whether the host is up.
   *
   * Started with every launch on a Mac, not on first use: the runtime wakes the
   * app with `open -a`, and to an app already running that is a reopen, which
   * opens a window and never reaches `second-instance`. A running app with a
   * record is never woken.
   */
  async function ensure() {
    if (!hosting || stopped) return false
    const already = Boolean(running)
    running ||= start().catch((err) => {
      log.warn?.(`[browser] the host did not start: ${err.message}`)
      running = null
      return null
    })
    const run = await running
    // A gate already up whose record went missing (a pairing made after it
    // started removes the folder's files) is named again now, not at the next
    // heal, so a runtime waiting on the record finds it.
    if (run && already) await writeRecord(run)
    // Stopped while that probed another host's record: the gate is closing.
    return run !== null && !stopped
  }

  /**
   * Whether the record names this run, which is the one the computer's runtime
   * attaches to: a dev run and an installed build of the same edition share
   * the folder, and the one whose record stands hosts the browser, while the
   * other's gate holds no tab of it.
   */
  async function hostsBrowser() {
    if (!(await ensure())) return false
    const run = await running
    if (!run) return false
    try {
      return record.isCurrent(helperDir(), { pid: process.pid, port: run.port, token: run.token })
    } catch {
      return false
    }
  }

  /** The runtime asking a running app for the browser: answers whether `argv` was that. */
  function takeLaunch(argv) {
    if (!Array.isArray(argv) || !argv.includes(BROWSER_HOST_FLAG)) return false
    ensure()
    return true
  }

  function stop() {
    if (stopped) return
    stopped = true
    signin.cancel()
    if (!running) return
    // At once, since the app is quitting: only a record that still names this
    // process goes, and none is written past this point.
    try {
      record.remove(helperDir(), process.pid)
    } catch (err) {
      log.warn?.(`[browser] could not remove the host record: ${err.code || err.message}`)
    }
    running.then((run) => run && teardown(run))
  }

  // Every show and hide, in the order the page sent them: a show still waiting
  // on the gate when a later one or a hide arrives places nothing. A new
  // document in the main window counts as a hide, since it never asked.
  let placings = 0
  const followed = new WeakSet()

  async function show(bounds) {
    const mine = ++placings
    const asking = main()
    if (asking && !followed.has(asking)) {
      followed.add(asking)
      asking.webContents.on('did-navigate', () => { placings += 1 })
    }
    if (!validBounds(bounds) || !(await ensure()) || mine !== placings) return false
    // Only into the window that asked: one that replaced it meanwhile never did.
    const win = getMainWindow()
    if (stopped || !alive(win) || win !== asking) return false
    return view.show(win, bounds)
  }

  /**
   * Have the person sign in to Google in their own browser, for the tab on
   * Google's sign-in now, which then goes on to where that sign-in was taking it.
   */
  async function openChromeSignin() {
    if (!(await ensure())) return { ok: false, reason: 'failed' }
    const id = host.activeId()
    const from = host.page().url
    if (!id || !from) return { ok: false, reason: 'failed' }
    // What the tabs were signed in to when it began: a sign-out, a switch of the
    // sign-ins choice or the browser closing on a session of its own since then
    // means these cookies belong nowhere now.
    const generation = host.generation()
    try {
      return await signin.open({
        onDone: async (cookies) => {
          if (!cookies.length) return
          if (host.generation() !== generation) {
            log.log?.('[browser] dropped a Google sign-in: the tabs were signed out while it ran')
            return
          }
          const taken = await host.setCookies(cookies)
          log.log?.(`[browser] carried ${taken} of ${cookies.length} Google cookies into the tabs`)
          // On only from the sign-in page it began on: a tab the agent has taken
          // elsewhere meanwhile stays where it is.
          const now = host.get(id)?.wc.getURL()
          if (taken && now && needsChrome(now)) host.load(id, continueOf(now) || continueOf(from) || now)
        },
      })
    } catch (err) {
      log.warn?.(`[browser] could not open the sign-in browser: ${err.message}`)
      return { ok: false, reason: 'failed' }
    }
  }

  /** The bridge's channels, answered for windows `admit` takes and no others. */
  function registerIpc(admit) {
    const ipc = gatedIpc(admit)
    ipc.handle('shell:browser-show', (bounds) => show(bounds), false)
    ipc.handle('shell:browser-hide', () => {
      placings += 1
      return view.park()
    })
    ipc.handle('shell:browser-cover', (on) => view.cover(on === true))
    // Whether the person holds the page: until it says so, none of their input reaches it.
    ipc.on('shell:browser-held', (on) => { const win = main(); if (win) view.setHeld(win, on === true) })
    // What the page shows before it ever draws the tab: pushes arrive only on a
    // change, and the page asks for the tab's address to know there is one.
    // None from a run that does not host the browser, whose page then streams it.
    ipc.handle('shell:browser-page-now', async () => ((await hostsBrowser()) ? host.page() : null), null)
    ipc.handle('shell:browser-chrome-signin', () => openChromeSignin(), { ok: false })
  }

  /** The running gate's port and URL, for the tests and the log; null while none listens. */
  async function address() {
    const run = running && (await running)
    return run && !stopped ? { port: run.port, url: run.gate.url(run.port) } : null
  }

  return {
    hostOnly,
    ensure,
    takeLaunch,
    stop,
    show,
    openChromeSignin,
    registerIpc,
    ownsSession: (ses) => isBrowserSession(ses) || video.ownsSession(ses),
    address,
  }
}

module.exports = { createBrowserHost, BROWSER_HOST_FLAG, validBounds }
