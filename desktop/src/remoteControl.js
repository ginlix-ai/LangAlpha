'use strict'

const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { execFileSync } = require('node:child_process')
const { randomBytes } = require('node:crypto')
const { app, dialog, shell, ipcMain } = require('electron')

const config = require('./config')
const { t } = require('./language')
const { forDisplay } = require('./redact')
const { appSenderWindow } = require('./sender')
const {
  unsupportedReason, serviceOf, scriptUrlFrom, parseState, pidOf, toStatus, unsupportedStatus, menuState,
} = require('./remoteControlState')
const { createRecovery, helperIn, HELPER_BINARY } = require('./remoteControlRecovery')

// ---------------------------------------------------------------------------
// Remote control of this Mac (Preview).
//
// The bundle carries `langalpha-helper`, registered as an SMAppService agent so
// launchd runs it whether or not the app is open. It holds an outbound tunnel to
// the deployment's SSH gateway and answers the backend's SSH logins itself,
// which is what lets a Mac with no sshd be an SSH computer.
//
// The app and the helper never talk to each other directly. They share one
// folder, D: the app writes `pairing` to ask for a pairing and reads `state` to
// see what the helper is doing, and everything else in there is the helper's.
// launchd owns the process, so all the app does to it is turn the login item on
// and off and, while the app is open, restart one that is gone or out of date
// (remoteControlRecovery.js). Nothing here depends on the app staying open.
//
// The one rule the shell keeps on the helper's behalf: the login item is
// registered only while this Mac is paired or waiting for approval. A pairing
// that does not finish is undone, so no helper runs unpaired with nothing to
// turn it off.
// ---------------------------------------------------------------------------

/** What Electron hands `SMAppService agentServiceWithPlistName:`, extension included. */
const SERVICE_NAME = `${config.helperLabel}.plist`

// General > Login Items in System Settings on macOS 13 and up, the one place a
// background item macOS held back can be allowed.
const LOGIN_ITEMS_URL = 'x-apple.systempreferences:com.apple.LoginItems-Settings.extension'

const TIMING = {
  /** Between reads of D/state. The helper notices a new pairing within about a second. */
  poll: 250,
  /** For a state naming this pairing to appear at all, or the helper never started. */
  start: 15_000,
  /**
   * For the pairing to finish, counted from when it was asked for. The helper
   * gives one up 80 seconds after the ask (its `PAIRING_DEADLINE`), so a
   * pairing reported failed here never lands after.
   */
  pair: 90_000,
  /** For the helper to exit after the login item is taken away, before D goes. */
  exit: 5_000,
  /** For a restarted helper to write its state. */
  restart: 10_000,
  /** Between tries at registering an item a restart took away. */
  register: 1_000,
  /** How long a running process is taken for the helper it was found to be. */
  identity: 60_000,
}

// The helper changes state on its own (a tunnel comes up, a pairing is refused),
// and the menu has no event to hear it by, so it is read on a timer. One small
// file and one login-item query, and only on a build that can run the helper.
const MENU_POLL_MS = 5000

/**
 * D. Built from the home directory rather than `app.getPath('userData')`: the
 * plist names this same path for a helper launchd starts with no app around to
 * ask, and the preview script points userData at a temp dir, so the two would
 * part there.
 */
function helperDir() {
  return path.join(os.homedir(), 'Library', 'Application Support', config.appName, 'helper')
}

/**
 * Where this bundle keeps the agent's plist, or null when there is no bundle of
 * ours. A dev run is Electron's own app, and a mac build packaged without the
 * helper leaves the plist out, so either way the login item has nothing to run.
 */
function bundledPlist() {
  if (!app.isPackaged || !process.resourcesPath) return null
  return path.join(process.resourcesPath, '..', 'Library', 'LaunchAgents', SERVICE_NAME)
}

/**
 * This Mac's hardware UUID, the one the helper writes to D/machine when it
 * makes its keys; null where it cannot be read.
 */
function thisMachine() {
  try {
    const shown = execFileSync('/usr/sbin/ioreg', ['-rd1', '-c', 'IOPlatformExpertDevice'], { encoding: 'utf8', timeout: 5000 })
    return /"IOPlatformUUID" = "([^"]+)"/.exec(shown)?.[1] ?? null
  } catch {
    return null
  }
}

/**
 * Whether D was made on this Mac. One Migration Assistant or a restore carried
 * over from another Mac still holds that Mac's pairing and keys, which the
 * helper drops as it next starts; until then its state is the other Mac's, and
 * read as this one's it would call that Mac's computer this Mac. A folder that
 * names no machine was made by a helper from before it wrote one.
 */
function madeHere(dir, machine) {
  if (!machine) return true
  try {
    return fs.readFileSync(path.join(dir, 'machine'), 'utf8').trim() === machine
  } catch (err) {
    return err.code === 'ENOENT'
  }
}

function readState(dir) {
  let text
  try {
    text = fs.readFileSync(path.join(dir, 'state'), 'utf8')
  } catch {
    return null
  }
  return parseState(text)
}

/**
 * Ask the helper to pair. Staged in D and renamed over `pairing`, because the
 * helper watches for that name and a half-written file is one it would act on.
 * The parent is made with the default mode, since it is the app's own folder and
 * not ours to narrow; only D is 0700.
 */
function writePairing(dir, url, id) {
  fs.mkdirSync(path.dirname(dir), { recursive: true })
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 })
  // mkdir leaves a folder that already existed as it was.
  fs.chmodSync(dir, 0o700)
  const staged = path.join(dir, `.pairing.${process.pid}.${randomBytes(4).toString('hex')}`)
  try {
    fs.writeFileSync(staged, `url=${url}\nid=${id}\n`, { mode: 0o600, flag: 'wx' })
    fs.renameSync(staged, path.join(dir, 'pairing'))
  } catch (err) {
    fs.rmSync(staged, { force: true })
    throw err
  }
}

/**
 * Delete D whole or not at all. A recursive delete that fails partway leaves
 * some of a pairing behind for a helper started again to read as its own, so D
 * is renamed out of the helper's way first and only then emptied.
 */
function removeDir(dir) {
  const aside = `${dir}.removing-${randomBytes(4).toString('hex')}`
  try {
    fs.renameSync(dir, aside)
  } catch (err) {
    if (err.code === 'ENOENT') return
    throw err
  }
  try {
    fs.rmSync(aside, { recursive: true, force: true })
  } catch (err) {
    // D is gone, which is what the helper reads. The rest is litter.
    console.error(`[remote] could not finish deleting the old helper folder: ${err.code || err.message}`)
  }
}

function isRunning(pid) {
  try {
    process.kill(pid, 0)
    return true
  } catch (err) {
    // EPERM is a process that exists and is not ours to signal.
    return err.code === 'EPERM'
  }
}

/**
 * Whether process `pid` is a helper. A crash leaves its pid behind in D/state,
 * and macOS gives a pid out again. Yes where it cannot be told, as a state is
 * taken at its word.
 */
function isHelper(pid) {
  try {
    const name = execFileSync('/bin/ps', ['-o', 'comm=', '-p', String(pid)], { encoding: 'utf8', timeout: 2000 })
    return path.basename(name.trim()) === HELPER_BINARY
  } catch {
    return true
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

function account() {
  try {
    return os.userInfo().username
  } catch {
    return ''
  }
}

function openLoginItems() {
  // A URL main picked itself, so it does not go through `openExternally`, whose
  // scheme allowlist is for URLs a page chose.
  shell.openExternal(LOGIN_ITEMS_URL).catch((err) => {
    console.warn(`[remote] could not open Login Items: ${err.code || err.message}`)
  })
}

/**
 * A native yes or no, attached to `win`, with Cancel the default, so a stray
 * Return turns nothing on.
 */
async function askNatively(win, { title, message, detail, yes }) {
  // No `type`: macOS then shows the app's icon. 'warning' swaps in the
  // system caution triangle, and the page has already shown the warning.
  const options = {
    title, message, detail, buttons: [yes, t('dialog.cancel')], defaultId: 1, cancelId: 1, noLink: true,
  }
  const { response } = win && !win.isDestroyed()
    ? await dialog.showMessageBox(win, options)
    : await dialog.showMessageBox(options)
  return response === 0
}

/**
 * The confirmation that decides whether this Mac pairs at all.
 *
 * Native and in main because it is the one step a page cannot take for the
 * user: the bridge is reachable from any script the app window runs, and the
 * URL it passes names the server that will be able to log in here.
 *
 * `replacing` is a Mac already paired. Its pairing may belong to another
 * LangAlpha account signed in on this same macOS account, whose computer stops
 * working once this one goes ahead, so that is said here too, with how it
 * comes back.
 */
function confirm(win, host, who, { replacing = false } = {}) {
  const detail = [
    t('remote.confirmDetail', { host, who }),
    ...(replacing ? [t('remote.confirmReplacing')] : []),
  ].join('\n\n')
  return askNatively(win, {
    title: t('remote.confirmTitle'), message: t('remote.confirmMessage', { who }), detail, yes: t('remote.turnOn'),
  })
}

/**
 * The confirmation before a page's ask turns a paused Mac back on. The person
 * paused it from the native menu, which script in a page must not undo alone.
 */
function confirmResume(win, who) {
  return askNatively(win, {
    title: t('remote.resumeTitle'),
    message: t('remote.resumeMessage', { who }),
    detail: t('remote.resumeDetail', { who }),
    yes: t('remote.resume'),
  })
}

/** Remote control where the helper cannot run: the same answers every time, and nothing touched. */
function unsupported(dir, reason) {
  const status = () => ({ ...unsupportedStatus(reason), account: account() })
  return {
    dir,
    status,
    enable: async () => ({ ok: false, error: 'unsupported', status: status() }),
    disable: async () => status(),
    restart: async () => status(),
    pause: status,
    resume: status,
    menuState: () => null,
    watch() {},
    unwatch() {},
  }
}

/**
 * The remote-control half of the shell for one helper folder.
 *
 * The options are the parts of this machine a test has to stand in for: the
 * folder, the OS, the bundle, this Mac's hardware UUID, how long to wait, what
 * tells a helper's process, the commands a restart runs and the clock it goes by.
 * Everything else goes through Electron. `onMenuChange` is called when what the
 * app menu shows for remote control has changed, and only then.
 */
function createRemoteControl({
  dir = helperDir(),
  platform = process.platform,
  systemVersion = typeof process.getSystemVersion === 'function' ? process.getSystemVersion() : '',
  agentPlist = bundledPlist(),
  timing = TIMING,
  onMenuChange = () => {},
  machine,
  isHelper: tellsHelper = isHelper,
  run,
  now,
} = {}) {
  const reason = unsupportedReason({ platform, systemVersion, packaged: !!agentPlist && fs.existsSync(agentPlist) })
  if (reason) return unsupported(dir, reason)
  if (machine === undefined) machine = thisMachine()

  // Replaced by every enable the user agreed to and every disable, so a wait
  // still running stands down once a newer call has replaced its file or D has
  // gone, and leaves what it finds to that call.
  let current = new AbortController()
  // One confirmation at a time. A page can call enable in a loop, and each call
  // is a native dialog.
  let confirming = false
  // Enables under way: the pairing each writes is its own to settle.
  let enabling = 0
  let disabling = 0
  let reconciling = false
  // What the menu was last built from, so a change that leaves it as it was
  // rebuilds nothing.
  let shown = null
  let timer = null

  function service() {
    try {
      return serviceOf(app.getLoginItemSettings({ type: 'agentService', serviceName: SERVICE_NAME }).status)
    } catch (err) {
      console.warn(`[remote] could not read the login item: ${err.message}`)
      return 'off'
    }
  }

  // Electron logs a refusal rather than throwing it, so the caller reads the
  // service back afterwards instead of trusting this call. False only for a throw.
  function setLoginItem(openAtLogin) {
    try {
      app.setLoginItemSettings({ openAtLogin, type: 'agentService', serviceName: SERVICE_NAME })
      return true
    } catch (err) {
      console.warn(`[remote] could not ${openAtLogin ? 'register' : 'unregister'} the login item: ${err.message}`)
      return false
    }
  }

  // D's state, none while D is another Mac's.
  const stateOf = () => (madeHere(dir, machine) ? readState(dir) : null)

  // The running process last asked about, whether it is a helper, and when: a
  // helper that crashed can leave its pid to another process between two looks.
  let known = null
  /** Whether the helper of process `pid` still runs. */
  function isServing(pid) {
    if (!isRunning(pid)) {
      known = null
      return false
    }
    const at = performance.now()
    if (pid !== known?.pid || at - known.at > timing.identity) known = { pid, at, helper: tellsHelper(pid) }
    return known.helper
  }

  // Answers the item as `recovery` has it, so one a restart took away for a
  // moment does not read as paused: Finder retires the Mac's folder for that.
  const status = () => ({
    ...toStatus(recovery.service(), stateOf(), isServing, recovery.state()),
    account: account(),
  })

  const failure = (error, message) => ({ ok: false, error, ...(message ? { message } : {}), status: status() })

  function shownState() {
    shown = menuState(status())
    return shown
  }

  const observers = new Set()
  function onStatus(listener) {
    observers.add(listener)
    return () => observers.delete(listener)
  }

  function notify() {
    const currentStatus = status()
    for (const listener of observers) listener(currentStatus)
    const next = menuState(currentStatus)
    if (next === shown) return
    shown = next
    onMenuChange()
  }

  function supersede() {
    current.abort()
    current = new AbortController()
    return current.signal
  }

  /** The first truthy `check()`, or undefined once `ms` have passed or `signal` is aborted. */
  async function waitFor(check, ms, signal) {
    const deadline = Date.now() + ms
    for (;;) {
      if (signal?.aborted) return undefined
      const found = check()
      if (found) return found
      if (Date.now() >= deadline) return undefined
      await sleep(timing.poll)
    }
  }

  /** The state of the helper that runs now, or null. */
  function liveState() {
    const state = stateOf()
    return toStatus('on', state, isServing).helper === null ? null : state
  }

  const recovery = createRecovery({
    label: config.helperLabel,
    dir,
    helper: helperIn(agentPlist),
    timing,
    service,
    setLoginItem,
    stateOf,
    liveState,
    isServing,
    waitFor,
    busy: () => confirming || enabling > 0 || reconciling,
    onChange: notify,
    run,
    now,
  })

  /** What the user answered `ask`, a native dialog; no while another is open, or where it did not open. */
  async function consent(ask) {
    if (confirming) return false
    confirming = true
    try {
      return await ask()
    } catch (err) {
      console.warn(`[remote] the confirmation did not open: ${err.message}`)
      return false
    } finally {
      confirming = false
    }
  }

  /**
   * Turn the helper off and delete D, the pairing, keys and tunnel with it.
   * D goes only once the item has: a helper that would not stop keeps its
   * folder whole, so what is left is the pairing it had rather than half of one.
   */
  async function teardown(signal) {
    recovery.cancel()
    const pid = pidOf(stateOf())
    if (service() !== 'off' && (!setLoginItem(false) || service() !== 'off')) {
      console.error('[remote] the login item did not unregister')
      return { unregistered: false, removed: false }
    }
    // launchd stops the helper when the item goes, a moment ago perhaps, for a
    // restart or a pause. Deleting D under a helper still on its way out would
    // race it writing `state` back, and `stopped` is the last thing it writes,
    // so either that or its exit ends the wait.
    if (pid) await waitFor(() => !isServing(pid) || stateOf()?.state === 'stopped', timing.exit, signal)
    if (signal.aborted) return { unregistered: true, removed: false }
    try {
      removeDir(dir)
    } catch (err) {
      console.error(`[remote] could not delete the helper folder: ${err.code || err.message}`)
      return { unregistered: true, removed: false }
    }
    return { unregistered: true, removed: true }
  }

  /**
   * How pairing `id` ended: nothing for done, else the error and, for a
   * refusal, the deployment's own sentence. Picked up within `timing.start` or
   * it never started; ended within the rest of `timing.pair` or it timed out.
   * A superseded wait reads as never started.
   */
  async function waitForPairing(id, signal) {
    const deadline = Date.now() + timing.pair
    const ours = () => {
      const state = stateOf()
      return state?.pairing_id === id ? state : undefined
    }
    const ended = () => {
      const state = ours()
      return state?.pairing === 'done' || state?.pairing === 'failed' ? state : undefined
    }
    if (!(await waitFor(ours, timing.start, signal))) return { error: 'not_started' }
    const state = await waitFor(ended, deadline - Date.now(), signal)
    if (signal.aborted) return { error: 'not_started' }
    if (!state) return { error: 'timeout' }
    return state.pairing === 'done' ? {} : { error: 'failed', message: state.pairing_detail }
  }

  /** Turn the item on for pairing `id`, and say how the pairing ended. */
  async function turnOn(id, signal) {
    // Already running, the helper picks the new file up on its own. Registering
    // again where macOS is holding the item for approval would only be refused.
    if (service() === 'off') setLoginItem(true)
    const now = service()
    if (now === 'needs_approval') {
      openLoginItems()
      return { error: 'needs_approval' }
    }
    if (now === 'off') {
      console.warn('[remote] the login item did not register')
      return { error: 'not_started' }
    }
    return waitForPairing(id, signal)
  }

  async function pair(scriptUrl, win) {
    const url = scriptUrlFrom(scriptUrl)
    if (!url) {
      console.warn(`[remote] refusing to pair with '${forDisplay(String(scriptUrl)).slice(0, 120)}'`)
      return failure('bad_url')
    }
    // A hosted build pairs only with its own deployment, so script running in
    // the app, an injected one included, cannot hand this Mac to another
    // server with one click on a dialog. A self-hosted build takes any host:
    // its server may be reached through a tunnel or a Docker host name.
    if (config.isSaas && new URL(url).origin !== config.pairingOrigin) {
      console.warn(`[remote] refusing to pair with ${new URL(url).host}, which is not this build's server`)
      return failure('bad_url')
    }
    if (confirming) return failure('cancelled')
    // Asked of the folder before the dialog, so the user is told what a yes
    // undoes. A pairing file alone is not a paired Mac: that is a pairing still
    // waiting for approval, which a new one simply replaces.
    const held = stateOf()
    const replacing = !!held?.tunnel_id
    // A running helper that says it `supersedes` pairs on keys of its own,
    // keeps the old pairing until the new one lands, and then tells the gateway
    // the old tunnel was superseded, so the folder stays and a pairing that
    // fails changes nothing. Any other helper (one from before, or none
    // running to say) has the folder taken down first.
    const inPlace = replacing && held.supersedes === '1' && toStatus(recovery.service(), held, isServing).helper !== null
    const agreed = await consent(() => confirm(win, new URL(url).host, account(), { replacing }))
    if (!agreed) return failure('cancelled')

    const signal = supersede()
    if (inPlace) {
      // Its helper is the one to pair, so an item a restart has away comes back.
      recovery.standDown()
      return pairInPlace(url, signal)
    }
    return pairAfterTeardown(url, signal, replacing)
  }

  /**
   * Over a running helper that supersedes pairings itself. It keeps the old
   * pairing when a new one fails, and gives one up before this wait does, so
   * only an ask it never claimed is left to take back. The Mac is then as it
   * was: not replaced, which the page leaves alone rather than turning the
   * other account's pairing off.
   */
  async function pairInPlace(url, signal) {
    const id = ask(url)
    if (!id) return failure('not_replaced')
    const ended = await turnOn(id, signal)
    if (!ended.error || stillPending(ended, signal)) return settled(ended)
    fs.rmSync(path.join(dir, 'pairing'), { force: true })
    return failure('not_replaced', ended.message)
  }

  /**
   * Over any other helper, one from before `supersedes` or none running to
   * say: the old pairing is taken down first, and a pairing that does not
   * finish is undone. It can go once every helper supersedes.
   */
  async function pairAfterTeardown(url, signal, replacing) {
    // Only now, after the yes. Turning the old pairing off any earlier would
    // break the other account's computer even when this user cancels.
    const was = recovery.service()
    recovery.cancel()
    if (replacing) {
      const { unregistered, removed } = await teardown(signal)
      if (signal.aborted) return failure('not_started')
      // An old pairing that could not be taken down whole is left running as it
      // was, not half undone: still on if the item would not go, and back on if
      // only its folder would not.
      if (!removed) {
        if (unregistered && was !== 'off') setLoginItem(true)
        return failure('not_replaced')
      }
    }
    const id = ask(url)
    if (!id) return failure('not_started')
    const ended = await turnOn(id, signal)
    if (!ended.error || stillPending(ended, signal)) return settled(ended)
    await teardown(signal)
    return failure(ended.error, ended.message)
  }

  /** Writes the ask for the helper under a new id; null when it could not be written. */
  function ask(url) {
    const id = randomBytes(16).toString('hex')
    try {
      writePairing(dir, url, id)
      return id
    } catch (err) {
      console.error(`[remote] could not write the pairing: ${err.code || err.message}`)
      return null
    }
  }

  // One waiting for approval keeps its file: once the user allows the item,
  // the helper starts, finds it, and pairs. A superseded one is the newer
  // call's to settle. Anything else that did not finish is undone.
  const stillPending = (ended, signal) => ended.error === 'needs_approval' || signal.aborted

  const settled = (ended) => (ended.error ? failure(ended.error, ended.message) : { ok: true, status: status() })

  async function enable(scriptUrl, { win } = {}) {
    enabling += 1
    try {
      return await pair(scriptUrl, win)
    } finally {
      enabling -= 1
      notify()
    }
  }

  /**
   * Turn off a helper left on with nothing paired and nothing to pair. A
   * pairing outlives the enable that wrote it when macOS holds the item for
   * approval or the app quits mid-pairing, so when it then fails no caller is
   * left to undo it. A helper restarted since has forgotten the failure, so
   * this asks only what the folder still holds.
   */
  async function reconcile() {
    if (confirming || enabling || reconciling || service() !== 'on') return
    const state = stateOf()
    if (state?.tunnel_id || state?.pairing === 'running') return
    if (['paired', 'pairing', 'pairing.taken'].some((name) => fs.existsSync(path.join(dir, name)))) return
    reconciling = true
    try {
      console.warn('[remote] the helper is on with nothing paired; turning it off')
      await teardown(current.signal)
    } finally {
      reconciling = false
      notify()
    }
  }

  async function disable() {
    disabling += 1
    try {
      await teardown(supersede())
    } finally {
      disabling -= 1
      notify()
    }
    return status()
  }

  /** The menu's switch: the login item goes, D and the pairing in it stay. */
  function pause() {
    recovery.cancel()
    if (service() !== 'off') setLoginItem(false)
    notify()
    return status()
  }

  function resume() {
    recovery.standDown()
    if (service() === 'off') setLoginItem(true)
    if (service() === 'needs_approval') openLoginItems()
    notify()
    return status()
  }

  /**
   * Get remote control running again for a page, whatever stopped it: the
   * status it leaves. Nothing for a Mac not paired, nor while it is paired or
   * turned off, which settle the item themselves.
   */
  async function restart({ win } = {}) {
    if (enabling || disabling || !status().paired) return status()
    if (recovery.service() === 'off') {
      // Ended by a disable or a pairing agreed to in another window, whose own
      // work on the item and D may still be under way when the answer comes.
      const { signal } = current
      const agreed = await consent(() => confirmResume(win, account()))
      return agreed && !signal.aborted ? resume() : status()
    }
    if (service() !== 'needs_approval') await recovery.restart()
    if (service() === 'needs_approval') openLoginItems()
    return status()
  }

  /**
   * Poll for what the helper changed on its own, undo one left on unpaired, this
   * launch's included, and bring back one that is gone or out of date.
   */
  function watch(ms = MENU_POLL_MS) {
    if (timer) return
    const tick = () => {
      void reconcile()
      recovery.look(status())
      notify()
    }
    timer = setInterval(tick, ms)
    tick()
  }

  /** For the quit: a promise it waits on where a restart has the item away, which is put back first. */
  function unwatch() {
    clearInterval(timer)
    timer = null
    return recovery.close()
  }

  return { dir, status, enable, disable, restart, pause, resume, menuState: shownState, watch, unwatch, onStatus }
}

/**
 * The window asking, if it shows the app, else null.
 *
 * Gated like a connector flow: every page the shell renders gets the bridge,
 * and this one hands the Mac to a server. The console is refused too. It has no
 * reason to ask, and each page that can is one more page to trust. The frame is
 * asked too, since a document served with a sandboxing CSP keeps the app's URL
 * but runs as no origin, and a file the agent wrote can be served that way.
 */
function appWindowOf(event) {
  return appSenderWindow(event, {
    onRefuse: (win) => console.warn(`[remote] a request from '${forDisplay(win.webContents.getURL())}' is not the app's; refusing`),
  })
}

function registerIpc(remote) {
  ipcMain.handle('shell:remote-control-status', (event) => (appWindowOf(event) ? remote.status() : null))

  ipcMain.handle('shell:remote-control-enable', (event, scriptUrl) => {
    const win = appWindowOf(event)
    return win ? remote.enable(scriptUrl, { win }) : null
  })

  ipcMain.handle('shell:remote-control-disable', (event) => (appWindowOf(event) ? remote.disable() : null))

  ipcMain.handle('shell:remote-control-restart', (event) => {
    const win = appWindowOf(event)
    return win ? remote.restart({ win }) : null
  })
}

module.exports = { createRemoteControl, registerIpc, writePairing, helperDir, SERVICE_NAME, LOGIN_ITEMS_URL }
