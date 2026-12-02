'use strict'

const childProcess = require('node:child_process')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')

const { pollUntil } = require('../poll')
const { freePort: loopbackPort } = require('../ports')
const { toParam } = require('./cookies')

// Google's sign-in refuses an embedded browser, which the tabs are. The person
// signs in in their own Chrome-family browser instead, on a profile made for
// that one sign-in, and the cookies Google sets there are carried into the
// tabs' session. That browser runs with its DevTools port on loopback, so its
// cookies are read already decrypted, whatever key its version keeps them
// under. Nothing attaches to its pages and it runs without the automation
// switch, so Google meets the browser it expects.

// In the order the computer's runtime prefers them (browser_runtime/browsers.py).
const MAC_BROWSERS = [
  'Google Chrome.app/Contents/MacOS/Google Chrome',
  'Chromium.app/Contents/MacOS/Chromium',
  'Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  'Brave Browser.app/Contents/MacOS/Brave Browser',
]

// No continue: the browser is closed the moment the person is signed in, and
// the tab goes on to where its own sign-in was taking it.
const SIGNIN_URL = 'https://accounts.google.com/ServiceLogin'

const GOOGLE_SIGNIN_PATHS = ['/v3/signin', '/signin', '/ServiceLogin', '/AccountChooser', '/InteractiveLogin']

// Google's own sites, where its sign-in leaves cookies: google.<tld> and youtube.com.
const GOOGLE_DOMAIN = /^(?:.*\.)?(?:google|youtube)\.(?:com|[a-z]{2}|co\.[a-z]{2}|com\.[a-z]{2})$/
// Set once the account is signed in, never during the sign-in itself.
const SIGNED_IN_NAMES = new Set(['SID', '__Secure-1PSID'])

const POLL_MS = 1500
const PORT_WAIT_MS = 20_000
const GIVE_UP_MS = 15 * 60_000
const EXIT_WAIT_MS = 10_000
const CALL_MS = 5000
// Polls in a row with no window before the person counts as having closed it:
// a Mac browser keeps running with none.
const WINDOWLESS_POLLS = 2

function findBrowser({ homes = ['/Applications', path.join(os.homedir(), 'Applications')], access = fs.accessSync } = {}) {
  for (const app of MAC_BROWSERS) {
    for (const home of homes) {
      const candidate = path.join(home, app)
      try {
        access(candidate, fs.constants.X_OK)
        return candidate
      } catch {
        // Not here.
      }
    }
  }
  return null
}

/** Whether `url` is Google's sign-in, which the tab offers to do in the person's own browser. */
function needsChrome(url) {
  try {
    const u = new URL(url)
    return u.protocol === 'https:' && u.hostname === 'accounts.google.com'
      && GOOGLE_SIGNIN_PATHS.some((p) => u.pathname === p || u.pathname.startsWith(`${p}/`))
  } catch {
    return false
  }
}

const isGoogle = (cookie) => GOOGLE_DOMAIN.test(String(cookie?.domain || '').replace(/^\./, '').toLowerCase())

const signedIn = (cookies) => cookies.some((c) => SIGNED_IN_NAMES.has(c.name) && String(c.domain).replace(/^\./, '') === 'google.com')

/** Google's cookies of `cookies` (CDP's `Network.Cookie`), as `CookieParam`s that land as they were. */
const googleCookies = (cookies) => cookies.filter(isGoogle).map(toParam)

/** Where a Google sign-in page sends the browser once signed in, when it names an address. */
function continueOf(url) {
  try {
    const next = new URL(new URL(url).searchParams.get('continue') || '')
    return next.protocol === 'https:' || next.protocol === 'http:' ? next.href : null
  } catch {
    return null
  }
}

/** A browser-level DevTools connection: `call` and `close`, nothing that listens to a page. */
function connectCdp(url, { WebSocketImpl = globalThis.WebSocket, timeoutMs = CALL_MS } = {}) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocketImpl(url)
    const pending = new Map()
    let next = 1
    const fail = (err) => {
      for (const p of pending.values()) p.reject(err)
      pending.clear()
    }
    const opening = setTimeout(() => {
      reject(new Error('DevTools did not answer'))
      try { ws.close() } catch { /* already gone */ }
    }, timeoutMs)
    ws.onopen = () => {
      clearTimeout(opening)
      resolve({
        call(method, params = {}) {
          if (ws.readyState !== 1) return Promise.reject(new Error('DevTools closed'))
          const id = next++
          return new Promise((res, rej) => {
            const timer = setTimeout(() => { pending.delete(id); rej(new Error(`${method} timed out`)) }, timeoutMs)
            pending.set(id, {
              resolve: (v) => { clearTimeout(timer); res(v) },
              reject: (e) => { clearTimeout(timer); rej(e) },
            })
            ws.send(JSON.stringify({ id, method, params }))
          })
        },
        close() {
          try { ws.close() } catch { /* already gone */ }
        },
      })
    }
    ws.onerror = () => {
      clearTimeout(opening)
      reject(new Error('DevTools refused the connection'))
      fail(new Error('DevTools closed'))
    }
    ws.onclose = () => fail(new Error('DevTools closed'))
    ws.onmessage = (event) => {
      let msg
      try { msg = JSON.parse(String(event.data)) } catch { return }
      const p = pending.get(msg.id)
      if (!p) return
      pending.delete(msg.id)
      if (msg.error) p.reject(new Error(msg.error.message || 'DevTools error'))
      else p.resolve(msg.result || {})
    }
  })
}

/**
 * The browser's DevTools address on `port`, or null while nothing answers there.
 * A browser given its port outright writes no DevToolsActivePort file, so it is
 * asked.
 */
async function browserSocket(port, fetchImpl = fetch) {
  try {
    const res = await fetchImpl(`http://127.0.0.1:${port}/json/version`, { signal: AbortSignal.timeout(CALL_MS) })
    if (!res.ok) return null
    const url = (await res.json())?.webSocketDebuggerUrl
    return typeof url === 'string' && url.startsWith(`ws://127.0.0.1:${port}/devtools/browser/`) ? url : null
  } catch {
    return null
  }
}

/**
 * One sign-in at a time. `open()` starts the browser and answers at once; the
 * sign-in ends when the person is signed in, closes its window or quits it, or
 * after fifteen minutes, and `onDone` is handed Google's cookies (none when they
 * did not sign in). `onState` hears `'open'` while it runs and null after.
 */
function createChromeSignin({
  profileRoot,
  find = findBrowser,
  spawn = childProcess.spawn,
  home = () => os.userInfo().homedir,
  freePort = loopbackPort,
  locate = browserSocket,
  connect = connectCdp,
  // The pause between polls, for a test to run them at once. The waits are on
  // a monotonic clock (poll.js), so a Mac that slept through the sign-in does
  // not give up the moment it wakes.
  wait,
  onState = () => {},
  log = console,
} = {}) {
  let current = null

  async function run(job, onDone) {
    let cookies = []
    let cdp = null
    try {
      const running = () => !job.exited && !job.cancelled
      let url = null
      await pollUntil(async () => Boolean(url = await locate(job.port)), { ms: PORT_WAIT_MS, every: 100, alive: running, wait })
      if (url) cdp = await connect(url)
      let windowless = 0
      if (cdp) {
        await pollUntil(async () => {
          // Windows first: a Mac browser with none left has no cookies to read.
          const { targetInfos } = await cdp.call('Target.getTargets')
          const pages = Array.isArray(targetInfos) ? targetInfos.filter((t) => t.type === 'page') : []
          windowless = pages.length ? 0 : windowless + 1
          if (windowless >= WINDOWLESS_POLLS) return true
          if (!pages.length) return false
          const read = (await cdp.call('Storage.getCookies')).cookies
          if (!Array.isArray(read) || !signedIn(read)) return false
          cookies = googleCookies(read)
          return true
        }, { ms: GIVE_UP_MS, every: POLL_MS, alive: running, wait })
      }
    } catch (err) {
      // The person quit the browser, which takes its DevTools with it.
      if (!job.exited) log.warn?.(`[browser] the sign-in browser stopped answering: ${err.message}`)
    }
    if (job.cancelled) {
      cdp?.close()
      return
    }
    if (cdp) {
      await cdp.call('Browser.close').catch(() => {})
      cdp.close()
    }
    await pollUntil(() => job.exited, { ms: EXIT_WAIT_MS, every: 100, wait })
    if (!job.exited) job.child.kill('SIGKILL')
    fs.rm(job.dir, { recursive: true, force: true, maxRetries: 3 }, () => {})
    // Cancelled while its browser closed: the slot may be a newer sign-in's, and
    // these cookies are for an app that is quitting.
    if (current !== job) return
    current = null
    onState(null)
    try {
      await onDone(cookies)
    } catch (err) {
      log.warn?.(`[browser] could not carry the sign-in into the tabs: ${err.message}`)
    }
  }

  /** Answers `{ ok }`, or `{ ok: false, reason: 'no_chrome' }` on a Mac with no Chrome-family browser. */
  async function open({ onDone }) {
    if (current) return { ok: true }
    const exe = find()
    if (!exe) return { ok: false, reason: 'no_chrome' }
    // Held before the first wait, so a second press starts nothing.
    const job = { child: null, dir: null, port: null, exited: false, cancelled: false }
    current = job
    try {
      // Google refuses the sign-in in a browser started with
      // --remote-debugging-port=0 and accepts the same browser on a port
      // named outright, so the port is picked here.
      const port = job.port = await freePort()
      // Cancelled while the port was picked: nothing is started for it to clean up.
      if (job.cancelled) return { ok: false, reason: 'failed' }
      const root = profileRoot()
      fs.mkdirSync(root, { recursive: true })
      job.dir = fs.mkdtempSync(path.join(root, 'chrome-signin-'))
      // The browser finds the person's login keychain through HOME, and without
      // it cannot encrypt its profile, so it runs under the account's own home
      // whatever HOME this app was started with.
      job.child = spawn(exe, [
        `--user-data-dir=${job.dir}`,
        `--remote-debugging-port=${port}`,
        '--no-first-run',
        '--no-default-browser-check',
        '--new-window',
        SIGNIN_URL,
      ], { stdio: 'ignore', env: { ...process.env, HOME: home() } })
    } catch (err) {
      if (job.dir) fs.rm(job.dir, { recursive: true, force: true }, () => {})
      current = null
      log.warn?.(`[browser] could not start the sign-in browser: ${err.message}`)
      return { ok: false, reason: 'failed' }
    }
    const { child } = job
    child.once('exit', () => { job.exited = true })
    child.once('error', (err) => {
      job.exited = true
      log.warn?.(`[browser] the sign-in browser failed: ${err.message}`)
    })
    onState('open')
    run(job, onDone)
    return { ok: true }
  }

  /**
   * Ends a sign-in in progress at once, for an app that is quitting: Chrome
   * would outlive it, its DevTools port still open, and nothing would remove
   * its profile. Synchronous, since the process leaves right after; the
   * browser is killed rather than closed so it is not writing to the profile
   * as it goes. It is only ever the throwaway browser on its own profile.
   */
  function cancel() {
    const job = current
    if (!job) return
    job.cancelled = true
    current = null
    if (job.child && !job.exited) {
      try { job.child.kill('SIGKILL') } catch {}
    }
    if (job.dir) {
      try { fs.rmSync(job.dir, { recursive: true, force: true }) } catch {}
    }
  }

  return { open, cancel, isOpen: () => Boolean(current) }
}

module.exports = {
  createChromeSignin, findBrowser, googleCookies, continueOf, signedIn, needsChrome, connectCdp, browserSocket, SIGNIN_URL,
}
