'use strict'

// Google's sign-in, which refuses the app's tabs, done in the person's own
// browser and carried back into the tabs (browserHost/googleSignin.js).

const { test, describe, after } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const { EventEmitter } = require('node:events')

const { cleanup, tempDir } = require('./helpers')
const {
  createChromeSignin, findBrowser, googleCookies, continueOf, signedIn, needsChrome, browserSocket, SIGNIN_URL,
} = require('../src/browserHost/googleSignin.js')
const { fromCdp } = require('../src/browserHost/cookies.js')

after(cleanup)

const quiet = { log() {}, warn() {} }
const cookie = (name, domain, extra = {}) => ({ name, value: `${name}-v`, domain, path: '/', expires: 2e9, secure: true, ...extra })
const SIGNED_IN = [cookie('SID', '.google.com'), cookie('__Host-GAPS', 'accounts.google.com', { httpOnly: true }), cookie('PREF', '.youtube.com'), cookie('other', '.example.com')]

/**
 * The person's browser as the sign-in meets it: started with its arguments,
 * writing its DevTools address once up, and answering the calls made there
 * with its cookies and windows, as the test moves them along.
 */
class FakeBrowser {
  constructor() {
    this.cookies = []
    this.pages = 1
    this.calls = []
    this.spawned = []
    this.child = null
  }

  spawn = (exe, args, options) => {
    this.spawned.push({ exe, args, env: options?.env })
    const child = new EventEmitter()
    child.killed = []
    child.kill = (signal) => { child.killed.push(signal); this.exit() }
    this.child = child
    this.dir = args.find((a) => a.startsWith('--user-data-dir=')).slice('--user-data-dir='.length)
    return child
  }

  connect = async (url) => {
    this.url = url
    return {
      call: async (method) => {
        this.calls.push(method)
        if (this.gone) throw new Error('DevTools closed')
        if (method === 'Storage.getCookies') return { cookies: this.cookies }
        if (method === 'Target.getTargets') return { targetInfos: Array.from({ length: this.pages }, () => ({ type: 'page' })) }
        if (method === 'Browser.close') setImmediate(() => this.exit())
        return {}
      },
      close() {},
    }
  }

  exit() {
    if (this.exited) return
    this.exited = true
    this.gone = true
    this.child.emit('exit', 0)
  }
}

/** A sign-in on `browser`, its waits run at once, answering what `onDone` got. */
function signinOn(browser, { find = () => '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', root = tempDir('la-signin-'), onPoll = () => {} } = {}) {
  const states = []
  let polls = 0
  let finished
  const done = new Promise((resolve) => { finished = resolve })
  const signin = createChromeSignin({
    profileRoot: () => root,
    find,
    spawn: browser.spawn,
    home: () => '/Users/someone',
    freePort: async () => 45123,
    locate: async (port) => `ws://127.0.0.1:${port}/devtools/browser/abc`,
    connect: browser.connect,
    wait: async (ms) => {
      if (ms > 100) onPoll(++polls)
      await new Promise((resolve) => setImmediate(resolve))
    },
    onState: (state) => states.push(state),
    log: quiet,
  })
  return { signin, states, root, done, onDone: (cookies) => finished(cookies) }
}

describe("Google's sign-in in the person's own browser", () => {
  test('opens their browser on a profile of its own, with DevTools on a port it names and no automation switch', async () => {
    const browser = new FakeBrowser()
    const run = signinOn(browser, { onPoll: (n) => { if (n === 2) browser.cookies = SIGNED_IN } })
    assert.deepEqual(await run.signin.open({ onDone: run.onDone }), { ok: true })
    const [{ exe, args, env }] = browser.spawned
    assert.match(exe, /Google Chrome$/)
    // Under the account's own home, where its login keychain is.
    assert.equal(env.HOME, '/Users/someone')
    // Google refuses the sign-in in a browser started on port 0.
    assert.ok(args.includes('--remote-debugging-port=45123'), args.join(' '))
    assert.equal(args.at(-1), SIGNIN_URL)
    assert.ok(!args.some((a) => /automation|headless|mock-keychain|password-store/.test(a)), args.join(' '))
    assert.ok(browser.dir.startsWith(path.join(run.root, 'chrome-signin-')))
    await run.done
    assert.equal(browser.url, 'ws://127.0.0.1:45123/devtools/browser/abc')
  })

  test('closes the browser once signed in, hands on only Google\'s cookies and removes the profile', async () => {
    const browser = new FakeBrowser()
    const run = signinOn(browser, { onPoll: (n) => { if (n === 3) browser.cookies = SIGNED_IN } })
    run.signin.open({ onDone: run.onDone })
    assert.equal(run.signin.isOpen(), true)
    const got = await run.done
    assert.deepEqual(got.map((c) => c.name).sort(), ['PREF', 'SID', '__Host-GAPS'])
    assert.ok(browser.calls.includes('Browser.close'))
    assert.deepEqual(run.states, ['open', null])
    assert.equal(run.signin.isOpen(), false)
    // The removal runs in the background: waited for, up to a deadline.
    for (let i = 0; i < 200 && fs.existsSync(browser.dir); i += 1) await new Promise((resolve) => setTimeout(resolve, 10))
    assert.equal(fs.existsSync(browser.dir), false, 'the sign-in profile was left behind')
  })

  test('ends with nothing when the person closes its window or quits it unsigned', async () => {
    const closed = new FakeBrowser()
    const one = signinOn(closed, { onPoll: () => { closed.pages = 0 } })
    one.signin.open({ onDone: one.onDone })
    assert.deepEqual(await one.done, [])
    assert.ok(closed.calls.includes('Browser.close'), 'a Mac browser with no window was left running')

    const quit = new FakeBrowser()
    const two = signinOn(quit, { onPoll: () => quit.exit() })
    two.signin.open({ onDone: two.onDone })
    assert.deepEqual(await two.done, [])
  })

  test('ends at once for an app that quits mid sign-in: the browser killed, its profile gone, nothing handed on', async () => {
    const browser = new FakeBrowser()
    let handed = false
    const run = signinOn(browser)
    run.signin.open({ onDone: () => { handed = true } })
    await new Promise((resolve) => setImmediate(resolve))
    assert.ok(fs.existsSync(browser.dir))
    run.signin.cancel()
    // Before the process could leave: nothing here may wait.
    assert.deepEqual(browser.child.killed, ['SIGKILL'])
    assert.equal(fs.existsSync(browser.dir), false, 'the sign-in profile was left behind')
    assert.equal(run.signin.isOpen(), false)
    await new Promise((resolve) => setTimeout(resolve, 50))
    assert.equal(handed, false)
    assert.ok(!browser.calls.includes('Browser.close'))
    run.signin.cancel()
  })

  test('cancelled while its browser closes, it hands nothing on and says nothing of the slot', async () => {
    const browser = new FakeBrowser()
    browser.cookies = SIGNED_IN
    const connect = browser.connect
    let release
    const closing = new Promise((resolve) => { release = resolve })
    let asked
    const askedToClose = new Promise((resolve) => { asked = resolve })
    browser.connect = async (url) => {
      const cdp = await connect(url)
      return {
        ...cdp,
        call: async (method) => {
          if (method === 'Browser.close') {
            asked()
            await closing
          }
          return cdp.call(method)
        },
      }
    }
    let handed = false
    const run = signinOn(browser)
    let timer
    try {
      await run.signin.open({ onDone: () => { handed = true } })
      // Bounded, since the sign-in's own deadline runs on the real clock.
      await Promise.race([askedToClose, new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('the sign-in never asked its browser to close')), 2000)
      })])
      run.signin.cancel()
      release()
      await new Promise((resolve) => setTimeout(resolve, 50))
      assert.equal(handed, false, "a cancelled sign-in's cookies were handed on")
      assert.deepEqual(run.states, ['open'], 'a cancelled sign-in published a state over the slot')
    } finally {
      clearTimeout(timer)
      run.signin.cancel()
      release()
    }
  })

  test('cancelled while it picks a port, it starts no browser and makes no profile', async () => {
    const browser = new FakeBrowser()
    const root = tempDir('la-signin-')
    let give
    const signin = createChromeSignin({
      profileRoot: () => root,
      find: () => '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
      spawn: browser.spawn,
      freePort: () => new Promise((resolve) => { give = resolve }),
      log: quiet,
    })
    const opening = signin.open({ onDone() {} })
    signin.cancel()
    give(45123)
    assert.deepEqual(await opening, { ok: false, reason: 'failed' })
    assert.equal(browser.spawned.length, 0, 'a cancelled sign-in started a browser')
    assert.deepEqual(fs.readdirSync(root), [], 'a cancelled sign-in made a profile')
  })

  test('runs one at a time, and answers no_chrome on a Mac without a Chrome-family browser', async () => {
    const browser = new FakeBrowser()
    const run = signinOn(browser, { onPoll: (n) => { if (n === 2) browser.cookies = SIGNED_IN } })
    const first = run.signin.open({ onDone: run.onDone })
    assert.deepEqual(await run.signin.open({ onDone: run.onDone }), { ok: true })
    await first
    assert.equal(browser.spawned.length, 1)
    await run.done

    const none = signinOn(new FakeBrowser(), { find: () => null })
    assert.deepEqual(await none.signin.open({ onDone: none.onDone }), { ok: false, reason: 'no_chrome' })
    assert.deepEqual(fs.readdirSync(none.root), [])
  })

  test('answers failed and frees its slot when no port can be had', async () => {
    const browser = new FakeBrowser()
    const root = tempDir('la-signin-')
    const signin = createChromeSignin({
      profileRoot: () => root,
      find: () => '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
      spawn: browser.spawn,
      freePort: async () => { throw new Error('no port') },
      log: quiet,
    })
    assert.deepEqual(await signin.open({ onDone() {} }), { ok: false, reason: 'failed' })
    assert.equal(signin.isOpen(), false)
    assert.equal(browser.spawned.length, 0)
  })

  test("is signed in only on Google's account cookies, never on one set during the sign-in", () => {
    assert.equal(signedIn([cookie('__Host-GAPS', 'accounts.google.com'), cookie('NID', '.google.com')]), false)
    assert.equal(signedIn([cookie('SID', '.google.evil.com')]), false)
    assert.equal(signedIn([cookie('__Secure-1PSID', '.google.com')]), true)
  })

  test("keeps each of Google's cookies as it was: host-only by URL, a domain one by its domain", () => {
    const kept = googleCookies([
      ...SIGNED_IN, cookie('x', '.google.co.uk'), cookie('y', '.google.evil.com'), cookie('z', 'notgoogle.com'),
    ])
    assert.deepEqual(kept.map((c) => c.name), ['SID', '__Host-GAPS', 'PREF', 'x'])
    const [sid, gaps] = kept.map(fromCdp)
    assert.equal(sid.domain, '.google.com')
    assert.equal(sid.url, 'https://google.com/')
    assert.equal(gaps.domain, undefined, 'a __Host- cookie given a Domain is refused')
    assert.equal(gaps.url, 'https://accounts.google.com/')
    assert.equal(gaps.httpOnly, true)
  })

  test('a Google sign-in page is told apart from the rest of Google', () => {
    for (const url of ['https://accounts.google.com/signin', 'https://accounts.google.com/ServiceLogin?x=1',
      'https://accounts.google.com/AccountChooser', 'https://accounts.google.com/InteractiveLogin/x', 'https://accounts.google.com/v3/signin/challenge/pwd']) {
      assert.equal(needsChrome(url), true, url)
    }
    for (const url of ['https://accounts.google.com/', 'https://myaccount.google.com/signin', 'https://www.google.com/signin',
      'https://accounts.google.com/signinx', 'http://accounts.google.com/signin', 'not a url']) {
      assert.equal(needsChrome(url), false, url)
    }
  })

  test('the tab goes on to where its own sign-in was taking it', () => {
    const next = 'https://mail.google.com/mail/u/0/'
    assert.equal(continueOf(`https://accounts.google.com/v3/signin/identifier?continue=${encodeURIComponent(next)}&flowName=x`), next)
    assert.equal(continueOf('https://accounts.google.com/v3/signin/identifier'), null)
    assert.equal(continueOf('https://accounts.google.com/ServiceLogin?continue=javascript:alert(1)'), null)
  })

  test('asks the named port for the browser\'s DevTools address, and takes only its own', async () => {
    const answer = (body, ok = true) => async () => ({ ok, json: async () => body })
    assert.equal(await browserSocket(9222, async () => { throw new Error('refused') }), null)
    assert.equal(await browserSocket(9222, answer({}, false)), null)
    assert.equal(await browserSocket(9222, answer({ webSocketDebuggerUrl: 'ws://127.0.0.1:9333/devtools/browser/a' })), null)
    assert.equal(await browserSocket(9222, answer({ webSocketDebuggerUrl: 'ws://127.0.0.1:9222/devtools/browser/a' })), 'ws://127.0.0.1:9222/devtools/browser/a')
  })

  test("finds the person's browser in the runtime's order, in either Applications folder", () => {
    const home = tempDir('la-apps-')
    const homes = ['/nowhere', home]
    assert.equal(findBrowser({ homes }), null)
    const edge = path.join(home, 'Microsoft Edge.app/Contents/MacOS/Microsoft Edge')
    fs.mkdirSync(path.dirname(edge), { recursive: true })
    fs.writeFileSync(edge, '', { mode: 0o755 })
    assert.equal(findBrowser({ homes }), edge)
    const chrome = path.join(home, 'Google Chrome.app/Contents/MacOS/Google Chrome')
    fs.mkdirSync(path.dirname(chrome), { recursive: true })
    fs.writeFileSync(chrome, '', { mode: 0o755 })
    assert.equal(findBrowser({ homes }), chrome)
  })
})
