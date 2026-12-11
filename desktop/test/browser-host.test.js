'use strict'

// The agent's browser on this Mac (browserHost/): the tabs' session, the tabs,
// the tab as the person sees it, the record the computer's runtime reads, and a
// launch that hosts the browser and opens nothing.

const { test, describe, after, mock } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const { EventEmitter } = require('node:events')

const {
  cleanup, tempDir, electronStub, windows, emitApp, menubarWindow, readyShell, loadShell, focusOrder, ipcHandlers, from,
  baseWindows, sessions, FakeViewContents, ipcListeners,
} = require('./helpers')

const record = require('../src/browserHost/record.js')
const { createProfile, isBrowserSession, browserUserAgent, PERSIST_PARTITION } = require('../src/browserHost/profile.js')
const { createHost } = require('../src/browserHost/host.js')
const { createView } = require('../src/browserHost/view.js')
const { createBrowserHost, BROWSER_HOST_FLAG, validBounds } = require('../src/browserHost/index.js')
const { toCdp, fromCdp, toParam } = require('../src/browserHost/cookies.js')

after(cleanup)

const tick = () => new Promise((resolve) => setImmediate(resolve))

/**
 * `barrier`, which `op` should pass on its way. Fails once `op` ends or rejects
 * first, or after `ms`, rather than hang the run on a barrier never reached.
 */
function reach(barrier, op, what, ms = 2000) {
  let timer
  return Promise.race([
    barrier,
    op.then(() => { throw new Error(`${what} was never reached`) }),
    new Promise((_, fail) => { timer = setTimeout(() => fail(new Error(`${what} was not reached in ${ms} ms`)), ms) }),
  ]).finally(() => clearTimeout(timer))
}

const quiet = { log() {}, warn() {} }

/** The tabs on a session of their own, and the person's view of them. */
function browser({ describePage, platform } = {}) {
  const profile = createProfile({ log: quiet })
  const host = createHost({ profile, describePage, log: quiet })
  const view = createView({ host, log: quiet, platform })
  return { profile, host, view }
}

/** A main window as the shell makes one, at a zoom. */
function appWindow(zoom = 1) {
  const win = new electronStub.BrowserWindow({})
  win.webContents.zoomFactor = zoom
  return win
}

/** The view a tab is drawn in, wherever it is now. */
const viewOf = (id) => [...baseWindows, ...windows].flatMap((w) => w.contentView?.children || [])
  .find((v) => v.webContents.devtoolsId === id)

/**
 * One CDP command over the gate at `url`: its result, or a rejection for an
 * error reply, a socket that closes first, or no reply in time.
 */
function cdp(url, method, params = {}, ms = 2000) {
  return new Promise((resolve, reject) => {
    const sock = new WebSocket(url)
    let settled = false
    const finish = (err, result) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      sock.close()
      if (err) reject(err)
      else resolve(result)
    }
    const timer = setTimeout(() => finish(new Error(`no reply to ${method}`)), ms)
    sock.onerror = () => finish(new Error('connect failed'))
    sock.onclose = () => finish(new Error(`the gate closed before answering ${method}`))
    sock.onopen = () => sock.send(JSON.stringify({ id: 1, method, params }))
    sock.onmessage = (m) => {
      const msg = JSON.parse(m.data)
      if (msg.id !== 1) return
      if (msg.error) finish(new Error(`${method}: ${msg.error.message} (${msg.error.code})`))
      else finish(null, msg.result)
    }
  })
}

describe('the host record', () => {
  test('is written whole, 0600, and only into a folder that exists', () => {
    const dir = tempDir('la-helper-')
    assert.equal(record.write(dir, { pid: 11, port: 4000, token: 'tok' }), true)
    assert.equal(fs.statSync(record.recordPath(dir)).mode & 0o777, 0o600)
    assert.equal(fs.readFileSync(record.recordPath(dir), 'utf8'), 'version=1\npid=11\nport=4000\ntoken=tok\n')
    assert.deepEqual(fs.readdirSync(dir), ['browser-host'], 'a staged file was left behind')

    const gone = path.join(dir, 'missing')
    assert.equal(record.write(gone, { pid: 11, port: 4000, token: 'tok' }), false)
    assert.equal(fs.existsSync(gone), false, 'the record brought back a folder remote control removed')
  })

  test('is removed on quit only while it still names this process', () => {
    const dir = tempDir('la-helper-')
    record.write(dir, { pid: 22, port: 1, token: 't' })
    assert.equal(record.remove(dir, 11), false)
    assert.ok(fs.existsSync(record.recordPath(dir)), "another launch's record was taken away")
    assert.equal(record.remove(dir, 22), true)
    assert.equal(fs.existsSync(record.recordPath(dir)), false)
  })

  test('a record whose process is gone, or whose port is closed, is not live', async () => {
    assert.equal(await record.isLive({ pid: '999999999', port: '1' }), false)
    // A port this test listened on and closed, not one it hopes nothing holds.
    const closed = await new Promise((resolve) => {
      const server = require('node:net').createServer().listen(0, '127.0.0.1', () => {
        const { port } = server.address()
        server.close(() => resolve(port))
      })
    })
    assert.equal(await record.isLive({ pid: String(process.pid), port: String(closed) }), false)
    assert.equal(record.newToken().length, 43)
  })
})

describe("the tabs' session", () => {
  test('follows the sign-in choice for the tabs opened after it, newest revision first', async () => {
    const { host } = browser()
    const partitionOf = (id) => viewOf(id).options.webPreferences.session.partition
    await host.setChoices({ signins: true, revision: 3 })
    const kept = await host.createTab()
    await host.setChoices({ signins: false, revision: 2 })
    const stillKept = await host.createTab()
    assert.equal(partitionOf(kept), PERSIST_PARTITION)
    assert.equal(partitionOf(stillKept), PERSIST_PARTITION, 'an older revision overrode a newer one')
    assert.equal(host.tabs().length, 2)

    // Turning sign-ins off closes the tabs still on the kept profile first.
    await host.setChoices({ signins: false, revision: 4 })
    assert.deepEqual(host.tabs(), [], 'a tab went on writing to the kept profile after sign-ins were turned off')
    const fresh = await host.createTab()
    assert.notEqual(partitionOf(fresh), PERSIST_PARTITION)
  })

  test('after an erase, a choice numbered below the last one is taken', async () => {
    const { host } = browser()
    const partitionOf = (id) => viewOf(id).options.webPreferences.session.partition
    await host.setChoices({ signins: false, revision: 9 })
    await host.eraseSignins()
    // Another computer paired: its saves start lower.
    await host.setChoices({ signins: true, revision: 2 })
    assert.equal(partitionOf(await host.createTab()), PERSIST_PARTITION)
  })

  test('a tab asked for while a switch of the sign-ins closes the tabs opens after it, in the new session', async () => {
    const { host } = browser()
    const partitionOf = (id) => viewOf(id).options.webPreferences.session.partition
    await host.setChoices({ signins: true, revision: 1 })
    const old = await host.createTab()
    const oldView = viewOf(old)
    // The kept tab is slow to close.
    const close = oldView.webContents.close.bind(oldView.webContents)
    let closeNow
    oldView.webContents.close = () => { closeNow = close }
    const switching = host.setChoices({ signins: false, revision: 2 })
    const opening = host.createTab()
    assert.equal(oldView.webContents.openHandler({ url: 'https://b.example/', disposition: 'foreground-tab' }).action, 'deny',
      'a popup opened in the profile the switch is leaving')
    await tick()
    assert.deepEqual(host.tabs().map((t) => t.id), [old], 'a tab opened while the switch closed the tabs')
    closeNow()
    await switching
    const fresh = await opening
    assert.notEqual(partitionOf(fresh), PERSIST_PARTITION, 'a tab opened during the switch kept the sign-ins it turned off')
    assert.equal(viewOf(fresh).webContents.openHandler({ url: 'https://b.example/', disposition: 'foreground-tab' }).action, 'allow')
  })

  test('keeps one temporary session per browser: another setting saved leaves it, its last tab takes it', async () => {
    const { host } = browser()
    const partitionOf = (id) => viewOf(id).options.webPreferences.session.partition
    await host.setChoices({ signins: false, revision: 1 })
    const first = await host.createTab()
    const generation = host.generation()
    // Live view quality saved: a newer revision, the same sign-ins choice.
    await host.setChoices({ signins: false, revision: 2 })
    const second = await host.createTab()
    assert.equal(partitionOf(second), partitionOf(first), 'an unrelated save split the open browser across two sessions')
    assert.equal(host.generation(), generation)
    assert.equal(host.tabs().length, 2, 'an unrelated save closed the tabs')

    const was = partitionOf(first)
    const old = sessions.get(was)
    host.closeTab(first)
    assert.equal(host.generation(), generation, 'a browser lost its session with a tab still open')
    host.closeTab(second)
    assert.notEqual(host.generation(), generation)
    assert.ok(old.cleared.includes('all'), "the closed browser's sign-ins were left in memory")
    const next = await host.createTab()
    assert.notEqual(partitionOf(next), was, 'the next browser started signed in to the last one')
  })

  test('erasing the kept sign-ins closes the tabs first', async () => {
    const { host } = browser()
    await host.setChoices({ signins: true, revision: 1 })
    const id = await host.createTab()
    const ses = sessions.get(PERSIST_PARTITION)
    const clearedBefore = ses.cleared.length
    let openWhenCleared = null
    const clear = ses.clearStorageData.bind(ses)
    ses.clearStorageData = async (options) => {
      openWhenCleared = host.tab(id) !== null
      return clear(options)
    }
    const generation = host.generation()
    try {
      await host.eraseSignins()
    } finally {
      delete ses.clearStorageData
    }
    assert.equal(openWhenCleared, false, 'a page kept its sign-ins in memory past the erase')
    assert.deepEqual(ses.cleared.slice(clearedBefore), ['all', 'cache'])
    assert.notEqual(host.generation(), generation)
  })

  test('a switch of the sign-ins made during an erase opens no tab until the erase is done', async () => {
    const { host } = browser()
    await host.setChoices({ signins: true, revision: 1 })
    await host.createTab()
    const ses = sessions.get(PERSIST_PARTITION)
    let clearNow
    const clear = ses.clearStorageData.bind(ses)
    ses.clearStorageData = (options) => new Promise((resolve) => { clearNow = () => resolve(clear(options)) })
    try {
      const erasing = host.eraseSignins()
      for (let i = 0; i < 200 && !clearNow; i += 1) await tick()
      assert.ok(clearNow, 'the erase never cleared the kept profile')
      const switching = host.setChoices({ signins: false, revision: 2 })
      const opening = host.createTab()
      let opened = false
      opening.then(() => { opened = true })
      for (let i = 0; i < 20; i += 1) await tick()
      assert.equal(opened, false, 'a tab opened while the erase was still clearing the kept profile')
      clearNow()
      await erasing
      await switching
      await opening
      assert.equal(host.tabs().length, 1)
    } finally {
      clearNow?.()
      delete ses.clearStorageData
    }
  })

  test('keeps its own policy: one permission, and no others, fullscreen least of all', async () => {
    const { host } = browser()
    await host.createTab()
    const ses = [...sessions.values()].at(-1)
    const asked = (permission) => new Promise((resolve) => ses.requestHandler(null, permission, resolve, {}))
    assert.equal(await asked('clipboard-sanitized-write'), true)
    for (const permission of ['fullscreen', 'media', 'geolocation', 'notifications', 'openExternal', 'clipboard-read']) {
      assert.equal(await asked(permission), false, permission)
      assert.equal(ses.checkHandler(null, permission), false, permission)
    }
  })

  test('a tab that reaches fullscreen anyway leaves it, in the place the app gave it', async () => {
    const { host } = browser()
    const id = await host.createTab()
    const view = viewOf(id)
    view.setBounds({ x: 0, y: 0, width: 2560, height: 1600 })
    view.webContents.emit('enter-html-full-screen')
    assert.ok(view.webContents.ran.some((code) => code.includes('exitFullscreen')))
    assert.deepEqual(view.getBounds(), { x: 0, y: 0, width: 1280, height: 800 })

    // Parked tabs follow the size the person last saw, and leave fullscreen at it.
    host.setSize({ width: 1000, height: 750 })
    view.setBounds({ x: 0, y: 0, width: 2560, height: 1600 })
    view.webContents.emit('enter-html-full-screen')
    assert.deepEqual(view.getBounds(), { x: 0, y: 0, width: 1000, height: 750 })
  })

  test('saves a download only where the agent asked, never the Downloads folder, and reports it', async () => {
    const dir = tempDir('la-downloads-')
    const fallback = tempDir('la-app-downloads-')
    const profile = createProfile({ log: quiet, downloadsDir: () => fallback })
    const host = createHost({ profile, log: quiet })
    const events = []
    host.on('download', (method, params) => events.push([method, params]))
    await host.createTab()
    const ses = [...sessions.values()].at(-1)
    const download = (name) => {
      const item = new EventEmitter()
      Object.assign(item, {
        path: '', getSavePath() { return this.path }, setSavePath(p) { this.path = p },
        getFilename: () => name, getURL: () => `https://a.example/${name}`, getTotalBytes: () => 3, getReceivedBytes: () => 3,
        cancel() { this.emit('done', {}, 'cancelled') },
      })
      const event = { prevented: false, preventDefault() { this.prevented = true } }
      ses.emit('will-download', event, item)
      return { item, event }
    }

    // Nothing set yet: denied, and nothing written anywhere.
    const denied = download('drive-by.exe')
    assert.equal(denied.event.prevented, true)
    assert.deepEqual(events.map(([m, p]) => [m, p.state]), [['Browser.downloadWillBegin', undefined], ['Browser.downloadProgress', 'canceled']])

    events.length = 0
    host.setDownloadBehavior({ behavior: 'allowAndName', downloadPath: dir })
    const named = download('report.pdf')
    assert.equal(named.event.prevented, false)
    const guid = events[0][1].guid
    assert.equal(named.item.path, path.join(dir, guid))
    named.item.emit('done', {}, 'completed')
    assert.deepEqual(events.at(-1), ['Browser.downloadProgress', { guid, totalBytes: 3, receivedBytes: 3, state: 'completed', filePath: path.join(dir, guid) }])

    host.setDownloadBehavior({ behavior: 'allow', downloadPath: dir })
    assert.equal(download('report.pdf').item.path, path.join(dir, 'report.pdf'))
    host.setDownloadBehavior({ behavior: 'default' })
    assert.equal(download('a.csv').item.path, path.join(fallback, 'a.csv'))
    assert.throws(() => host.setDownloadBehavior({ behavior: 'allow', downloadPath: 'relative' }))

    // The browser closes: the next drops nothing until its own engine says where.
    host.setDownloadBehavior({ behavior: 'allow', downloadPath: dir })
    for (const tab of host.tabs()) viewOf(tab.id).webContents.close()
    assert.equal(host.tabs().length, 0)
    assert.equal(download('after-close.pdf').event.prevented, true)
  })

  test('two downloads of one name that begin before either file exists save to two files', async () => {
    const dir = tempDir('la-downloads-')
    const profile = createProfile({ log: quiet, downloadsDir: () => dir })
    const host = createHost({ profile, log: quiet })
    await host.createTab()
    const ses = [...sessions.values()].at(-1)
    const download = (name) => {
      const item = new EventEmitter()
      Object.assign(item, {
        path: '', getSavePath() { return this.path }, setSavePath(p) { this.path = p },
        getFilename: () => name, getURL: () => `https://a.example/${name}`, getTotalBytes: () => 3, getReceivedBytes: () => 0,
        cancel() { this.emit('done', {}, 'cancelled') },
      })
      ses.emit('will-download', { preventDefault() {} }, item)
      return item
    }
    host.setDownloadBehavior({ behavior: 'allow', downloadPath: dir })
    const first = download('report.pdf')
    const second = download('report.pdf')
    assert.equal(first.path, path.join(dir, 'report.pdf'))
    assert.equal(second.path, path.join(dir, 'report (1).pdf'), 'two downloads under way were handed one file')
    // A canceled one leaves no file, and gives its name back.
    first.emit('done', {}, 'cancelled')
    assert.equal(download('report.pdf').path, path.join(dir, 'report.pdf'))
    // On the Mac's default volume these name one file.
    assert.equal(download('Report.pdf').path, path.join(dir, 'Report (2).pdf'), 'two spellings of one file were handed it both')
    // It folds case in full, which lower case alone does not.
    assert.equal(download('ς.pdf').path, path.join(dir, 'ς.pdf'))
    assert.equal(download('σ.pdf').path, path.join(dir, 'σ (1).pdf'), 'two spellings of one file were handed it both')
    assert.equal(download('ß.pdf').path, path.join(dir, 'ß.pdf'))
    assert.equal(download('SS.pdf').path, path.join(dir, 'SS (1).pdf'), 'two spellings of one file were handed it both')
  })

  test('a download under way ends with the browser, an erase or a switch of the sign-ins', async () => {
    const dir = tempDir('la-downloads-')
    // Sessions of its own: the kept one is every test's, whose first profile alone hears its downloads.
    const own = { ...electronStub, session: { fromPartition: (p) => electronStub.session.fromPartition(`ending-downloads:${p}`) } }
    const profile = createProfile({ electron: own, log: quiet, downloadsDir: () => dir })
    const download = () => {
      const item = new EventEmitter()
      Object.assign(item, {
        path: '', state: 'progressing', getSavePath() { return this.path }, setSavePath(p) { this.path = p },
        getFilename: () => 'statement.pdf', getURL: () => 'https://bank.example/statement.pdf', getTotalBytes: () => 9, getReceivedBytes: () => 1,
        cancel() { this.state = 'cancelled'; this.emit('done', {}, 'cancelled') },
      })
      profile.session().emit('will-download', { preventDefault() {} }, item)
      return item
    }
    profile.setDownloadBehavior({ behavior: 'allow', downloadPath: dir })
    const closing = download()
    profile.browserClosed()
    assert.equal(closing.state, 'cancelled', 'a download went on past its browser')

    profile.setChoices({ signins: true, revision: 1 })
    profile.setDownloadBehavior({ behavior: 'allow', downloadPath: dir })
    const erased = download()
    await profile.eraseSignins()
    assert.equal(erased.state, 'cancelled', 'a download signed in to the kept profile went on past its erase')

    const switched = download()
    profile.setChoices({ signins: false, revision: 2 })
    assert.equal(switched.state, 'cancelled', 'a download went on in a profile the choice left')

    // Only those under way: one that ended is not touched again.
    const done = download()
    done.emit('done', {}, 'completed')
    profile.browserClosed()
    assert.equal(done.state, 'progressing')
  })

  test('an erase lets no cookie of a write under way land after it, and a write with no erase lands whole', async () => {
    const { host } = browser()
    await host.setChoices({ signins: true, revision: 1 })
    await host.createTab()
    const ses = sessions.get(PERSIST_PARTITION)
    const set = ses.cookies.set
    const google = [
      { name: 'SID', value: 'v', domain: '.google.com', path: '/', secure: true },
      { name: 'HSID', value: 'v', domain: '.google.com', path: '/', secure: true },
    ]
    let release
    try {
      let started
      const begun = new Promise((resolve) => { started = resolve })
      // Only the first write is held, so a run without the fix fails rather than hangs.
      let held = true
      ses.cookies.set = async (details) => {
        if (held) {
          held = false
          started()
          await new Promise((resolve) => { release = resolve })
        }
        return set(details)
      }
      const writing = host.setCookies(google)
      await reach(begun, writing, 'the first cookie write')
      const generation = host.generation()
      const erasing = host.eraseSignins()
      for (let i = 0; i < 200 && host.generation() === generation; i += 1) await tick()
      assert.notEqual(host.generation(), generation, 'the erase never marked the write stale')
      release()
      await erasing
      assert.equal(await writing, 1, 'a write went on past the erase')
      assert.deepEqual(ses.jar, [], 'a cookie landed after the erase')
    } finally {
      // Released here too, so a failed wait does not leave the write, and the erase behind it, hanging.
      release?.()
      ses.cookies.set = set
    }
    await host.createTab()
    assert.equal(await host.setCookies(google), 2)
    assert.deepEqual(ses.jar.map((c) => c.name), ['SID', 'HSID'])
    await host.eraseSignins()
  })

  test('a clear of the cookies lets no write begun before it land after it, and leaves a sign-in to come', async () => {
    const { host } = browser()
    await host.setChoices({ signins: true, revision: 1 })
    await host.createTab()
    const ses = sessions.get(PERSIST_PARTITION)
    const set = ses.cookies.set
    const google = [
      { name: 'SID', value: 'v', domain: '.google.com', path: '/', secure: true },
      { name: 'HSID', value: 'v', domain: '.google.com', path: '/', secure: true },
    ]
    let release
    try {
      let started
      const begun = new Promise((resolve) => { started = resolve })
      let held = true
      ses.cookies.set = async (details) => {
        if (held) {
          held = false
          started()
          await new Promise((resolve) => { release = resolve })
        }
        return set(details)
      }
      const writing = host.setCookies(google)
      await reach(begun, writing, 'the first cookie write')
      const generation = host.generation()
      let done = false
      const clearing = host.clearCookies().then(() => { done = true })
      for (let i = 0; i < 20; i += 1) await tick()
      assert.equal(done, false, 'the clear reported done with a write still under way')
      release()
      await clearing
      assert.equal(await writing, 1, 'a write went on past the clear')
      assert.deepEqual(ses.jar, [], 'a cookie landed after the clear')
      // What the tabs are signed in to is unchanged, so the person's sign-in still lands.
      assert.equal(host.generation(), generation)
    } finally {
      release?.()
      ses.cookies.set = set
    }
    assert.equal(await host.setCookies(google), 2)
    await host.eraseSignins()
  })

  test('an erase refuses a cookie write begun while it clears, so none outlives it', async () => {
    const { host } = browser()
    await host.setChoices({ signins: true, revision: 1 })
    await host.createTab()
    const ses = sessions.get(PERSIST_PARTITION)
    const clearCache = ses.clearCache
    let release
    try {
      let cleared
      const reached = new Promise((resolve) => { cleared = resolve })
      // Held past the clear of the storage, where a write would land for good.
      ses.clearCache = async function () {
        cleared()
        await new Promise((resolve) => { release = resolve })
        return clearCache.call(this)
      }
      const erasing = host.eraseSignins()
      await reach(reached, erasing, "the erase's clear of the cache")
      const taken = await host.setCookies([{ name: 'SID', value: 'v', domain: '.google.com', path: '/', secure: true }])
      release()
      await erasing
      assert.equal(taken, 0, 'a write begun during the erase was taken')
      assert.deepEqual(ses.jar, [], 'a cookie written during the erase outlived it')
    } finally {
      release?.()
      ses.clearCache = clearCache
    }
    assert.equal(await host.setCookies([{ name: 'SID', value: 'v', domain: '.google.com', path: '/', secure: true }]), 1)
    await host.eraseSignins()
  })

  test("takes a sign-in's cookies one by one", async () => {
    const { host } = browser()
    await host.createTab()
    const taken = await host.setCookies([
      { name: 'SID', value: 'v', domain: '.google.com', path: '/', secure: true, url: 'https://google.com/' },
      { name: 'nowhere', value: 'v' },
    ])
    assert.equal(taken, 1)
    assert.deepEqual((await host.getCookies()).map((c) => c.name), ['SID'])
  })

  test("says Chrome's own user agent, at the Chromium the app runs", () => {
    const electronDefault = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) '
      + 'LangAlpha/0.4.2 Chrome/146.0.7680.65 Electron/43.4.0 Safari/537.36'
    assert.equal(
      browserUserAgent(electronDefault, 'LangAlpha'),
      'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36',
    )
  })
})

describe('the tabs', () => {
  test('open on the park window, which paints but cannot be seen or clicked', async () => {
    baseWindows.length = 0
    const { host } = browser()
    const id = await host.createTab({ url: 'https://a.example/' })
    const [park] = baseWindows
    assert.equal(park.options.focusable, false)
    assert.equal(park.options.transparent, true)
    assert.deepEqual([park.options.width, park.options.height], [1, 1])
    assert.equal(park.ignoresMouse, true)
    assert.equal(park.hiddenInMissionControl, true)
    assert.equal(park.onAllWorkspaces, true)
    assert.equal(park.visible, true, 'a park window never shown does not paint')

    const [view] = park.contentView.children
    assert.deepEqual(view.getBounds(), { x: 0, y: 0, width: 1280, height: 800 })
    const prefs = view.options.webPreferences
    assert.equal(prefs.sandbox, true)
    assert.equal(prefs.contextIsolation, true)
    assert.equal(prefs.nodeIntegration, false)
    assert.equal(prefs.backgroundThrottling, false)
    assert.equal(prefs.preload, undefined)
    assert.equal(isBrowserSession(prefs.session), true)
    assert.ok(!String(prefs.session.partition).startsWith('persist:'), 'sign-ins were kept before the choice said so')
    assert.deepEqual(host.tabs(), [{ id, url: 'https://a.example/', title: '', active: true, loading: false }])
  })

  test('take a popup as a new tab, and close it as one', async () => {
    const { host } = browser()
    const created = []
    const destroyed = []
    host.on('tab-created', (id) => created.push(id))
    host.on('tab-destroyed', (id) => destroyed.push(id))
    const opener = await host.createTab({ url: 'https://a.example/' })
    const openerView = viewOf(opener)
    const answer = openerView.webContents.openHandler({ url: 'https://b.example/', disposition: 'foreground-tab' })
    assert.equal(answer.action, 'allow')
    assert.equal(answer.outlivesOpener, true)
    const guest = new FakeViewContents()
    assert.equal(answer.createWindow({ webContents: guest, webPreferences: {} }), guest)
    assert.equal(created.length, 2)
    assert.equal(host.tabs().find((t) => t.active).id, guest.devtoolsId)

    const background = openerView.webContents.openHandler({ url: 'https://c.example/', disposition: 'background-tab' })
    const behind = new FakeViewContents()
    background.createWindow({ webContents: behind, webPreferences: {} })
    assert.equal(host.tabs().find((t) => t.active).id, guest.devtoolsId, 'a background tab took the front')

    // A middle click: Electron makes no contents and leaves the load to the handler.
    const middle = openerView.webContents.openHandler({
      url: 'https://d.example/', disposition: 'background-tab', referrer: { url: 'https://a.example/', policy: 'default' },
    })
    const linked = middle.createWindow({ webPreferences: { ...openerView.options.webPreferences, session: undefined } })
    assert.equal(linked.getURL(), 'https://d.example/', 'a link opened in a new tab stayed blank')
    assert.equal(linked.session, openerView.webContents.session, "a link opened in a new tab left the tabs' session")
    assert.equal(host.tabs().find((t) => t.active).id, guest.devtoolsId, 'a link opened behind took the front')
    assert.equal(host.tab(behind.devtoolsId).openerId, opener, 'a tab a link opened does not name its opener')

    guest.close()
    assert.deepEqual(destroyed, [guest.devtoolsId])
    assert.equal(host.tabs().find((t) => t.active).id, opener, 'closing the front tab did not bring back the last one')

    // The tab opened behind comes to the front once those before it close.
    viewOf(opener).webContents.close()
    assert.equal(host.tabs().find((t) => t.active)?.id, behind.devtoolsId)
  })

  test('push the page once per change, and tell the gate of each tab that changed', async () => {
    const { host } = browser({ describePage: (page) => ({ ...page, extra: page.url?.length ?? 0 }) })
    const pages = []
    const changed = []
    host.on('page', (page) => pages.push(page))
    host.on('tab-changed', (id) => changed.push(id))
    const id = await host.createTab({ url: 'https://example.com/' })
    await tick()
    assert.deepEqual(pages, [{
      url: 'https://example.com/', title: null, canGoBack: false, canGoForward: false,
      tabs: [{ id, url: 'https://example.com/', title: '', active: true, loading: false }], closedForRoom: 0, extra: 20,
    }])
    assert.deepEqual(changed, [id])
    const wc = viewOf(id).webContents
    wc.title = 'Done'
    wc.emit('page-title-updated')
    wc.emit('did-stop-loading')
    await tick()
    assert.equal(pages.length, 2, 'two events of one change pushed twice')
    assert.equal(pages.at(-1).title, 'Done')
    assert.deepEqual(changed, [id, id])
    wc.emit('did-stop-loading')
    await tick()
    assert.equal(pages.length, 2, 'an unchanged page was pushed')
    host.notify(null, { force: true })
    await tick()
    assert.equal(pages.length, 3, 'a forced push was dropped')
  })

  test('load an address in the tab that asked, while it is there', async () => {
    const { host } = browser()
    const id = await host.createTab({ url: 'https://accounts.google.com/v3/signin/identifier' })
    assert.equal(host.load(id, 'https://mail.google.com/'), true)
    assert.equal(viewOf(id).webContents.getURL(), 'https://mail.google.com/')
    assert.equal(host.load('gone', 'https://mail.google.com/'), false)
  })
})

describe('the tab as the person sees it', () => {
  test('is drawn into the window over the bounds it asks for, at its zoom, and parked again', async () => {
    const { host, view: shown } = browser()
    const first = await host.createTab({ url: 'https://a.example/' })
    const win = appWindow(1.25)
    const view = viewOf(first)
    assert.equal(shown.show(win, { x: 10, y: 20, width: 800, height: 600 }), true)
    assert.deepEqual(win.contentView.children, [view])
    assert.deepEqual(view.getBounds(), { x: 13, y: 25, width: 1000, height: 750 })
    assert.ok(!baseWindows.at(-1).contentView.children.includes(view), 'the view is in two windows')

    // Switching tabs while shown swaps what the window draws.
    const second = await host.createTab()
    assert.equal(win.contentView.children.length, 1)
    const [secondView] = win.contentView.children
    assert.equal(secondView.webContents.devtoolsId, second)
    assert.ok(baseWindows.at(-1).contentView.children.includes(view), 'the tab it replaced was not parked')
    assert.deepEqual(secondView.getBounds(), { x: 13, y: 25, width: 1000, height: 750 })

    shown.park()
    assert.deepEqual(win.contentView.children, [])
    assert.deepEqual(secondView.getBounds(), { x: 0, y: 0, width: 1000, height: 750 }, 'the agent lost the size the person saw')
  })

  test('goes back to the park window when the window it is in closes or reloads', async () => {
    const { host, view } = browser()
    await host.createTab()
    const win = appWindow()
    view.show(win, { x: 0, y: 0, width: 100, height: 100 })
    win.webContents.emit('did-navigate')
    assert.deepEqual(win.contentView.children, [])
    assert.equal(view.isShown(), false)

    view.show(win, { x: 0, y: 0, width: 100, height: 100 })
    win.close()
    assert.equal(view.isShown(), false)
    assert.equal(baseWindows.at(-1).contentView.children.length, 1)
  })

  test('cover lifts the live view and hands the page a still to draw in its place', async () => {
    const { host, view } = browser()
    const id = await host.createTab()
    const win = appWindow()
    view.show(win, { x: 0, y: 0, width: 100, height: 100 })
    const still = await view.cover(true)
    assert.equal(still, `data:image/jpeg;base64,${Buffer.from(`still-${id}`).toString('base64')}`)
    assert.deepEqual(win.contentView.children, [])
    view.show(win, { x: 5, y: 5, width: 100, height: 100 })
    assert.deepEqual(win.contentView.children, [], 'a move while covered put the live view back')
    assert.equal(await view.cover(false), null)
    assert.equal(win.contentView.children.length, 1)
    assert.deepEqual(win.contentView.children[0].getBounds(), { x: 5, y: 5, width: 100, height: 100 })
  })

  test('a cover holds through a tab switch: the new front tab is captured and stays parked', async () => {
    const { host, view } = browser()
    const first = await host.createTab()
    const other = await host.createTab()
    host.activateTab(first)
    const win = appWindow()
    view.show(win, { x: 0, y: 0, width: 100, height: 100 })
    let release
    viewOf(first).webContents.capturing = () => new Promise((resolve) => { release = resolve })

    const covering = view.cover(true)
    // The agent brings the other tab to the front mid-capture.
    host.activateTab(other)
    release()
    assert.equal(await covering, `data:image/jpeg;base64,${Buffer.from(`still-${other}`).toString('base64')}`)
    assert.deepEqual(win.contentView.children, [], 'the tab now in front was drawn over the overlay')

    // A tab coming to the front while covered stays off the window too.
    host.activateTab(first)
    assert.deepEqual(win.contentView.children, [])
    assert.equal(await view.cover(false), null)
    assert.deepEqual(win.contentView.children, [viewOf(first)])
  })

  test('a cover lifted while the page was captured does nothing', async () => {
    const { host, view } = browser()
    const id = await host.createTab()
    const win = appWindow()
    view.show(win, { x: 0, y: 0, width: 100, height: 100 })
    let release
    viewOf(id).webContents.capturing = () => new Promise((resolve) => { release = resolve })
    const lifted = view.cover(true)
    assert.equal(await view.cover(false), null)
    release()
    assert.equal(await lifted, null)
    assert.deepEqual(win.contentView.children, [viewOf(id)], 'a cover lifted mid-capture still took the view away')
  })

  test('placed before there is a tab, it draws the first tab that comes there', async () => {
    const { host, view } = browser()
    const win = appWindow()
    assert.equal(view.show(win, { x: 4, y: 4, width: 200, height: 100 }), true)
    const id = await host.createTab()
    assert.deepEqual(win.contentView.children, [viewOf(id)])
    assert.deepEqual(viewOf(id).getBounds(), { x: 4, y: 4, width: 200, height: 100 })
  })

  test('mutes a tab while it is out of sight', async () => {
    const { host, view } = browser()
    const id = await host.createTab()
    const wc = viewOf(id).webContents
    assert.equal(wc.muted, true)
    view.show(appWindow(), { x: 0, y: 0, width: 100, height: 100 })
    assert.equal(wc.muted, false)
    view.park()
    assert.equal(wc.muted, true)
  })

  test("says when the person, not the agent, first clicks or types in the shown tab, and that they keep using it", async () => {
    const { host, view } = browser()
    const id = await host.createTab()
    const wc = viewOf(id).webContents
    let touches = 0
    let active = 0
    view.on('touched', () => { touches += 1 })
    view.on('active', () => { active += 1 })
    wc.emit('input-event', {}, { type: 'mouseDown' })
    assert.equal(touches, 0, 'a parked tab was touched')

    view.show(appWindow(), { x: 0, y: 0, width: 100, height: 100 })
    for (const type of ['mouseMove', 'mouseWheel', 'gestureScrollBegin', 'touchStart']) wc.emit('input-event', {}, { type })
    assert.equal(touches, 0, 'reading the page took it from the agent')
    assert.equal(active, 1, 'the person reading the page was not heard')
    host.agentInput(id, true)
    wc.emit('input-event', {}, { type: 'mouseDown' })
    host.agentInput(id, false)
    wc.emit('input-event', {}, { type: 'mouseUp' })
    wc.emit('input-event', {}, { type: 'mouseDown' })
    assert.equal(touches, 0, "the agent's own click was taken for the person's")

    // Past the grace, on the monotonic clock the host reads it on.
    const real = performance.now.bind(performance)
    mock.method(performance, 'now', () => real() + 600)
    try {
      wc.emit('before-input-event', {}, { type: 'keyDown' })
      wc.emit('input-event', {}, { type: 'mouseDown' })
      assert.equal(touches, 1, 'once per show')
      assert.equal(active, 1, 'reported more often than every ten seconds')
      // Placing it again arms the next touch, so a take the server refused can be tried again.
      view.show(appWindow(), { x: 0, y: 0, width: 100, height: 100 })
      wc.emit('input-event', {}, { type: 'mouseDown' })
      assert.equal(touches, 2)
    } finally {
      mock.restoreAll()
    }
  })

  test('hands the page back on Shift+Esc in the shown tab', async () => {
    const { host, view } = browser()
    const id = await host.createTab()
    let handed = 0
    view.on('key', (key) => { if (key === 'hand-back') handed += 1 })
    const shiftEsc = { type: 'keyDown', key: 'Escape', shift: true }
    let prevented = false
    viewOf(id).webContents.emit('before-input-event', { preventDefault() { prevented = true } }, shiftEsc)
    assert.equal(handed, 0, 'a parked tab handed back')
    view.show(appWindow(), { x: 0, y: 0, width: 100, height: 100 })
    viewOf(id).webContents.emit('before-input-event', { preventDefault() { prevented = true } }, shiftEsc)
    assert.equal(handed, 1)
    assert.equal(prevented, true, 'the page heard the keys too')
    // The agent sending the same keys reaches the page, and hands nothing back.
    prevented = false
    host.agentInput(id, true, 'Input.dispatchKeyEvent')
    viewOf(id).webContents.emit('before-input-event', { preventDefault() { prevented = true } }, shiftEsc)
    host.agentInput(id, false, 'Input.dispatchKeyEvent')
    assert.equal(handed, 1, "the agent's Shift+Esc handed the page back")
    assert.equal(prevented, false, "the agent's Shift+Esc never reached the page")
  })

  test('opens a tab on Cmd+T in the shown tab, Ctrl+T off a Mac', async () => {
    for (const [platform, keys, other] of [
      ['darwin', { meta: true }, { control: true }],
      ['win32', { control: true }, { meta: true }],
    ]) {
      const { host, view } = browser({ platform })
      const id = await host.createTab()
      const wc = viewOf(id).webContents
      let opened = 0
      view.on('key', (key) => { if (key === 'new-tab') opened += 1 })
      const newTab = { type: 'keyDown', key: 't', ...keys }
      assert.equal(input(wc, 'before-input-event', newTab), false, 'a parked tab kept the key')
      assert.equal(opened, 0, 'a parked tab opened one')
      view.show(appWindow(), { x: 0, y: 0, width: 100, height: 100 })
      assert.equal(input(wc, 'before-input-event', newTab), true, 'the page heard the keys too')
      assert.equal(opened, 1)
      // On a layout with no Latin letters, the key where T sits.
      assert.equal(input(wc, 'before-input-event', { ...newTab, key: 'е', code: 'KeyT' }), true)
      opened -= 1
      // Another platform's key, a shifted one, its release, its repeat, or the
      // Latin letter of another layout on that key is the page's.
      for (const fields of [{ type: 'keyDown', key: 't', ...other }, { ...newTab, shift: true }, { ...newTab, type: 'keyUp' }, { ...newTab, isAutoRepeat: true }, { ...newTab, key: 'y', code: 'KeyT' }]) {
        assert.equal(input(wc, 'before-input-event', fields), false)
      }
      // The agent's own Cmd+T is a key for the page.
      host.agentInput(id, true, 'Input.dispatchKeyEvent')
      assert.equal(input(wc, 'before-input-event', newTab), false, "the agent's Cmd+T never reached the page")
      host.agentInput(id, false, 'Input.dispatchKeyEvent')
      assert.equal(opened, 1, `${platform}: the wrong keys opened a tab`)
    }
  })
})

/** The shield standing over the tab in `win`, if it is up. */
const shieldIn = (win) => win.contentView.children.find((v) => v.options.webPreferences?.javascript === false)

/** A key or click as Electron hands it to a listener; answers whether it was stopped. */
function input(wc, channel, fields) {
  let prevented = false
  wc.emit(channel, { preventDefault() { prevented = true } }, fields)
  return prevented
}

describe('the page a person does not hold', () => {
  const BOUNDS = { x: 0, y: 0, width: 100, height: 100 }

  async function gatedPage(options) {
    const { host, view } = browser(options)
    const id = await host.createTab()
    const tab = viewOf(id)
    const win = appWindow()
    const heard = { touches: 0, active: 0 }
    view.on('touched', () => { heard.touches += 1 })
    view.on('active', () => { heard.active += 1 })
    view.setHeld(win, false)
    view.show(win, BOUNDS)
    return { host, view, id, tab, wc: tab.webContents, win, heard }
  }

  test('is under a shield, whose first click or key only asks for the hold', async () => {
    const { view, tab, wc, win, heard } = await gatedPage()
    const shield = shieldIn(win)
    assert.ok(shield, 'no shield over a page the person does not hold')
    assert.deepEqual(win.contentView.children, [tab, shield], 'the shield is not above the page')
    assert.deepEqual(shield.getBounds(), tab.getBounds())

    for (const type of ['mouseMove', 'mouseWheel', 'gestureScrollBegin']) input(shield.webContents, 'input-event', { type })
    input(shield.webContents, 'input-event', { type: 'keyDown', key: 'w', meta: true })
    input(shield.webContents, 'input-event', { type: 'keyDown', key: 'Escape', shift: true })
    assert.equal(heard.touches, 0, 'reading the page, or an app shortcut, asked for it')
    input(shield.webContents, 'input-event', { type: 'mouseDown' })
    assert.equal(heard.touches, 1)
    assert.equal(heard.active, 0, 'a page not held was kept alive')

    // A key that reaches the tab anyway stops there.
    view.show(win, BOUNDS)
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 'a' }), true, 'the page heard a key it is not held for')
    assert.equal(heard.touches, 2)
    assert.equal(input(wc, 'before-input-event', { type: 'keyUp', key: 'a' }), false, 'a release was kept from the page')
  })

  test('opens a tab from the shield, as from the page, with no hold asked for', async () => {
    const { view, win, heard } = await gatedPage({ platform: 'darwin' })
    let opened = 0
    view.on('key', (key) => { if (key === 'new-tab') opened += 1 })
    input(shieldIn(win).webContents, 'input-event', { type: 'keyDown', key: 't', meta: true })
    input(shieldIn(win).webContents, 'input-event', { type: 'keyDown', key: 't', control: true })
    assert.equal(opened, 1, 'Cmd+T on the shield opened no tab, or Ctrl+T on a Mac opened one')
    assert.equal(heard.touches, 0, 'the key asked for the hold')
  })

  test('takes the shield away while held, and the keyboard with it from the shield, and puts both back when let go', async () => {
    const { view, tab, wc, win, heard } = await gatedPage()
    shieldIn(win).webContents.focus()
    view.setHeld(win, true)
    assert.equal(shieldIn(win), undefined, 'the shield stayed over a held page')
    assert.deepEqual(win.contentView.children, [tab])
    assert.equal(wc.isFocused(), true, 'the keys the person types next do not reach the page they took')
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 'a' }), false, 'a held page lost a key')
    assert.equal(heard.active, 1, 'the person using the page they hold was not heard')

    view.setHeld(win, false)
    const shield = shieldIn(win)
    assert.ok(shield, 'no shield once the hold ended')
    assert.equal(win.contentView.children.at(-1), shield)
    assert.equal(shield.webContents.isFocused(), true, 'the keyboard stayed with a page let go')
    view.show(win, BOUNDS)
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 'b' }), true)
  })

  test("counts the person's input during the agent's own as theirs and stops it, but lets the agent's key through", async () => {
    const { host, id, wc, win, heard } = await gatedPage()
    host.agentInput(id, true, 'Input.dispatchMouseEvent')
    input(shieldIn(win).webContents, 'input-event', { type: 'mouseDown' })
    assert.equal(heard.touches, 1, "a click during the agent's was not the person's")
    host.agentInput(id, false, 'Input.dispatchMouseEvent')

    host.agentInput(id, true, 'Input.dispatchKeyEvent')
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 'x' }), false, "the agent's own key was stopped")
    host.agentInput(id, false, 'Input.dispatchKeyEvent')
    // In the grace after it, a key is the person's.
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 'y' }), true, "a key in the agent's window reached the page")
    // What reaches the tab past the shield is the agent's, never the person's use of it.
    input(wc, 'input-event', { type: 'mouseDown' })
    assert.equal(heard.active, 0)
  })

  test('while an overlay opens over the page, a click meant for it neither reaches the page nor takes it, held or not', async () => {
    const { view, id, tab, wc, win, heard } = await gatedPage({ platform: 'darwin' })
    let opened = 0
    view.on('key', (key) => { if (key === 'new-tab') opened += 1 })
    let release
    viewOf(id).webContents.capturing = () => new Promise((resolve) => { release = resolve })
    const covering = view.cover(true)
    const shield = shieldIn(win)
    assert.ok(shield, 'no shield while the still was taken')
    input(shield.webContents, 'input-event', { type: 'mouseDown' })
    assert.equal(heard.touches, 0, 'a click meant for the overlay took the page')
    release()
    await covering
    assert.deepEqual(win.contentView.children, [])

    // Held, the page has the keyboard: a key meant for the overlay stops at it.
    await view.cover(false)
    view.setHeld(win, true)
    assert.equal(shieldIn(win), undefined)
    viewOf(id).webContents.capturing = () => new Promise((resolve) => { release = resolve })
    const again = view.cover(true)
    assert.ok(shieldIn(win), 'a held page took a click meant for the overlay')
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 'a' }), true, 'a key meant for the overlay reached the page')
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 't', meta: true }), true, 'Cmd+T meant for the overlay reached the page')
    assert.equal(opened, 0, 'Cmd+T opened a tab under the overlay')
    assert.equal(heard.touches, 0)
    // The overlay closed before its still came: the page is live again, the shield gone.
    await view.cover(false)
    assert.deepEqual(win.contentView.children, [tab])
    release()
    assert.equal(await again, null)
  })

  test('lifts the shield for a cover and a park, keeps it above a tab come to the front, and puts it back', async () => {
    const { host, view, win } = await gatedPage()
    const second = await host.createTab()
    assert.equal(win.contentView.children.length, 2)
    assert.equal(win.contentView.children[0].webContents.devtoolsId, second)
    assert.equal(win.contentView.children.at(-1), shieldIn(win), 'the new front tab is above the shield')

    await view.cover(true)
    assert.deepEqual(win.contentView.children, [], "the shield stayed over the page's overlay")
    await view.cover(false)
    assert.ok(shieldIn(win))
    view.park()
    assert.deepEqual(win.contentView.children, [])
  })

  test('with the hold said before the show, its window closing still parks the tab', async () => {
    const { view, id, win } = await gatedPage()
    // As Electron's: a closed window is gone before its listeners hear of it.
    win.contentView.addChildView = () => { throw new Error('Object has been destroyed') }
    win.close()
    assert.equal(view.isShown(), false)
    assert.ok(baseWindows.at(-1).contentView.children.includes(viewOf(id)), 'the tab stayed with the closed window')
  })

  test("is forgotten when the app's page reloads, since a page that never says keeps the page live", async () => {
    const { view, wc, win, heard } = await gatedPage()
    win.webContents.emit('did-navigate')
    view.show(win, BOUNDS)
    assert.equal(shieldIn(win), undefined)
    assert.equal(input(wc, 'before-input-event', { type: 'keyDown', key: 'a' }), false)
    assert.equal(heard.touches, 1)
  })
})

describe('cookies between CDP and Electron', () => {
  test('round trip the fields both sides carry', () => {
    const cdpCookie = toCdp({ name: 'a', value: 'b', domain: '.x.com', path: '/', secure: true, httpOnly: true, session: false, expirationDate: 99, sameSite: 'lax' })
    assert.deepEqual(cdpCookie, {
      name: 'a', value: 'b', domain: '.x.com', path: '/', expires: 99, size: 2, httpOnly: true, secure: true,
      session: false, priority: 'Medium', sourceScheme: 'Secure', sameSite: 'Lax',
    })
    assert.deepEqual(fromCdp(cdpCookie), {
      url: 'https://x.com/', name: 'a', value: 'b', domain: '.x.com', path: '/', secure: true, httpOnly: true, expirationDate: 99, sameSite: 'lax',
    })
    assert.equal(fromCdp({ name: 'a', value: 'b' }), null, 'a cookie with no place to live was set')
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/', expires: 0 }).expirationDate, 0, 'an expired cookie was set as a session one')
    assert.equal('expirationDate' in fromCdp({ name: 'a', value: 'b', url: 'https://x.com/', expires: -1 }), false)
  })
})

describe('cookies between CDP and Electron, as Chrome reads a CookieParam', () => {
  test('keep a host-only cookie on its host, make an https one Secure, and leave SameSite unspecified', () => {
    const hostOnly = fromCdp({ name: '__Host-a', value: 'b', domain: 'app.example.com', path: '/', secure: true })
    assert.equal('domain' in hostOnly, false, 'a host-only cookie was widened to the subdomains')
    assert.equal(hostOnly.url, 'https://app.example.com/')
    assert.equal(fromCdp({ name: 'a', value: 'b', domain: '.example.com' }).domain, '.example.com')
    // Given both, the domain names the host, the URL only the scheme.
    const named = fromCdp({ name: 'a', value: 'b', domain: 'accounts.example.com', url: 'https://www.example.com/' })
    assert.equal(named.url, 'https://accounts.example.com/', 'set on the URL host, not the domain the cookie named')
    assert.equal('domain' in named, false)
    assert.equal(fromCdp({ name: 'a', value: 'b', domain: '.example.com', url: 'https://www.example.com/', path: '/p' }).url, 'https://example.com/p')

    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/' }).secure, true)
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/', secure: false }).secure, true, 'an https URL left a cookie not Secure')
    assert.equal('secure' in fromCdp({ name: 'a', value: 'b', url: 'http://x.com/' }), false)
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'http://x.com/', secure: false }).secure, false)
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'http://x.com/', secure: false }).url, 'http://x.com/')
    // The flag makes the scheme https, as Chrome sets it; an http URL would have the session refuse it.
    const flagged = fromCdp({ name: 'a', value: 'b', url: 'http://x.com:8080/a', secure: true })
    assert.deepEqual([flagged.url, flagged.secure], ['https://x.com:8080/', true], 'a Secure cookie was set from an http URL')
    // A cookie read back as not Secure is set again as not Secure.
    assert.equal(fromCdp(toParam({ name: 'a', value: 'b', domain: 'x.com', path: '/', secure: false })).secure, false)
    assert.equal(fromCdp(toParam({ name: 'a', value: 'b', domain: '.x.com', path: '/', secure: false })).secure, false)

    // The URL names the host alone: with no path given the cookie lives on '/', as in Chrome.
    const deep = fromCdp({ name: 'a', value: 'b', url: 'https://x.com/account/settings' })
    assert.deepEqual([deep.url, deep.path], ['https://x.com/', '/'], 'the cookie took its path from the URL')
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/account/settings', path: '/p' }).path, '/p')
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'not a url' }), null)

    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/' }).sameSite, 'unspecified')
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/', sameSite: 'Lax' }).sameSite, 'lax')
  })

  test('refuse a partitioned cookie rather than set it for every site', async () => {
    const key = { topLevelSite: 'https://top.example', hasCrossSiteAncestor: true }
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/', partitionKey: key }), null)
    assert.equal(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/', partitionKeyOpaque: true }), null)
    assert.notEqual(fromCdp({ name: 'a', value: 'b', url: 'https://x.com/', partitionKey: { topLevelSite: '' } }), null)

    const { host } = browser()
    await host.createTab()
    const taken = await host.setCookies([
      { name: 'chip', value: 'v', url: 'https://x.com/', partitionKey: key },
      { name: 'plain', value: 'v', url: 'https://x.com/' },
    ])
    assert.equal(taken, 1, 'a partitioned cookie was counted as set')
    assert.deepEqual((await host.getCookies()).map((c) => c.name), ['plain'])
  })
})

describe('the bridge', () => {
  test('refuses bounds that are not a rectangle', () => {
    assert.equal(validBounds({ x: 0, y: 0, width: 10, height: 10 }), true)
    for (const b of [null, {}, { x: 0, y: 0, width: 0, height: 10 }, { x: NaN, y: 0, width: 1, height: 1 }, { x: '1', y: 0, width: 1, height: 1 }, { x: 0, y: 0, width: 1e9, height: 1 }]) {
      assert.equal(validBounds(b), false, JSON.stringify(b))
    }
  })

  test("answers the main window's app page and no other", async () => {
    await readyShell({ edition: 'saas', settings: { reachedApp: true, appChrome: true }, platform: 'darwin' })
    for (let i = 0; i < 100 && !ipcHandlers.has('shell:browser-page-now'); i += 1) await new Promise((r) => setTimeout(r, 5))
    const pageNow = ipcHandlers.get('shell:browser-page-now')
    assert.equal(typeof pageNow, 'function', 'the bridge is not registered')
    const [main] = windows.filter((w) => w !== menubarWindow())
    const other = new electronStub.BrowserWindow({})
    assert.equal(await pageNow(from(other, 'https://app.example.com/')), null)
    assert.equal(await pageNow(from(main, 'https://evil.example/')), null)
    // Unpaired, the record names no run of the app, so none hosts the browser.
    assert.equal(await pageNow(from(main, 'https://app.example.com/')), null, 'answered from a run whose record does not stand')
    fs.mkdirSync(require('../src/remoteControl').helperDir(), { recursive: true })
    const page = await pageNow(from(main, 'https://app.example.com/'))
    assert.ok(page, "the main window's call did not reach the host")
    assert.equal(page.url, null)
    const show = ipcHandlers.get('shell:browser-show')
    assert.equal(await show(from(main, 'https://app.example.com/'), { x: 0, y: 0, width: 10, height: 10 }), true, 'not placed for its first tab')
    assert.equal(await show(from(other, 'https://app.example.com/'), { x: 0, y: 0, width: 10, height: 10 }), false, 'another window placed the browser')
    // Where the person's hold reaches the shell, from this page alone.
    const held = ipcListeners.get('shell:browser-held')
    assert.equal(typeof held, 'function', 'the hold has no way to the shell')
    held(from(other, 'https://app.example.com/'), false)
    held(from(main, 'https://app.example.com/'), false)
    emitApp('will-quit', { preventDefault() {} })
  })
})

describe('a launch to host the browser', () => {
  const docked = []
  function withDock(fn) {
    electronStub.app.dock = { hide: () => docked.push('hide'), show: () => docked.push('show'), setBadge() {}, setMenu() {}, downloadFinished() {} }
    process.argv.push(BROWSER_HOST_FLAG)
    return fn().finally(() => {
      process.argv.splice(process.argv.indexOf(BROWSER_HOST_FLAG), 1)
      delete electronStub.app.dock
    })
  }

  test('opens no window, leaves the Dock, writes the record, and takes it away on quit', () => withDock(async () => {
    docked.length = 0
    const shell = loadShell({ edition: 'saas', settings: { reachedApp: true, appChrome: true }, platform: 'darwin', ready: true })
    const dir = shell.remoteControl.helperDir()
    fs.mkdirSync(dir, { recursive: true })
    for (let i = 0; i < 100 && !fs.existsSync(record.recordPath(dir)); i += 1) await new Promise((r) => setTimeout(r, 10))
    const rec = record.read(dir)
    assert.ok(rec, 'no record')
    assert.equal(rec.pid, String(process.pid))
    assert.equal(rec.port, String((await shell.main.browserHost.address()).port))
    assert.equal(docked[0], 'hide')
    const userWindows = windows.filter((w) => w !== menubarWindow())
    assert.deepEqual(userWindows, [], 'a host-only launch opened a window')

    // The runtime asking again: still nothing on screen.
    emitApp('second-instance', {}, ['/Applications/LangAlpha.app', BROWSER_HOST_FLAG])
    assert.deepEqual(windows.filter((w) => w !== menubarWindow()), [])
    assert.deepEqual(focusOrder, [])

    // The person opening the app brings the Dock back.
    emitApp('second-instance', {}, ['/Applications/LangAlpha.app'])
    const opened = windows.filter((w) => w !== menubarWindow())
    assert.equal(opened.length, 1)
    emitApp('browser-window-created', {}, opened[0])
    await tick()
    assert.deepEqual(docked, ['hide', 'show'])

    emitApp('will-quit', { preventDefault() {} })
    assert.equal(fs.existsSync(record.recordPath(dir)), false, 'the record outlived the app')
  }))

  test('a second launch for the browser never shows or focuses a window', async () => {
    await readyShell({ edition: 'saas', settings: { reachedApp: true, appChrome: true, platformChrome: true }, platform: 'darwin' })
    const before = windows.length
    focusOrder.length = 0
    emitApp('second-instance', {}, ['/Applications/LangAlpha.app', BROWSER_HOST_FLAG])
    assert.equal(windows.length, before)
    assert.deepEqual(focusOrder, [])
    emitApp('will-quit', { preventDefault() {} })
  })
})

describe('createBrowserHost', () => {
  test('starts once, and the bridge reaches it lazily', async () => {
    const dir = tempDir('la-helper-')
    let main = null
    const bh = createBrowserHost({ helperDir: () => dir, getMainWindow: () => main, enabled: true, log: quiet })
    try {
      assert.equal(await bh.address(), null, 'started before anything asked')
      assert.equal(await bh.show({ x: 0, y: 0, width: 10, height: 10 }), false, 'shown with no window')
      const { port } = await bh.address()
      assert.ok(port, 'the bridge did not start the host')
      assert.equal(await bh.ensure(), true)
      assert.equal((await bh.address()).port, port)
      assert.equal(record.read(dir).port, String(port))
      main = appWindow()
      assert.equal(await bh.show({ x: 0, y: 0, width: 10, height: 10 }), true, 'not placed for its first tab')
    } finally {
      bh.stop()
    }
    assert.equal(fs.existsSync(record.recordPath(dir)), false)
  })

  test('hosts nothing where the browser is not hosted', async () => {
    const dir = tempDir('la-helper-')
    const bh = createBrowserHost({ helperDir: () => dir, getMainWindow: () => null, enabled: false, hostOnly: false, log: quiet })
    assert.equal(await bh.ensure(), false)
    assert.equal(await bh.address(), null)
    assert.deepEqual(fs.readdirSync(dir), [])
    bh.stop()
  })

  test('stopping ends a sign-in in progress, even before the host ever started', () => {
    let cancels = 0
    const makeSignin = () => ({ open: async () => ({ ok: true }), isOpen: () => true, cancel: () => { cancels += 1 } })
    const bh = createBrowserHost({ helperDir: () => tempDir('la-helper-'), getMainWindow: () => null, enabled: true, makeSignin, log: quiet })
    bh.stop()
    bh.stop()
    assert.equal(cancels, 1)
  })

  test('stopped while starting, it writes no record and leaves no gate listening', async () => {
    const dir = tempDir('la-helper-')
    const http = require('node:http')
    const listen = http.Server.prototype.listen
    const servers = []
    http.Server.prototype.listen = function (...args) {
      servers.push(this)
      return listen.apply(this, args)
    }
    const bh = createBrowserHost({ helperDir: () => dir, getMainWindow: () => null, enabled: true, log: quiet })
    let starting
    try {
      starting = bh.ensure()
    } finally {
      http.Server.prototype.listen = listen
    }
    bh.stop()
    assert.equal(await starting, false)
    assert.equal(servers.length, 1, 'the gate never listened')
    assert.equal(servers[0].listening, false, 'the gate went on listening past the stop')
    assert.equal(await bh.address(), null)
    assert.equal(await bh.ensure(), false, 'a stopped host started again')
    await new Promise((r) => setTimeout(r, 30))
    assert.deepEqual(fs.readdirSync(dir), [], 'a record was written past the stop')
  })

  /** `record.isLive` held until released, as a probe of another host's record that takes its time. */
  function holdProbe() {
    const isLive = record.isLive
    const held = { release: null, restore: () => { held.release?.(true); record.isLive = isLive } }
    held.probed = new Promise((resolve) => {
      record.isLive = () => {
        resolve()
        return new Promise((answer) => { held.release = answer })
      }
    })
    return held
  }

  test('stopped while it probes the record another host holds, it starts nothing', async () => {
    const dir = tempDir('la-helper-')
    record.write(dir, { pid: process.ppid, port: 1, token: 'theirs' })
    const probe = holdProbe()
    const bh = createBrowserHost({ helperDir: () => dir, getMainWindow: () => null, enabled: true, log: quiet })
    try {
      const starting = bh.ensure()
      await reach(probe.probed, starting, "the probe of the other host's record")
      bh.stop()
      probe.release(true)
      assert.equal(await starting, false, 'a host stopped while starting said it was up')
      assert.equal(await bh.address(), null)
    } finally {
      probe.restore()
      bh.stop()
    }
  })

  test('a warm start waiting on the record another host holds says it is down once the host stopped', async () => {
    const dir = tempDir('la-helper-')
    const bh = createBrowserHost({ helperDir: () => dir, getMainWindow: () => null, enabled: true, log: quiet })
    let probe = null
    try {
      assert.equal(await bh.ensure(), true)
      record.write(dir, { pid: process.ppid, port: 1, token: 'theirs' })
      probe = holdProbe()
      const ensured = bh.ensure()
      await reach(probe.probed, ensured, "the probe of the other host's record")
      bh.stop()
      probe.release(true)
      assert.equal(await ensured, false, 'a stopped host said it was up')
      assert.equal(await bh.address(), null, 'a stopped host named its gate')
    } finally {
      probe?.restore()
      bh.stop()
    }
  })

  test('a show waiting on the record of a running host places nothing once the host stopped', async () => {
    const dir = tempDir('la-helper-')
    const win = new electronStub.BrowserWindow({})
    const bh = createBrowserHost({ helperDir: () => dir, getMainWindow: () => win, enabled: true, log: quiet })
    let probe = null
    try {
      assert.equal(await bh.ensure(), true)
      // Another host took the record since, so the show probes it before going on.
      record.write(dir, { pid: process.ppid, port: 1, token: 'theirs' })
      probe = holdProbe()
      const shown = bh.show({ x: 0, y: 0, width: 10, height: 10 })
      await reach(probe.probed, shown, "the probe of the other host's record")
      bh.stop()
      probe.release(true)
      assert.equal(await shown, false, 'placed the view after the host stopped')
      assert.equal(win.contentView.children.length, 0)
    } finally {
      probe?.restore()
      bh.stop()
    }
  })

  test('a gate that could not listen leaves nothing on the host, and the next try starts', async () => {
    const http = require('node:http')
    const listen = http.Server.prototype.listen
    // The host forwards its profile's downloads and the gate follows the host's,
    // so past the host's own, these count the gate's listeners.
    const following = new Set()
    const on = EventEmitter.prototype.on
    const off = EventEmitter.prototype.removeListener
    EventEmitter.prototype.on = function (name, fn) {
      if (name === 'download') following.add(fn)
      return on.call(this, name, fn)
    }
    EventEmitter.prototype.removeListener = function (name, fn) {
      if (name === 'download') following.delete(fn)
      return off.call(this, name, fn)
    }
    http.Server.prototype.listen = function () {
      setImmediate(() => this.emit('error', Object.assign(new Error('no fds'), { code: 'EMFILE' })))
      return this
    }
    const bh = createBrowserHost({ helperDir: () => tempDir('la-helper-'), getMainWindow: () => null, enabled: true, log: quiet })
    const own = following.size
    try {
      assert.equal(await bh.ensure(), false)
      assert.equal(await bh.ensure(), false)
      assert.equal(following.size, own, 'a gate that never listened still follows the host')
      http.Server.prototype.listen = listen
      assert.equal(await bh.ensure(), true)
      assert.equal(following.size, own + 1)
    } finally {
      http.Server.prototype.listen = listen
      EventEmitter.prototype.on = on
      EventEmitter.prototype.removeListener = off
      bh.stop()
    }
  })

  test('a show still waiting on the gate when the page hides the view places nothing', async () => {
    const win = new electronStub.BrowserWindow({})
    const bh = createBrowserHost({ helperDir: () => tempDir('la-helper-'), getMainWindow: () => win, enabled: true, log: quiet })
    bh.registerIpc(() => true)
    const show = ipcHandlers.get('shell:browser-show')
    const hide = ipcHandlers.get('shell:browser-hide')
    const bounds = { x: 0, y: 0, width: 10, height: 10 }
    try {
      const shown = show({}, bounds)
      await hide({})
      assert.equal(await shown, false, 'placed over the page after it hid the view')
      assert.equal(await show({}, bounds), true)
    } finally {
      bh.stop()
    }
  })

  test('a show still waiting on the gate when the main window loads a new page places nothing', async () => {
    const win = new electronStub.BrowserWindow({})
    const bh = createBrowserHost({ helperDir: () => tempDir('la-helper-'), getMainWindow: () => win, enabled: true, log: quiet })
    bh.registerIpc(() => true)
    const show = ipcHandlers.get('shell:browser-show')
    const bounds = { x: 0, y: 0, width: 10, height: 10 }
    try {
      const shown = show({}, bounds)
      win.webContents.emit('did-navigate')
      assert.equal(await shown, false, 'placed over a page that never asked')
      assert.equal(await show({}, bounds), true, 'the new page could not place the view')
    } finally {
      bh.stop()
    }
  })

  test('a show still waiting on the gate when another main window replaces the one that asked places nothing', async () => {
    let win = new electronStub.BrowserWindow({})
    const bh = createBrowserHost({ helperDir: () => tempDir('la-helper-'), getMainWindow: () => win, enabled: true, log: quiet })
    bh.registerIpc(() => true)
    const show = ipcHandlers.get('shell:browser-show')
    const bounds = { x: 0, y: 0, width: 10, height: 10 }
    try {
      const shown = show({}, bounds)
      win = new electronStub.BrowserWindow({})
      assert.equal(await shown, false, 'placed in a window that never asked')
      assert.equal(await show({}, bounds), true, 'the new window could not place the view')
    } finally {
      bh.stop()
    }
  })

  test('leaves alone a record another live host holds, and replaces a dead one', async () => {
    const dir = tempDir('la-helper-')
    const other = createBrowserHost({ helperDir: () => tempDir('la-elsewhere-'), getMainWindow: () => null, enabled: true, log: quiet })
    const ours = createBrowserHost({ helperDir: () => dir, getMainWindow: () => null, enabled: true, log: quiet })
    try {
      await other.ensure()
      // Another app, alive, listening: its record stays.
      record.write(dir, { pid: process.ppid, port: (await other.address()).port, token: 'theirs' })
      await ours.ensure()
      assert.equal(record.read(dir).token, 'theirs')
    } finally {
      ours.stop()
      other.stop()
    }
    record.write(dir, { pid: 999999999, port: 1, token: 'dead' })
    const next = createBrowserHost({ helperDir: () => dir, getMainWindow: () => null, enabled: true, log: quiet })
    try {
      await next.ensure()
      assert.equal(record.read(dir).port, String((await next.address()).port))
    } finally {
      next.stop()
    }
  })

  test('names the gate again at once when the record went missing under a running host', async () => {
    const dir = tempDir('la-helper-')
    const bh = createBrowserHost({ helperDir: () => dir, getMainWindow: () => null, enabled: true, log: quiet })
    try {
      await bh.ensure()
      // A pairing made after the host started removes the folder's files.
      fs.rmSync(record.recordPath(dir))
      assert.equal(bh.takeLaunch([BROWSER_HOST_FLAG]), true)
      for (let i = 0; i < 100 && !fs.existsSync(record.recordPath(dir)); i += 1) await new Promise((r) => setTimeout(r, 5))
      assert.equal(record.read(dir)?.port, String((await bh.address()).port), 'the runtime waited for the next heal')
    } finally {
      bh.stop()
    }
  })

  test("carries a Google sign-in into the tabs only if they were not signed out meanwhile, and moves the tab on only from Google's page", async () => {
    const main = appWindow()
    let finish = null
    const makeSignin = () => ({
      open: async ({ onDone }) => {
        finish = onDone
        return { ok: true }
      },
      isOpen: () => Boolean(finish),
      cancel() {},
    })
    const bh = createBrowserHost({ helperDir: () => tempDir('la-helper-'), getMainWindow: () => main, enabled: true, makeSignin, log: quiet })
    const google = [{ name: 'SID', value: 'v', domain: '.google.com', path: '/', secure: true, url: 'https://google.com/' }]
    const signinPage = 'https://accounts.google.com/v3/signin/identifier?continue=https%3A%2F%2Fmail.google.com%2F'
    try {
      await bh.ensure()
      const { url } = await bh.address()
      await cdp(url, 'Target.createTarget', { url: signinPage })
      const cookieNames = async () => (await cdp(url, 'Storage.getCookies')).cookies.map((c) => c.name)

      // Signed out while the person signed in: the cookies go nowhere.
      assert.deepEqual(await bh.openChromeSignin(), { ok: true })
      await cdp(url, 'LangAlpha.eraseSignins')
      await finish(google)
      assert.deepEqual(await cookieNames(), [])

      // The agent took the tab elsewhere meanwhile: the cookies land, the tab stays.
      const { targetId: again } = await cdp(url, 'Target.createTarget', { url: signinPage })
      assert.deepEqual(await bh.openChromeSignin(), { ok: true })
      viewOf(again).webContents.loadURL('https://example.com/')
      await finish(google)
      assert.deepEqual(await cookieNames(), ['SID'])
      assert.equal(viewOf(again).webContents.getURL(), 'https://example.com/')

      // Still on Google's page: it goes on to where that sign-in was taking it.
      viewOf(again).webContents.loadURL(signinPage)
      assert.deepEqual(await bh.openChromeSignin(), { ok: true })
      await finish(google)
      assert.equal(viewOf(again).webContents.getURL(), 'https://mail.google.com/')
      assert.deepEqual(await cookieNames(), ['SID'], 'a second import left two copies of one cookie')
    } finally {
      bh.stop()
    }
  })

  test("pushes the page to the main window, with whether Google's sign-in needs the person's own browser", async () => {
    const main = appWindow()
    const bh = createBrowserHost({ helperDir: () => tempDir('la-helper-'), getMainWindow: () => main, enabled: true, log: quiet })
    try {
      await bh.ensure()
      const { url } = await bh.address()
      await cdp(url, 'Target.createTarget', { url: 'https://accounts.google.com/v3/signin/identifier?continue=x' })
      await tick()
      const pushed = (main.webContents.sent || []).filter(([channel]) => channel === 'shell:browser-page').map(([, page]) => page)
      assert.equal(pushed.at(-1).needsChrome, true)
      assert.equal(pushed.at(-1).chromeSignin, null)
      assert.equal(pushed.at(-1).tabs.length, 1)
    } finally {
      bh.stop()
    }
  })
})
