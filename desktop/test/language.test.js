'use strict'

/** The shell's words: both catalogs whole, and the app's language followed. */

const { describe, test, after, afterEach } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const vm = require('node:vm')

const {
  loadShell, readyShell, cleanup, electronStub, setSystemLocale, appMenuItem, findMenuItem, emitApp, closeEvent,
  windows, menubarWindow, ipcListeners, from,
} = require('./helpers')

const ROOT = path.join(__dirname, '..')
const EN = require('../src/locales/en-US.json')
const ZH = require('../src/locales/zh-CN.json')

after(cleanup)
afterEach(() => setSystemLocale('en-US'))

function leaves(node, at = '') {
  return Object.entries(node).flatMap(([key, value]) => (
    typeof value === 'string' ? [[at + key, value]] : leaves(value, `${at}${key}.`)
  ))
}

const settle = () => new Promise((resolve) => setImmediate(resolve))
const pickLanguage = async (value) => {
  await electronStub.session.defaultSession.cookies.set({ url: require('../src/origins').appOrigin(), name: 'locale', value })
  await settle()
}

describe('the catalogs', () => {
  test('hold the same keys and the same blanks, but for the roles Electron words in English', () => {
    const zh = Object.fromEntries(leaves({ ...ZH, role: {} }))
    const blanks = (text) => [...new Set(text.match(/\{\{\w+\}\}/g))].sort()
    assert.deepEqual(Object.keys(zh).sort(), leaves(EN).map(([key]) => key).sort())
    for (const [key, words] of leaves(EN)) assert.deepEqual(blanks(zh[key]), blanks(words), key)
  })

  test('hold every key the shell and its pages read', () => {
    const sources = fs.readdirSync(path.join(ROOT, 'src'), { recursive: true })
      .filter((file) => file.endsWith('.js')).map((file) => path.join('src', file))
    const missing = []
    const read = (file, pattern, prefix, catalog) => {
      const known = new Map(leaves(catalog))
      for (const [, key] of fs.readFileSync(path.join(ROOT, file), 'utf8').matchAll(pattern)) {
        if (!known.has(prefix + key)) missing.push(`${file}: ${prefix}${key}`)
      }
    }
    for (const file of sources) {
      read(file, /\bt\('([\w.-]+)'/g, '', EN)
      read(file, /\brole\('(\w+)'\)/g, 'role.', ZH)
    }
    for (const page of ['setup', 'outage']) {
      read(`${page}/${page}.js`, /\bwords\('(\w+)'/g, `${page}.`, EN)
      read(`${page}/${page}.html`, /data-copy="(\w+)"/g, `${page}.`, EN)
    }
    assert.deepEqual(missing, [])
    // The start-up steps and the indexes are read by id.
    assert.deepEqual(require('../src/desktopSettings').INDEXES, Object.keys(EN.tray.index))
    const { stepsFor } = require('../src/stack/plan')
    assert.deepEqual(stepsFor({ firstRun: true, externalDb: false }), Object.keys(EN.setup.step))
  })
})

test('no menu, dialog or notification is worded in the source', () => {
  const found = fs.readdirSync(path.join(ROOT, 'src')).filter((file) => file.endsWith('.js')).flatMap((file) => (
    [...fs.readFileSync(path.join(ROOT, 'src', file), 'utf8')
      .matchAll(/\b(?:label|title|message|detail|body|text|error|description): (?:'(?:[A-Z][^']*[a-z]|[^' ]+ )[^']*'|`[^`]*[a-z]{2} [^`]*`)/g)]
      .map(([text]) => `${file}: ${text}`)
  ))
  assert.deepEqual(found, [])
})

describe('the language', () => {
  test('is the app\'s own choice, and the menus follow a change of it', async () => {
    await readyShell({
      edition: 'saas', settings: { reachedApp: true, appChrome: true }, platform: 'darwin', language: 'zh-CN',
    })
    assert.ok(appMenuItem('新建对话'))
    const template = electronStub.Menu.getApplicationMenu().items
    // No role is left to Electron, which would word it in English.
    assert.equal(findMenuItem(template, (item) => item.role && !item.label), null)
    assert.match(findMenuItem(template, (item) => item.role === 'quit').label, /^退出 LangAlpha/)

    await pickLanguage('en-US')
    assert.ok(appMenuItem('New Thread'))
    assert.equal(appMenuItem('新建对话'), null)
    emitApp('will-quit', closeEvent())
  })

  test('reaches what is on screen beyond the menus: the menu bar page, the badge and the icon\'s menu', async () => {
    await readyShell({
      edition: 'saas', platform: 'win32', language: 'en-US',
      settings: { reachedApp: true, appChrome: true },
    })
    const badges = []
    for (const win of windows) win.setOverlayIcon = (_icon, description) => badges.push(description)
    const bar = menubarWindow()
    ipcListeners.get('shell:set-attention')(from(bar, bar.loaded.at(-1)), { count: 2, threads: [] })
    assert.equal(badges.at(-1), '2 waiting')
    const loads = bar.loaded.length

    await pickLanguage('zh-CN')
    assert.equal(badges.at(-1), '2 条待处理')
    assert.equal(bar.loaded.length, loads + 1, 'the page words the panel and the notifications as it loads')
    const { trayMenuTemplate } = require('../src/trayMenu')
    const labels = trayMenuTemplate(require('../src/desktopSettings').normalize({
      menubar: { items: [{ kind: 'index', symbol: 'GSPC' }, { kind: 'stock', symbol: 'NVDA' }] },
    }), { traits: {}, appName: 'LangAlpha', actions: {} }).map((item) => item.label)
    assert.ok(labels.includes('标普 500') && labels.includes('NVDA'), labels.join())
    emitApp('will-quit', closeEvent())
  })

  test('is the last one picked, whatever order the reads come back in', async () => {
    await readyShell({
      edition: 'saas', settings: { reachedApp: true, appChrome: true }, platform: 'darwin', language: 'en-US',
    })
    const { cookies } = electronStub.session.defaultSession
    const read = cookies.get
    const held = []
    cookies.get = async (filter) => {
      const found = await read(filter)
      await new Promise((resolve) => held.push(resolve))
      return found
    }
    await pickLanguage('zh-CN')
    await pickLanguage('en-US')
    for (const land of held.reverse()) {
      land()
      await settle()
    }
    assert.equal(require('../src/language').current(), 'en-US')
    assert.ok(appMenuItem('New Thread'), 'the menus kept the language picked in between')
    emitApp('will-quit', closeEvent())
  })

  test('is the one kept on the server in use, not another\'s', async () => {
    loadShell()
    const { cookies } = electronStub.session.defaultSession
    await cookies.set({ url: 'http://one.example.com', name: 'locale', value: 'zh-CN' })
    await cookies.set({ url: 'http://two.example.com', name: 'locale', value: 'en-US' })
    setSystemLocale('zh-CN')
    const { current, follow, refresh } = require('../src/language')
    let origin = 'http://two.example.com'
    await follow({ appOrigin: () => origin })
    assert.equal(current(), 'en-US')
    origin = 'http://one.example.com:5173'
    await refresh()
    assert.equal(current(), 'zh-CN')
    setSystemLocale('en-US')
    origin = 'http://three.example.com'
    await refresh()
    assert.equal(current(), 'en-US', 'a server with no choice yet has the system\'s')
  })

  test('is the system\'s until the app has one, by prefix, and English for one with no words here', () => {
    loadShell()
    const { current } = require('../src/language')
    for (const [system, shown] of [['zh-CN', 'zh-CN'], ['zh-TW', 'zh-CN'], ['en-GB', 'en-US'], ['fr', 'en-US'], ['', 'en-US']]) {
      setSystemLocale(system)
      assert.equal(current(), shown, system)
    }
  })
})

describe('a local page', () => {
  /** The outage page's scripts run on what `pageQuery` opens it with. */
  function outagePage(system, query) {
    setSystemLocale(system)
    loadShell()
    const { pageQuery } = require('../src/language')
    const elements = new Map()
    const element = (id, data = {}) => {
      if (!elements.has(id)) {
        const own = { dataset: data, addEventListener() {}, replaceChildren(...parts) { this.textContent = parts.map((p) => p.textContent ?? p).join('') } }
        elements.set(id, own)
      }
      return elements.get(id)
    }
    const html = fs.readFileSync(path.join(ROOT, 'outage', 'outage.html'), 'utf8')
    const marked = [...html.matchAll(/id="([\w-]+)"[^>]*data-copy="(\w+)"/g)].map(([, id, copy]) => element(id, { copy }))
    const document = {
      documentElement: { dataset: {} },
      getElementById: (id) => element(id),
      createElement: () => ({}),
      querySelectorAll: () => marked,
    }
    const context = vm.createContext({
      document,
      location: { search: `?${new URLSearchParams({ ...pageQuery('outage'), ...query })}` },
      window: { addEventListener() {} },
      URLSearchParams, setInterval: () => 0, clearInterval() {},
    })
    for (const file of ['src/pageCopy.js', 'outage/outage.js']) {
      vm.runInContext(fs.readFileSync(path.join(ROOT, file), 'utf8'), context)
    }
    return { text: (id) => element(id).textContent, document }
  }

  test('is worded in the shell\'s language, for the edition and what went wrong', () => {
    const hosted = outagePage('zh-CN', { edition: 'saas', reason: 'captive-portal' })
    assert.equal(hosted.document.documentElement.lang, 'zh-CN')
    assert.equal(hosted.text('title'), ZH.outage['captive-portal'].title)
    assert.equal(hosted.text('browser'), ZH.outage['captive-portal'].browser)
    assert.equal(hosted.text('retry'), ZH.outage.retry)

    const own = outagePage('en-US', { edition: 'oss', reason: 'server-error' })
    assert.equal(own.text('title'), EN.outage['own-server-error'].title)
    assert.equal(own.text('hint'), EN.outage['own-server-error'].hint.replaceAll('`', ''))
    // Being offline reads the same on both editions.
    assert.equal(outagePage('en-US', { edition: 'oss', reason: 'offline' }).text('title'), EN.outage.offline.title)
  })
})
