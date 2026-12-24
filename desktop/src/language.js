'use strict'

const { app, session } = require('electron')

// The language the shell's own words are in: its menus, dialogs, notifications
// and two local pages.
//
// It is the app's, read where the app keeps it: the `locale` cookie on the app's
// origin, then the browser language, which is the order the page itself resolves
// in (web/src/lib/resolveLocale.ts). Reading the cookie rather than being told
// means every web build already deployed is followed, with nothing on the bridge.

const COPY = {
  'en-US': require('./locales/en-US.json'),
  'zh-CN': require('./locales/zh-CN.json'),
}
const DEFAULT = 'en-US'
const COOKIE = 'locale'

let chosen = null
let watching = null
let reads = 0

/** The system's language as Chromium gives it to a page, by language prefix where not exact. */
function systemLanguage() {
  const language = app.getLocale() || DEFAULT
  if (Object.hasOwn(COPY, language)) return language
  const prefix = `${language.split('-')[0]}-`
  return Object.keys(COPY).find((name) => name.startsWith(prefix)) || DEFAULT
}

function current() {
  return chosen || systemLanguage()
}

function find(key) {
  return key.split('.').reduce((node, part) => node?.[part], COPY[current()])
}

/** `key`'s words in the current language, `{{name}}` filled from `values`. */
function t(key, values = {}) {
  const words = find(key)
  if (typeof words !== 'string') return key
  return words.replace(/\{\{(\w+)\}\}/g, (_match, name) => String(values[name] ?? ''))
}

/**
 * A menu item with one of Electron's roles. Electron words its roles in English
 * whatever the language, so another language names them here and English leaves
 * them to it.
 */
function role(name) {
  const key = `role.${name}`
  return find(key) ? { role: name, label: t(key, { app: app.name }) } : { role: name }
}

/** What a local page is opened with: its section of the copy, since it can load nothing itself. */
function pageQuery(section) {
  return { lang: current(), copy: JSON.stringify(find(section)) }
}

/** Read the app's choice again, and tell the owner of the shell's words if it moved. */
async function refresh() {
  if (!watching) return
  // The latest read is the one that answers: the choice, or the origin it is
  // kept on, may have moved again while an earlier one was out.
  const read = ++reads
  const url = watching.appOrigin()
  let value = null
  try {
    if (url) value = (await session.defaultSession.cookies.get({ url, name: COOKIE }))[0]?.value
  } catch (err) {
    console.warn(`[language] could not read the app's language: ${err.message}`)
    return
  }
  if (read !== reads) return
  const before = current()
  chosen = Object.hasOwn(COPY, value || '') ? value : null
  if (current() !== before) watching.onChange?.()
}

/** Follow the app's language from here on. Resolves once the first answer is in; `onChange` hears the ones after it. */
async function follow({ appOrigin, onChange }) {
  watching = { appOrigin }
  session.defaultSession.cookies.on('changed', (_event, cookie) => {
    if (cookie.name === COOKIE) refresh()
  })
  await refresh()
  watching.onChange = onChange
}

module.exports = { current, t, role, pageQuery, follow, refresh, COPY }
