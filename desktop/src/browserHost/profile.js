'use strict'

const crypto = require('node:crypto')
const { EventEmitter } = require('node:events')
const fs = require('node:fs')
const path = require('node:path')
const electron = require('electron')

const cookies = require('./cookies')

// The session the agent's tabs browse in: never the app's own, so nothing the
// agent opens can reach the app's cookies or token. While the computer keeps
// sign-ins it is one on disk; otherwise each browser gets one in memory, which
// goes with its last tab.

const PERSIST_PARTITION = 'persist:langalpha-browser'

// The sessions made for the tabs. The app's `web-contents-created` hook asks
// here so it leaves them out of the app's own policy.
const browserSessions = new WeakSet()

const isBrowserSession = (ses) => Boolean(ses) && browserSessions.has(ses)

/**
 * The tabs' user agent: Chrome's, at the Chromium version the app runs. The
 * default adds the app's name and `Electron/<v>`, which some sites refuse as an
 * unsupported browser, though the page runs on that very Chromium. The version
 * is reduced to its major, as Chrome itself reports it.
 */
function browserUserAgent(fallback = electron.app.userAgentFallback, appName = electron.app.getName?.()) {
  if (!fallback) return fallback
  const own = appName ? new RegExp(`\\s${appName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(/\s+/g, '')}/\\S+`, 'g') : null
  let ua = fallback.replace(/\sElectron\/\S+/g, '')
  if (own) ua = ua.replace(own, '')
  return ua.replace(/Chrome\/(\d+)[\d.]*/, 'Chrome/$1.0.0.0')
}

// A download's path as the Mac's default volume tells files apart: it ignores
// normalization and folds case in full, so `Report.pdf` is `report.pdf`, `ß`
// is `ss` and `ς` is `σ`. JavaScript has no case fold and `toLowerCase` misses
// the last two; the upper case of the lower case joins every pair the volume does.
const placeKey = (p) => p.normalize('NFC').toLowerCase().toUpperCase()

/**
 * A name that is not yet taken in `dir`, from what the server suggested: not on
 * disk, and not in `taken`, the `placeKey`s of downloads under way.
 */
function freePath(dir, suggested, taken = new Set()) {
  const base = path.basename(String(suggested || '')).replace(/[/\\:]/g, '_').trim() || 'download'
  const ext = path.extname(base)
  const stem = base.slice(0, base.length - ext.length) || 'download'
  let candidate = path.join(dir, base)
  for (let n = 1; fs.existsSync(candidate) || taken.has(placeKey(candidate)); n += 1) candidate = path.join(dir, `${stem} (${n})${ext}`)
  return candidate
}

// What `Browser.setDownloadBehavior` asks for, in Chrome's names.
const DOWNLOAD_BEHAVIORS = new Set(['allow', 'allowAndName', 'deny', 'default'])

/**
 * Where a download goes: `allowAndName` under its guid in the folder the agent
 * named (the engine renames it), `allow` under its own name there, `default`
 * in the app's own folder for them. Never the person's Downloads: a page the
 * agent visits must not drop files there.
 */
function savePathFor({ behavior, downloadPath }, guid, suggested, defaultDir, taken) {
  if (behavior === 'allowAndName' && downloadPath) return path.join(downloadPath, guid)
  if (behavior === 'allow' && downloadPath) return freePath(downloadPath, suggested, taken)
  if (behavior === 'default') return freePath(defaultDir, suggested, taken)
  return null
}

/**
 * Emits `download` with a `Browser.downloadWillBegin` or `Browser.downloadProgress`
 * method and its params, as Chrome reports a download to a client that set
 * `eventsEnabled`.
 */
function createProfile({
  electron: e = electron,
  downloadsDir = () => path.join(e.app.getPath('userData'), 'browser-downloads'),
  log = console,
} = {}) {
  const profile = new EventEmitter()
  let choice = { signins: false, revision: -Infinity }
  let current = null
  // Bumped whenever what the tabs are signed in to stops being what it was: the
  // sign-ins choice switched, the kept profile was erased, or a browser's own
  // temporary session went with its last tab. Work begun before compares it.
  let generation = 0
  // No behavior until the engine sets one, which denies: a page opened by hand
  // drops nothing anywhere.
  let downloads = { behavior: null, downloadPath: null }
  // Cookie writes under way: an erase waits for them, so none lands after it.
  const writing = new Set()
  // Erases under way: a write begun during one would miss its wait and could land after its clear.
  let erasing = 0
  // Bumped by each clear of the cookies, which stops a write begun before it
  // as a sign-out does, but leaves what the tabs are signed in to (`generation`):
  // a sign-in the person finishes afterwards lands, as it would in Chrome.
  let clears = 0
  // Where downloads under way save: two of one name that begin before either
  // file exists would otherwise both be handed the same free path.
  const placed = new Set()
  // Downloads under way. Chromium keeps one going past its tab, so whatever
  // ends the profile the tabs were in ends these too, or a transfer signed in
  // there would go on writing after it.
  const active = new Set()
  const endDownloads = () => { for (const item of [...active]) item.cancel() }

  function placeDownload(event, item) {
    if (item.getSavePath()) return
    const guid = crypto.randomUUID()
    const suggested = item.getFilename()
    const report = (method, params) => profile.emit('download', method, { guid, ...params })
    let savePath = null
    try {
      savePath = savePathFor(downloads, guid, suggested, downloadsDir(), placed)
      if (savePath) {
        placed.add(placeKey(savePath))
        fs.mkdirSync(path.dirname(savePath), { recursive: true })
        item.setSavePath(savePath)
      }
    } catch (err) {
      log.warn?.(`[browser] could not place a download: ${err.message}`)
      if (savePath) placed.delete(placeKey(savePath))
      savePath = null
    }
    report('Browser.downloadWillBegin', { frameId: '', url: item.getURL(), suggestedFilename: suggested })
    const progress = (state, extra = {}) => report('Browser.downloadProgress', {
      totalBytes: item.getTotalBytes(), receivedBytes: item.getReceivedBytes(), state, ...extra,
    })
    if (!savePath) {
      event.preventDefault()
      progress('canceled')
      return
    }
    active.add(item)
    item.on('updated', () => progress('inProgress'))
    item.once('done', (_event, state) => {
      active.delete(item)
      placed.delete(placeKey(savePath))
      if (state === 'completed') progress('completed', { filePath: savePath })
      else progress('canceled')
    })
  }

  function prepare(partition) {
    const ses = e.session.fromPartition(partition)
    if (browserSessions.has(ses)) return ses
    browserSessions.add(ses)
    // Fullscreen is refused: a page in it would cover the app's window, or the
    // screen from the park window, where no one sees it to leave it.
    const permitted = (permission) => permission === 'clipboard-sanitized-write'
    ses.setPermissionRequestHandler((_wc, permission, callback) => callback(permitted(permission)))
    ses.setPermissionCheckHandler((_wc, permission) => permitted(permission))
    const ua = browserUserAgent()
    if (ua) ses.setUserAgent(ua)
    // Placed with no dialog, which in an app that may have no window would be a
    // modal the person never asked for.
    ses.on('will-download', placeDownload)
    return ses
  }

  /** The session the next tab opens in, per the sign-in choice. Open tabs keep theirs. */
  function session() {
    current ||= prepare(choice.signins ? PERSIST_PARTITION : `langalpha-browser-${crypto.randomBytes(8).toString('hex')}`)
    return current
  }

  /** Let go of a temporary session, and what it holds with it. */
  function dropTemporary() {
    if (!current || choice.signins) return
    const old = current
    current = null
    generation += 1
    Promise.resolve(old.clearStorageData?.()).catch(() => {})
  }

  return Object.assign(profile, {
    session,
    generation: () => generation,
    /** Whether the runtime's choice would move the tabs to another profile. */
    switches: ({ signins, revision }) => revision >= choice.revision && Boolean(signins) !== choice.signins,
    /**
     * The runtime's choice, dropped when older than the one already taken. Only
     * a switch of the sign-ins choice changes the session: a newer revision
     * alone (another setting saved) leaves the open browser's session as it is.
     */
    setChoices({ signins, revision }) {
      if (revision < choice.revision) return
      const switched = Boolean(signins) !== choice.signins
      if (switched) {
        endDownloads()
        dropTemporary()
      }
      choice = { signins: Boolean(signins), revision }
      if (switched) {
        current = null
        generation += 1
      }
    },
    async eraseSignins() {
      const ses = prepare(PERSIST_PARTITION)
      generation += 1
      erasing += 1
      // An erase starts the choices over: the runtime erases first when another
      // computer pairs, whose saves may be numbered below this one's.
      choice = { ...choice, revision: -Infinity }
      endDownloads()
      try {
        // The bump stops each write before its next cookie; the one in flight lands first.
        await Promise.allSettled([...writing])
        await ses.clearStorageData()
        await ses.clearCache()
      } finally {
        erasing -= 1
      }
    },
    /**
     * The browser's last tab closed: a temporary session goes with it, as a
     * browser's own profile would, and so does where its downloads went, so
     * the next browser drops nothing until its engine says where. Downloads
     * under way end, as a browser's do when it quits.
     */
    browserClosed() {
      downloads = { behavior: null, downloadPath: null }
      endDownloads()
      dropTemporary()
    },
    /** `Browser.setDownloadBehavior`'s choice, for every tab. */
    setDownloadBehavior({ behavior, downloadPath } = {}) {
      if (!DOWNLOAD_BEHAVIORS.has(behavior)) throw new Error(`Unknown download behavior: ${behavior}`)
      const named = behavior === 'allow' || behavior === 'allowAndName'
      if (named && !(typeof downloadPath === 'string' && path.isAbsolute(downloadPath))) {
        throw new Error('downloadPath must be an absolute path')
      }
      downloads = { behavior, downloadPath: named ? downloadPath : null }
    },
    getCookies: async () => (await session().cookies.get({})).map(cookies.toCdp),
    setCookies(params) {
      if (erasing) return Promise.resolve(0)
      const at = generation
      const cleared = clears
      const write = cookies.setCookies(session(), params, { log, stale: () => generation !== at || clears !== cleared })
      writing.add(write)
      return write.finally(() => writing.delete(write))
    },
    /** Reported done only once no write begun before it can land after it. */
    async clearCookies() {
      clears += 1
      await Promise.allSettled([...writing])
      await session().clearStorageData({ storages: ['cookies'] })
    },
  })
}

module.exports = { createProfile, browserUserAgent, isBrowserSession, freePath, savePathFor, PERSIST_PARTITION }
