'use strict'

const { execFile } = require('node:child_process')
const { existsSync } = require('node:fs')
const path = require('node:path')
const { isLoopbackHost } = require('./remoteControlState')

function trustedOrigin(value, config) {
  try {
    const url = new URL(value)
    if (value !== url.origin || (config.isSaas && value !== config.pairingOrigin)) return false
    return url.protocol === 'https:' || (url.protocol === 'http:' && isLoopbackHost(url.hostname))
  } catch {
    return false
  }
}

const pairedKey = (s) => s.supported && s.paired && s.service === 'on' && s.helper !== 'refused'
  ? s.fingerprint : null

const matches = (a, b) => a.account === b.account && a.origin === b.origin && a.fingerprint === b.fingerprint

// Only 'bound' holds a usable host binding. A failed transition stays closed
// until an account request reconciles disk again. 'retiring' retries cleanup.
function controller({ run, config, remote, confirm, openFolder, openSettings }) {
  let state = { phase: 'unknown' }
  let tail = Promise.resolve()
  const enqueue = (fn) => {
    const next = tail.then(fn)
    tail = next.catch(() => {})
    return next
  }

  async function retire() {
    if (state.phase !== 'off') {
      state = { phase: 'retiring' }
      await run('disconnect')
    }
    state = { phase: 'off' }
  }

  async function reconcile(scope, computer) {
    state = { phase: 'unknown', cleanupScope: scope }
    const binding = JSON.parse(await run('binding'))
    if (binding && (!matches(binding, scope) || (computer && binding.computer !== computer))) {
      await retire()
    } else if (binding) {
      state = { phase: 'bound', scope, binding }
      return binding
    }
    state = { phase: 'off', scope }
    return { state: 'off', fingerprint: scope.fingerprint }
  }

  async function handle(request, win) {
    const { account, action, computer } = request
    // A hosted page using relative API paths reports its own origin. The
    // native confirmation and File Provider must use the paired API directly.
    const origin = config.isSaas && config.appOrigin && request.origin === config.appOrigin
      ? config.pairingOrigin : request.origin
    const fingerprint = pairedKey(remote.status())
    const scope = { account, origin, fingerprint }
    if (state.phase === 'retiring') await retire()
    if (!fingerprint || (action === 'account' && (!account || !trustedOrigin(origin, config)))) {
      await retire()
      return null
    }
    const off = { state: 'off', fingerprint }
    if (action === 'account') {
      if (!state.scope || !matches(scope, state.scope)) return reconcile(scope)
      return state.binding ?? off
    }
    // A failed host read may leave a session on disk. Only its matching
    // account can retire it, with no authority to open or renew it.
    const authority = action === 'disconnect' ? state.scope ?? state.cleanupScope : state.scope
    if (!authority || !matches(scope, authority)) return null
    switch (action) {
      case 'authorize':
        if (state.phase === 'bound' || typeof computer !== 'string' || !computer) return null
        state = { phase: 'off', scope }
        if (!await confirm(win, origin) || pairedKey(remote.status()) !== fingerprint) return null
        state = { phase: 'approved', scope, computer }
        return off
      case 'connect': {
        const target = state.phase === 'bound' ? state.binding.computer : state.computer
        if (!target || target !== computer || request.fingerprint !== fingerprint) return null
        const { token, expires } = request
        if (typeof token !== 'string' || !token.startsWith('finder1.' + computer + '.')
            || !Number.isSafeInteger(expires) || expires <= Date.now() / 1000) return null
        state = { phase: 'unknown', cleanupScope: scope }
        const result = await run('connect', { ...scope, computer, token, expires })
        if (result !== 'on' && result !== 'approval') throw new Error('Finder did not connect')
        const current = await reconcile(scope, computer)
        return current.state === 'off' ? null : current
      }
      case 'refresh': {
        if (state.phase !== 'bound') return off
        const current = await reconcile(scope, state.binding.computer)
        if (current.state === 'on' && current.expires > Date.now() / 1000) await run('refresh')
        return current
      }
      case 'disconnect':
        await retire()
        return off
      case 'open':
        if (state.phase !== 'bound') return null
        if (state.binding.state === 'approval') await openSettings()
        else await openFolder(await run('root'))
        return state.binding
      default: return null
    }
  }

  // The helper can stop or be replaced outside the renderer. Never hold
  // up Remote Control while File Provider drains outstanding changes.
  function checkPairing(status) {
    const key = pairedKey(status)
    void enqueue(async () => {
      if (state.phase === 'retiring' || !key) return retire()
      // Before a renderer authenticates, use the stored key for cleanup
      // only. A matching pairing grants no account or file access.
      if (state.phase === 'unknown' && !state.cleanupScope) {
        const binding = JSON.parse(await run('binding'))
        if (!binding) {
          state = { phase: 'off' }
          return
        }
        state = { phase: 'unknown', cleanupScope: binding }
      }
      const previous = state.scope?.fingerprint ?? state.cleanupScope?.fingerprint
      if (previous && previous !== key) await retire()
    }).catch(() => console.warn('[remote] Finder cleanup will retry'))
  }
  remote.onStatus?.(checkPairing)
  checkPairing(remote.status())
  return { dispatch: (request, win) => enqueue(() => handle(request, win)) }
}

// Only one renderer renews. The menu bar can maintain an existing
// connection after the main window closes, but cannot request approval.
function acceptsFinder(win, main, isMenubar, action) {
  if (main) return win === main
  return isMenubar(win) && ['account', 'refresh', 'connect', 'disconnect'].includes(action)
}

function registerFinder(remote, mainWindow, isMenubar) {
  const { app, dialog, ipcMain, shell } = require('electron')
  const { appSenderWindow } = require('./sender')
  const config = require('./config')
  const { LOGIN_ITEMS_URL } = require('./remoteControl')
  const bundle = path.resolve(path.dirname(process.execPath), '../Helpers/LangAlpha Files.app')
  const host = path.join(bundle, 'Contents/MacOS/FilesHost')
  const available = process.platform === 'darwin' && app.isPackaged
    && Number.parseInt(process.getSystemVersion(), 10) >= 13 && existsSync(host)

  if (!available) {
    ipcMain.handle('shell:finder', () => null)
    return
  }

  function invoke(executable, args, input) {
    return new Promise((resolve, reject) => {
      const child = execFile(executable, args, { timeout: 30000 }, (error, stdout) => {
        if (error) reject(new Error('LangAlpha Files could not complete this operation'))
        else resolve(stdout.trim())
      })
      child.stdin.on('error', () => {}) // Early exit is reported by execFile.
      child.stdin.end(input && JSON.stringify(input))
    })
  }

  let registered = false
  const files = controller({
    config, remote,
    async run(operation, input) {
      if (!registered) {
        // No registration on a Mac that has never opted in.
        if (operation !== 'connect' && await invoke(host, ['configured']) === 'no') {
          return operation === 'binding' ? 'null' : 'off'
        }
        // Launch Services discovers extensions when their containing app opens.
        await invoke('/usr/bin/open', ['-gj', bundle, '--args', 'status'])
        registered = true
      }
      return invoke(host, [operation], input)
    },
    async confirm(win, origin) {
      const { response } = await dialog.showMessageBox(win, {
        type: 'question', message: 'Show LangAlpha Files in Finder?',
        detail: 'This Mac will keep downloaded files and conversation transcripts from ' + origin
          + '. Local apps and agents can read these files and make edits under your account. macOS may keep copies after you disconnect. '
          + 'This includes shared spaces and conversations you can access. Changes to writable Drive files, '
          + 'profile, memory, workflows and automations sync back.',
        buttons: ['Cancel', 'Show in Finder'], defaultId: 0, cancelId: 0,
      })
      return response === 1
    },
    openSettings: () => shell.openExternal(LOGIN_ITEMS_URL),
    async openFolder(folder) {
      if (!path.isAbsolute(folder) || await shell.openPath(folder)) throw new Error('Could not open Finder')
    },
  })
  ipcMain.handle('shell:finder', (event, request) => {
    if (!request || typeof request !== 'object') return null
    const win = appSenderWindow(event, {
      accepts: (w) => acceptsFinder(w, mainWindow(), isMenubar, request.action),
    })
    return win ? files.dispatch(request, win) : null
  })
}

module.exports = { acceptsFinder, controller, registerFinder, trustedOrigin }
