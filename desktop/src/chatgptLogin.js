'use strict'

const { spawn } = require('node:child_process')
const http = require('node:http')
const os = require('node:os')
const path = require('node:path')
const { ipcMain, shell } = require('electron')
const { appSenderWindow } = require('./sender')
const { donePage, isProviderNavigation } = require('./oauth')
const { SYSTEM } = require('./windowsPc')

const CALLBACK = 'http://127.0.0.1:14563/auth/callback'
const AUTHORIZE = 'https://auth.openai.com/api/accounts/authorize'
const DEVICE = 'https://auth.openai.com/codex/device'

// Only the two entry points installed by relay prepare. The page never supplies
// a command, path, WSL distribution, Linux user or URL to open.
function launch(machine, method, place) {
  if (typeof machine !== 'string' || !/^[a-f0-9]{32}$/.test(machine)) return null
  if (method !== 'codex' && method !== 'official') return null
  const file = '.langalpha/computers/' + machine + '/' + (method === 'codex' ? 'codex' : 'chatgpt') + '/login'
  if (place) {
    return [path.win32.join(SYSTEM, 'wsl.exe'), [
      '-d', place.name, '-u', place.login, '--cd', '~', '--exec', '/bin/sh', file, '--desktop',
    ]]
  }
  return ['/bin/sh', [path.join(os.homedir(), file), '--desktop']]
}

function authorization(value) {
  if (typeof value !== 'string' || !value.startsWith(AUTHORIZE + '?')) return null
  const url = new URL(value)
  const params = url.searchParams
  if (url.hash || new Set(params.keys()).size !== params.size ||
      params.get('redirect_uri') !== CALLBACK || params.get('response_type') !== 'code' ||
      params.get('code_challenge_method') !== 'S256' || !params.get('code_challenge') ||
      !params.get('state')) return null
  return url
}

// The browser always returns to the OS running Electron. In particular, a
// Windows loopback request need not reach a listener in the helper's WSL.
function runLogin(command, method, onCode, signal, start = spawn) {
  return new Promise((resolve) => {
    const child = start(...command, {
      windowsHide: true, stdio: ['pipe', 'pipe', 'ignore'], env: { ...process.env, WSL_UTF8: '1' },
    })
    let server, account, rest = ''
    let finished = false
    let prompted = false
    const timer = setTimeout(cancel, (method === 'codex' ? 16 : 6) * 60000)
    function finish(result) {
      if (finished) return
      finished = true
      clearTimeout(timer)
      signal.removeEventListener('abort', cancel)
      server?.close()
      server?.closeAllConnections()
      child.stdin.destroy()
      if (child.exitCode === null) child.kill()
      resolve(result)
    }
    function cancel() { finish(null) }
    signal.addEventListener('abort', cancel, { once: true })
    child.once('error', cancel)
    child.stdin.on('error', cancel)
    child.stdout.on('error', cancel)
    child.once('close', (code) => {
      if (prompted && method === 'codex' && code === 4) return finish({ error: 'account_changed' })
      finish(code === 0 && account ? account : null)
    })
    if (signal.aborted) return cancel()

    function open(url) {
      if (!finished) shell.openExternal(url).catch(cancel)
    }
    function receive(message) {
      if (prompted) {
        if (account || typeof message.account !== 'string' || !/^[a-f0-9]{64}$/.test(message.account)) return cancel()
        account = message.account
        return
      }
      prompted = true
      if (method === 'codex') {
        if (typeof message.code !== 'string' || !/^[A-Z0-9-]{6,24}$/i.test(message.code)) return cancel()
        onCode(message.code)
        open(DEVICE)
        return
      }
      const url = authorization(message.url)
      if (!url) return cancel()
      let used = false
      server = http.createServer((req, res) => {
        let query
        try {
          if (req.url.startsWith('/auth/callback?')) query = new URL(req.url, CALLBACK).searchParams
        } catch { /* ignore unrelated requests */ }
        if (used || !query || req.headers.host !== '127.0.0.1:14563' || req.method !== 'GET' ||
            !isProviderNavigation(req.headers) || query.get('state') !== url.searchParams.get('state') ||
            new Set(query.keys()).size !== query.size || !(query.has('code') || query.has('error'))) {
          res.writeHead(404).end()
          return
        }
        used = true
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', Connection: 'close' })
        res.end(donePage(!query.has('error'), null, 'connector'))
        server.close()
        // The WSL process uses EOF to detect cancellation, including while
        // exchanging the grant. Keep its input open until the process exits.
        child.stdin.write(JSON.stringify(Object.fromEntries(query)) + '\n')
      })
      server.once('error', cancel)
      server.listen(14563, '127.0.0.1', () => open(url.href))
    }
    child.stdout.setEncoding('utf8')
    child.stdout.on('data', (chunk) => {
      if (finished) return
      rest += chunk
      if (rest.length > 16384) return cancel()
      const lines = rest.split('\n')
      rest = lines.pop()
      try {
        for (const line of lines) if (!finished) receive(JSON.parse(line))
      } catch { cancel() }
    })
  })
}

function registerIpc(remote) {
  let pending
  ipcMain.handle('shell:chatgpt-login', async (event, options) => {
    if (!appSenderWindow(event) || pending || !options || !options.fingerprint || !['darwin', 'win32'].includes(process.platform)) return null
    const { machine, method, fingerprint } = options
    const webContents = event.sender
    const controller = new AbortController()
    // Windows can still be locating WSL when the user cancels. Release
    // this slot immediately, and never clear a newer attempt in finally.
    const release = () => { if (pending?.abort === abort) pending = null }
    const abort = () => {
      release()
      controller.abort()
    }
    const navigate = (_event, _url, sameDocument, main) => {
      if (main && !sameDocument) abort()
    }
    pending = { sender: webContents, abort }
    webContents.once('destroyed', abort)
    webContents.once('render-process-gone', abort)
    webContents.on('did-start-navigation', navigate)
    try {
      let place
      if (process.platform === 'win32') {
        place = await remote.loginPlace(fingerprint)
        if (!place) return null
      } else {
        const status = remote.status()
        if (!status.paired || status.helper !== 'connected' || status.fingerprint !== fingerprint) return null
      }
      if (controller.signal.aborted || !appSenderWindow(event)) return null
      const command = launch(machine, method, place)
      if (!command) return null
      return await runLogin(command, method, (code) => appSenderWindow(event) && webContents.send('shell:chatgpt-code', code), controller.signal)
    } catch {
      return null
    } finally {
      release()
      webContents.removeListener('destroyed', abort)
      webContents.removeListener('render-process-gone', abort)
      webContents.removeListener('did-start-navigation', navigate)
    }
  })
  ipcMain.on('shell:cancel-chatgpt-login', (event) => {
    if (pending?.sender === event.sender && appSenderWindow(event)) pending.abort()
  })
}

module.exports = { registerIpc, launch, authorization, runLogin }
