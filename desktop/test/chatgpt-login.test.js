'use strict'

const { after, before, test } = require('node:test')
const assert = require('node:assert/strict')
const http = require('node:http')
const { PassThrough } = require('node:stream')
const { EventEmitter } = require('node:events')
const { cleanup, loadShell, opened } = require('./helpers')

let login
before(() => {
  loadShell({ edition: 'oss', serverUrl: 'https://app.example.com' })
  login = require('../src/chatgptLogin')
})
after(cleanup)

const machine = 'a'.repeat(32)
const account = 'b'.repeat(64)
const place = { name: 'My Ubuntu', login: 'owner' }

test('only a fixed entry point in the paired home or WSL environment', () => {
  assert.equal(login.launch('../' + machine, 'official'), null)
  assert.equal(login.launch(machine, 'other'), null)
  assert.equal(login.launch([machine], 'official'), null)
  const [file, args] = login.launch(machine, 'official')
  assert.equal(file, '/bin/sh')
  assert.match(args[0].replaceAll('\\', '/'), new RegExp('/computers/' + machine + '/chatgpt/login$'))
  const [exe, argv] = login.launch(machine, 'codex', place)
  assert.match(exe, /System32\\wsl.exe$/)
  assert.deepEqual(argv, ['-d', place.name, '-u', place.login, '--cd', '~', '--exec', '/bin/sh',
    '.langalpha/computers/' + machine + '/codex/login', '--desktop'])
})

const url = 'https://auth.openai.com/api/accounts/authorize?state=s&redirect_uri=http%3A%2F%2F127.0.0.1%3A14563%2Fauth%2Fcallback&response_type=code&code_challenge_method=S256&code_challenge=c'

test('opens only the OpenAI authorize endpoint with one fixed redirect and state', () => {
  assert.equal(login.authorization(url).href, url)
  for (const bad of [url.replace('openai.com', 'example.com'), url.replace('14563', '14562'), url + '&state=other', url + '#x', url.replace('S256', 'plain')]) {
    assert.equal(login.authorization(bad), null)
  }
})

function runner(method = 'codex') {
  const child = Object.assign(new EventEmitter(), {
    stdout: new PassThrough(), stdin: new PassThrough(), exitCode: null, kill() { child.killed = true },
  })
  const codes = []
  const controller = new AbortController()
  const result = login.runLogin(['test', []], method, code => codes.push(code), controller.signal, () => child)
  return { child, codes, controller, result }
}

test('one matching browser callback reaches the runner and cancellation can still close its input', async t => {
  let callback
  t.mock.method(http, 'createServer', handler => {
    callback = handler
    return Object.assign(new EventEmitter(), {
      listen(port, host, ready) { ready() }, close() {}, closeAllConnections() {},
    })
  })
  const { child, controller, result } = runner('official')
  t.after(() => controller.abort())
  child.stdout.write(JSON.stringify({ url }) + '\n')
  assert.equal(opened.at(-1), url)
  function navigate(state) {
    let status
    const response = { writeHead(code) { status = code; return response }, end() {} }
    callback({ method: 'GET', headers: { host: '127.0.0.1:14563' }, url: '/auth/callback?code=sample&state=' + state }, response)
    return status
  }
  assert.equal(navigate('wrong'), 404)
  assert.equal(child.stdin.read(), null)
  assert.equal(navigate('s'), 200)
  assert.deepEqual(JSON.parse(child.stdin.read()), { code: 'sample', state: 's' })
  assert.equal(child.stdin.writableEnded, false)
  assert.equal(navigate('s'), 404)
  controller.abort()
  assert.equal(await result, null)
  assert.ok(child.stdin.destroyed)
})

test('the device code stays separate from the final verified account', async () => {
  const { child, codes, result } = runner()
  child.stdout.write('{"code":"TEST-')
  child.stdout.write('ONLY"}\r\n')
  assert.deepEqual(codes, ['TEST-ONLY'])
  assert.equal(opened.at(-1), 'https://auth.openai.com/codex/device')
  child.stdout.write(JSON.stringify({ account }) + '\n')
  child.emit('close', 0)
  assert.equal(await result, account)
})

test('cancel, malformed output, and an unsuccessful exit cannot select a route', async () => {
  for (const fail of ['abort', 'invalid', 'exit']) {
    const { child, controller, result } = runner()
    child.stdout.write('{"code":"TEST-ONLY"}\n')
    if (fail === 'abort') controller.abort()
    if (fail === 'invalid') child.stdout.write('invalid\n')
    child.stdout.write(JSON.stringify({ account }) + '\n')
    child.emit('close', fail === 'exit' ? 1 : 0)
    assert.equal(await result, null)
    assert.ok(child.stdin.destroyed)
  }
})

test('Windows can retry while a cancelled WSL lookup is still pending', async () => {
  const { electronStub, from, ipcHandlers, ipcListeners, onPlatform } = require('./helpers')
  const lookups = []
  login.registerIpc({ loginPlace: () => new Promise(resolve => lookups.push(resolve)) })
  const event = from(new electronStub.BrowserWindow(), 'https://app.example.com/settings')
  const start = () => onPlatform('win32', () => ipcHandlers.get('shell:chatgpt-login')(event, {
    machine, method: 'official', fingerprint: 'here',
  }))
  const first = start()
  ipcListeners.get('shell:cancel-chatgpt-login')(event)
  const second = start()
  assert.equal(lookups.length, 2)
  lookups[0](place)
  assert.equal(await first, null)
  assert.equal(await start(), null)
  assert.equal(lookups.length, 2)
  lookups[1](null)
  assert.equal(await second, null)
})

test('a different Codex member is reported without returning an account', async () => {
  const { child, result } = runner()
  child.stdout.write('{"code":"TEST-ONLY"}\n')
  child.emit('close', 4)
  assert.deepEqual(await result, { error: 'account_changed' })
})

test('official sign-in reports a different account after opening the browser', async t => {
  t.mock.method(http, 'createServer', () => Object.assign(new EventEmitter(), {
    listen(port, host, ready) { ready() }, close() {}, closeAllConnections() {},
  }))
  const { child, result } = runner('official')
  child.stdout.write(JSON.stringify({ url }) + '\n')
  child.emit('close', 4)
  assert.deepEqual(await result, { error: 'account_changed' })
})
