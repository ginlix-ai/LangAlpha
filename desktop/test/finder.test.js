'use strict'
const assert = require('node:assert/strict')
const { test } = require('node:test')
const { acceptsFinder, controller, trustedOrigin } = require('../src/finder')

const origin = 'https://api.example.com'
const config = { isSaas: true, appOrigin: 'https://app.example.com', pairingOrigin: origin }
const computer = 'computer'
const account = 'owner'
const fingerprint = 'key'
const lease = { computer, fingerprint, token: 'finder1.computer.test', expires: 4000000000 }

function fixture(binding = null) {
  const status = { supported: true, paired: true, fingerprint, service: 'on', helper: 'connected' }
  let allowed = true
  let online = true
  let observe
  const calls = []
  const files = controller({
    remote: { status: () => status, onStatus: fn => { observe = fn } }, config,
    async confirm(win, api) {
      assert.equal(api, config.pairingOrigin)
      return allowed
    },
    async run(op, input) {
      calls.push(op)
      if (!online) throw Error('host unavailable')
      if (op === 'binding') return JSON.stringify(binding)
      if (op === 'disconnect') binding = null
      if (op === 'connect') {
        const { token, ...rest } = input
        assert.equal(token, lease.token)
        binding = { ...rest, state: 'on' }
        return 'on'
      }
      return 'off'
    },
  })
  const ask = (action, input) => files.dispatch({ action, account, origin, ...input })
  const connect = async () => {
    await ask('account')
    await ask('authorize', { computer })
    return ask('connect', lease)
  }
  return { status, ask, connect, calls, notify: () => observe(status), online: value => { online = value }, refuse: () => { allowed = false } }
}

test('a Finder lease only goes to the configured API or an approved secure OSS origin', () => {
  assert.ok(trustedOrigin(origin, config))
  assert.ok(trustedOrigin('http://127.0.0.1:8000', { isSaas: false }))
  for (const value of ['https://api.example.com.evil', 'https://a@api.example.com', origin + '/path', 'http://localhost:8000']) {
    assert.equal(trustedOrigin(value, config), false)
  }
  assert.equal(trustedOrigin('http://example.com', { isSaas: false }), false)
})

test('a web page cannot enable Finder without native confirmation, even on this Mac', async () => {
  const f = fixture()
  await f.ask('account')
  assert.equal(await f.ask('connect', lease), null)
  f.refuse()
  assert.equal(await f.connect(), null)
  assert.ok(!f.calls.includes('connect'))
})

test('a hosted page using relative API paths binds Finder to the configured pairing API', async () => {
  const f = fixture()
  const page = { origin: config.appOrigin }
  assert.deepEqual(await f.ask('account', page), { state: 'off', fingerprint })
  await f.ask('authorize', { ...page, computer })
  const binding = await f.ask('connect', { ...page, ...lease })
  assert.equal(binding.state, 'on')
  assert.equal(binding.origin, config.pairingOrigin)
  assert.equal((await f.ask('refresh', page)).state, 'on')
  assert.equal(await f.ask('connect', { ...lease, origin: config.appOrigin + '.evil' }), null)
  assert.equal((await f.ask('disconnect', page)).state, 'off')
})

test('a cancelled second authorization retires the abandoned approval', async () => {
  const f = fixture()
  await f.ask('account')
  await f.ask('authorize', { computer })
  f.refuse()
  assert.equal(await f.ask('authorize', { computer }), null)
  assert.equal(await f.ask('connect', lease), null)
})

test('renewal is bound to this fingerprint, computer, account and origin, and never returns the token', async () => {
  const f = fixture()
  assert.equal((await f.connect()).state, 'on')
  assert.ok(!('token' in await f.ask('connect', lease)))
  for (const field of ['fingerprint', 'account', 'computer', 'origin']) {
    assert.equal(await f.ask('connect', { ...lease, [field]: 'other' }), null)
  }
  assert.equal(f.calls.filter((op) => op === 'connect').length, 2)
  await f.ask('account', { account: 'next' })
  assert.equal(f.calls.at(-1), 'disconnect')
  assert.equal(await f.ask('connect', lease), null)
})

test('a late renewal cannot undo sign-out, disconnect, pause or re-pairing', async () => {
  for (const action of ['signout', 'disconnect', 'pause', 'repair']) {
    const f = fixture()
    await f.connect()
    if (action === 'pause') f.status.service = 'off'
    if (action === 'repair') f.status.fingerprint = 'changed'
    const clear = action === 'disconnect' ? f.ask(action) : f.ask('account', { account: action === 'signout' ? null : account })
    const late = f.ask('connect', lease)
    await clear
    assert.equal(await late, null)
    assert.equal(f.calls.at(-1), 'disconnect')
  }
})

test('the containing app and extension retain their own sandbox entitlements', async () => {
  const { withoutHelper } = await import('../scripts/sign-mac.mjs')
  const { ignore } = withoutHelper({ app: '/Applications/LangAlpha.app' })
  const bundle = '/Applications/LangAlpha.app/Contents/Helpers/LangAlpha Files.app'
  assert.ok(ignore(bundle))
  assert.ok(ignore(bundle + '/Contents/PlugIns/LangAlphaFiles.appex'))
  assert.ok(!ignore(bundle + '.something'))
})

test('the Finder folder is named after the app, without the self-hosted mark', async () => {
  const { filesLabel } = await import('../scripts/sign-mac.mjs')
  assert.equal(filesLabel('/Applications/LangAlpha.app'), 'LangAlpha Files')
  assert.equal(filesLabel('/Applications/LangAlpha OSS.app'), 'LangAlpha Files')
  assert.equal(filesLabel('/Applications/Acme.app'), 'Acme Files')
})


test('a failed account switch cannot expose the previous binding to any operation', async () => {
  const f = fixture()
  await f.connect()
  f.online(false)
  const next = { account: 'next' }
  await assert.rejects(f.ask('account', next), /host unavailable/)
  f.online(true)
  for (const action of ['open', 'refresh', 'connect']) {
    assert.equal(await f.ask(action, { ...lease, ...next }), null)
  }
  assert.equal((await f.ask('account', next)).state, 'off')
  assert.equal(f.calls.at(-1), 'disconnect')
  assert.ok(!f.calls.includes('root'))
})

test('failed cleanup is retried before the same account can use Finder again', async () => {
  const f = fixture()
  await f.connect()
  f.online(false)
  await assert.rejects(f.ask('disconnect'), /host unavailable/)
  f.online(true)
  assert.equal(await f.ask('open'), null)
  assert.equal(f.calls.at(-1), 'disconnect')
  assert.equal((await f.ask('account')).state, 'off')
})

test('a remote pause or key replacement retires the domain even without a web sync', async () => {
  for (const change of [{ service: 'off' }, { fingerprint: 'other' }, { helper: 'refused' }]) {
    const f = fixture()
    await f.connect()
    Object.assign(f.status, change)
    f.notify()
    await new Promise(resolve => setImmediate(resolve))
    assert.equal(f.calls.at(-1), 'disconnect')
  }
})

test('only the main window can start Finder and the menu bar renews after it closes', () => {
  const main = {}
  const menu = {}
  const isMenu = (win) => win === menu
  for (const action of ['account', 'refresh', 'connect', 'disconnect']) {
    assert.equal(acceptsFinder(main, main, isMenu, action), true)
    assert.equal(acceptsFinder(menu, main, isMenu, action), false)
    assert.equal(acceptsFinder(menu, null, isMenu, action), true)
    assert.equal(acceptsFinder({}, null, isMenu, action), false)
  }
  for (const action of ['authorize', 'open']) {
    assert.equal(acceptsFinder(menu, null, isMenu, action), false)
    assert.equal(acceptsFinder(main, main, isMenu, action), true)
  }
})

test('a new pairing retires the old domain after a host read failed', async () => {
  const f = fixture()
  await f.connect()
  f.online(false)
  await assert.rejects(f.ask('refresh'), /host unavailable/)
  f.online(true)
  assert.equal(await f.ask('open'), null)
  f.status.fingerprint = 'replacement'
  f.notify()
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(f.calls.at(-1), 'disconnect')
})

test('Turn Off can retire a matching session after the host binding read fails', async () => {
  const f = fixture()
  await f.connect()
  f.online(false)
  await assert.rejects(f.ask('refresh'), /host unavailable/)
  f.online(true)
  assert.equal(await f.ask('disconnect', { account: 'other' }), null)
  assert.equal(await f.ask('disconnect', { origin: 'https://other.example' }), null)
  assert.equal(await f.ask('open'), null)
  assert.equal(await f.ask('connect', lease), null)
  assert.equal(f.calls.at(-1), 'binding')
  assert.equal((await f.ask('disconnect')).state, 'off')
  assert.equal(f.calls.at(-1), 'disconnect')
  assert.equal((await f.ask('account')).state, 'off')
  assert.equal(await f.ask('connect', lease), null)
})


test('a restart checks the persisted pairing without waiting for a renderer', async () => {
  const stale = fixture({ account, origin, fingerprint: 'old', computer })
  const same = fixture({ account, origin, fingerprint, computer })
  await new Promise(resolve => setImmediate(resolve))
  assert.deepEqual(stale.calls, ['binding', 'disconnect'])
  assert.deepEqual(same.calls, ['binding'])
  assert.equal(await same.ask('open'), null)
  assert.equal(await same.ask('connect', lease), null)
  same.status.fingerprint = 'new'
  same.notify()
  await new Promise(resolve => setImmediate(resolve))
  assert.deepEqual(same.calls, ['binding', 'disconnect'])
})
