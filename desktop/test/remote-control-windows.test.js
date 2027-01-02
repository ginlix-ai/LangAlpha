'use strict'

// Remote control of a PC: the server's scripts do the work, so what is tested
// here is what the app makes of what they say, and what it must not do: start an
// environment by looking at it, run a script the person said no to, or leave one
// running for a connection that did not come about. No program is run.

const { test, describe, before, after, beforeEach } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')

const { loadShell, cleanup, tempDir, messageBoxes, setMessageBox, ipcHandlers, electronStub } = require('./helpers')
const { unsupportedReason } = require('../src/remoteControlState.js')
const pc = require('../src/windowsPc.js')

after(cleanup)

const TOKEN = '0123456789abcdef0123456789abcdef'
const SERVER = 'https://api.example.com'
const SCRIPT = `${SERVER}/api/v1/computers/ssh/pairings/${TOKEN}/script`
const OWN = '{11111111-1111-1111-1111-111111111111}'
const UBUNTU = '{22222222-2222-2222-2222-222222222222}'

// As `reg query HKCU\...\Lxss /s` prints it.
const LXSS = [
  '',
  'HKEY_CURRENT_USER\\Software\\Microsoft\\Windows\\CurrentVersion\\Lxss',
  `    DefaultDistribution    REG_SZ    ${UBUNTU}`,
  '',
  `HKEY_CURRENT_USER\\Software\\Microsoft\\Windows\\CurrentVersion\\Lxss\\${UBUNTU}`,
  '    State    REG_DWORD    0x1',
  '    DistributionName    REG_SZ    Ubuntu-24.04',
  '    Version    REG_DWORD    0x2',
  '    BasePath    REG_SZ    C:\\Users\\kim lee\\AppData\\Local\\wsl',
  '',
  `HKEY_CURRENT_USER\\Software\\Microsoft\\Windows\\CurrentVersion\\Lxss\\${OWN}`,
  '    State    REG_DWORD    0x1',
  '    DistributionName    REG_SZ    LangAlpha',
  '    Version    REG_DWORD    0x2',
  '',
  'HKEY_CURRENT_USER\\Software\\Microsoft\\Windows\\CurrentVersion\\Lxss\\{33333333-3333-3333-3333-333333333333}',
  '    State    REG_DWORD    0x1',
  '    DistributionName    REG_SZ    docker-desktop',
  '    Version    REG_DWORD    0x2',
  '',
].join('\r\n')

let createWindowsRemoteControl
let store
before(() => {
  loadShell({ edition: 'saas' });
  ({ createWindowsRemoteControl } = require('../src/remoteControlWindows.js'))
  store = require('../src/store.js')
})
beforeEach(() => {
  setMessageBox(0)
  messageBoxes.length = 0
})

/**
 * A PC with nothing on it yet. `says` is how each PowerShell run answers, in
 * order: its output, or a function of what it was run with.
 */
function aPc({ says = [], running = ['LangAlpha'], state = null } = {}) {
  const root = path.join(tempDir('la-pc-'), 'langalpha-computers')
  const dir = path.join(root, 'tunnel-1')
  const home = tempDir('la-home-')
  const it = { root, home, dir, running, state, ran: [], scripts: [], now: 1_000_000, boot: 4 }
  it.setUp = ({ server = SERVER, files = {} } = {}) => {
    fs.mkdirSync(dir, { recursive: true })
    const all = { server, environment: OWN, tasks: OWN, 'fix.ps1': '\uFEFFthe fix', 'uninstall.ps1': '\uFEFFthe uninstaller', ...files }
    for (const [name, text] of Object.entries(all)) fs.writeFileSync(path.join(dir, name), `${text}\r\n`)
  }
  it.remote = createWindowsRemoteControl({
    root,
    home,
    now: () => it.now,
    savePages: () => { it.saved = (it.saved ?? 0) + 1 },
    download: async (url) => { it.downloaded = url; return 'the setup' },
    async run(file, args, options = {}) {
      const program = path.basename(file.replace(/\\/g, '/'))
      it.ran.push([program, ...args].join(' '))
      if (program === 'reg.exe' && it.busy) return { code: null, stdout: '' }
      if (args[1] === pc.PREFETCH) return { code: 0, stdout: `\r\n${pc.PREFETCH}\r\n    BootId    REG_DWORD    0x${it.boot}\r\n` }
      if (program === 'reg.exe') return { code: 0, stdout: args[0] === 'query' ? LXSS : '' }
      if (program === 'wsl.exe') {
        if (args[0] === '--shutdown') { it.fresh = fs.readFileSync(path.join(home, '.wslconfig'), 'utf8'); return { code: it.stuck ? null : 0, stdout: '' } }
        if (args[0] === '-l' && 'lists' in it) return { code: it.lists, stdout: '' }
        if (args[0] === '-l') return { code: 0, stdout: `${it.running.join('\r\n')}\r\n` }
        assert.ok(it.running.includes(args[1]), `${args[1]} was started by a look`)
        return { code: 0, stdout: it.state ? `${it.state}alive=1\n` : '' }
      }
      if (program !== 'powershell.exe') return { code: 0, stdout: '' }
      it.scripts.push({ args: args.join(' '), did: `${options.input.trim()}${args.at(-1).split('ReadToEnd()))')[1]}`, ...options })
      const answer = says[it.scripts.length - 1] ?? ''
      const text = typeof answer === 'function' ? await answer(options) : answer
      options.onText(text, 'stdout')
      return { code: 0, stdout: text }
    },
  })
  return it
}

/** What the nth native dialog said, however it was attached. */
const asked = (n) => messageBoxes.at(n).at(-1)

const CONNECTED = 'state=connected\ntunnel_id=tun_1\nfingerprint=SHA256:abc\npid=77\n'

test('it needs an installed app on Windows 10 2004 or newer, and not an ARM processor', () => {
  const reason = (over) => unsupportedReason({ platform: 'win32', systemVersion: '10.0.26100', packaged: true, arch: 'x64', ...over })
  assert.equal(reason(), null)
  assert.equal(reason({ systemVersion: '10.0.19041' }), null)
  assert.equal(reason({ systemVersion: '10.0.18363' }), 'os_version')
  assert.equal(reason({ arch: 'arm64' }), 'platform')
  assert.equal(reason({ packaged: false }), 'not_packaged')
})

describe('where it stands', () => {
  test('a PC with nothing connected offers the person\'s own Linux, and a look for the menu runs nothing', async () => {
    const it = aPc()
    await it.remote.look({ page: false })
    assert.deepEqual(it.ran, [])
    const status = await it.remote.look({ fresh: true })
    assert.deepEqual(
      [status.supported, status.service, status.paired, status.linux],
      [true, 'off', false, [{ id: UBUNTU, name: 'Ubuntu-24.04' }, { id: OWN, name: 'LangAlpha' }]],
    )
    assert.equal(it.remote.menuState(), null)
    await it.remote.look({ page: false, fresh: true })
    assert.equal(it.remote.status().linux.length, 2)
  })

  test('connected, then down: it is still this computer, and is given time to come back', async () => {
    const it = aPc({ state: CONNECTED })
    it.setUp()
    const up = await it.remote.look()
    assert.deepEqual([up.service, up.helper, up.paired, up.fingerprint, up.linux], ['on', 'connected', true, 'SHA256:abc', []])
    it.running = []
    it.now += 5_000
    const down = await it.remote.look()
    assert.deepEqual([down.helper, down.paired, down.fingerprint, down.recovery], [null, true, 'SHA256:abc', 'restarting'])
    it.now += 100_000
    assert.equal((await it.remote.look()).recovery, null)
  })

  test('login needs the live Linux environment matching this pairing', async () => {
    const it = aPc({ state: CONNECTED })
    it.setUp()
    assert.ok((await it.remote.loginPlace('SHA256:abc')).login)
    assert.equal(await it.remote.loginPlace('SHA256:other'), null)
    it.running = []
    assert.equal(await it.remote.loginPlace('SHA256:abc'), null)
    it.busy = true
    await assert.rejects(it.remote.loginPlace('SHA256:abc'), /did not list/)
  })

  test('a PC too busy to answer stays as it was last seen', async () => {
    const it = aPc({ state: CONNECTED })
    it.setUp({ server: `${SERVER}:443/` })
    assert.equal((await it.remote.look()).helper, 'connected', 'the server is known by its origin')
    it.busy = true
    it.now += 5_000
    assert.equal((await it.remote.look()).helper, 'connected')
  })

  test('paused: off, with nothing asked of WSL', async () => {
    const it = aPc()
    it.setUp({ files: { paused: '', 'last-seen': `id=${OWN}\ntunnel_id=tun_1\nfingerprint=SHA256:abc` } })
    const status = await it.remote.look()
    assert.deepEqual([status.service, status.paired], ['off', true])
    assert.equal(it.remote.menuState(), 'paused')
    assert.ok(!it.ran.some((line) => line.startsWith('wsl.exe')))
  })

  test('another server\'s setup is not this app\'s', async () => {
    const it = aPc({ state: CONNECTED })
    it.setUp({ server: 'https://elsewhere.example.com' })
    const status = await it.remote.look()
    assert.deepEqual([status.paired, status.linux.map((l) => l.name)], [false, ['Ubuntu-24.04']])
  })
})

describe('turning it on', () => {
  const OK = '@step windows\n@step download\n@step linux\n@step connect\n@paired\n@result ok\n'

  test('the setup runs unseen, its code in no argument, and says how far it is', async () => {
    const it = aPc({
      says: [({ onText }) => {
        onText('@step windows\r\nChecking\r\n@step down', 'stdout')
        onText('load\r\n', 'stdout')
        onText('\r###    12.4%\r####   12.9%', 'stderr')
        onText('\r#######  100.0%', 'stderr')
        it.setUp()
        it.state = CONNECTED
        return '@step linux\r\n@step connect\r\n@paired\r\n@result ok'
      }],
    })
    const steps = []
    const result = await it.remote.enable(SCRIPT, { onProgress: (p) => steps.push(p) })
    assert.deepEqual([result.ok, result.status.helper], [true, 'connected'])
    assert.equal(it.downloaded, SCRIPT.replace(/script$/, 'windows'))
    assert.equal(it.scripts[0].input, 'the setup')
    assert.ok(!it.ran.some((line) => line.includes(TOKEN)))
    assert.deepEqual(steps, [
      { step: 'windows' }, { step: 'windows' }, { step: 'download' }, { step: 'download', percent: 12 },
      { step: 'download', percent: 100 }, { step: 'linux' }, { step: 'connect' },
    ])
    assert.match(asked(0).detail, /api\.example\.com/)
    assert.equal(asked(0).defaultId, 1)
  })

  test('nothing runs for a no, another server\'s address or a Linux that is no id', async () => {
    const it = aPc()
    assert.equal((await it.remote.enable(SCRIPT.replace('api.', 'other.'))).error, 'bad_url')
    assert.equal((await it.remote.enable(SCRIPT, { linux: 'Ubuntu; rm' })).error, 'bad_url')
    setMessageBox(1)
    assert.equal((await it.remote.enable(SCRIPT)).error, 'cancelled')
    assert.deepEqual(it.scripts, [])
  })

  test('without WSL it asks, installs, and opens again after the restart', async () => {
    const it = aPc({ says: ['@result wsl_missing', '@result restart'] })
    assert.equal((await it.remote.enable(SCRIPT)).error, 'needs_restart')
    assert.deepEqual(it.scripts.map((s) => s.env.LANGALPHA_WSL), [undefined, '1'])
    assert.equal(messageBoxes.length, 2)
    assert.ok(it.ran.some((line) => line.includes('RunOnce') && line.includes(process.execPath)))
    // The yes given before the restart carries it on once, and nowhere else.
    setMessageBox(1)
    assert.equal((await it.remote.enable(SCRIPT, { linux: UBUNTU })).error, 'cancelled')
    assert.equal(messageBoxes.length, 3)
  })

  test('after the restart it carries on without asking again, once', async () => {
    const it = aPc({ says: ['@result restart', '@result failed No.', '@result ok'] })
    await it.remote.enable(SCRIPT)
    const kept = store.get('remoteControlAgreed')
    // As the next launch reads it from the file.
    delete require.cache[require.resolve('../src/store.js')]
    assert.deepEqual(require('../src/store.js').get('remoteControlAgreed'), kept)
    setMessageBox(1)
    it.boot = 5
    assert.equal((await it.remote.enable(SCRIPT)).message, 'No.')
    assert.equal((await it.remote.enable(SCRIPT)).error, 'cancelled')
    assert.equal(messageBoxes.length, 2)
  })

  test('with no restart since, the yes carries nothing on', async () => {
    const it = aPc({ says: ['@result restart', '@result ok'] })
    await it.remote.enable(SCRIPT)
    setMessageBox(1)
    it.now += 60_000 // As a clock put right.
    assert.equal((await it.remote.enable(SCRIPT)).error, 'cancelled')
    assert.equal(it.scripts.length, 1)
  })

  test('a question asked again after a yes is a failure, not a loop', async () => {
    const it = aPc({ says: ['@result taken Ubuntu', '@result taken Ubuntu', OK] })
    assert.equal((await it.remote.enable(SCRIPT, { linux: UBUNTU })).ok, false)
    assert.equal(it.scripts.length, 2)
    assert.equal(it.scripts[1].env.LANGALPHA_INTO, UBUNTU)
  })

  test('one that fails says why, and what it set running is taken back', async () => {
    const it = aPc({ says: [() => { it.setUp(); return '@step connect\n@result failed It cannot reach the server.' }, '@result ok'] })
    const result = await it.remote.enable(SCRIPT)
    assert.deepEqual([result.error, result.message], ['not_replaced', 'It cannot reach the server.'])
    assert.match(it.scripts[1].did, /^the uninstaller -Disconnect$/)
  })

  test('one that ends before it connects anything takes nothing back', async () => {
    const it = aPc({ says: [() => { it.setUp(); return '@step windows\n@result failed Another window is at it.' }] })
    const result = await it.remote.enable(SCRIPT)
    assert.deepEqual([result.error, result.message], ['not_replaced', 'Another window is at it.'])
    assert.equal(it.scripts.length, 1, 'what the other window connected was turned off')
  })

  test('a run repeated after an answer is judged by what it did itself', async () => {
    const it = aPc({ says: ['@step connect\n@result taken LangAlpha', () => { it.setUp(); return '@step windows\n@result failed Busy.' }] })
    assert.equal((await it.remote.enable(SCRIPT)).error, 'not_replaced')
    assert.equal(it.scripts.length, 2)
  })

  test('a failure after the PC took the new connection is the page\'s to end', async () => {
    const it = aPc({ state: CONNECTED, says: [() => { it.state = CONNECTED.replace('tun_1', 'tun_2'); return '@step connect\n@paired\n@result failed No task.' }] })
    it.setUp()
    assert.equal((await it.remote.enable(SCRIPT)).error, 'failed')
    assert.equal(it.scripts.length, 1)
  })

  test('one that could not be taken back is the page\'s to end', async () => {
    const it = aPc({ says: [() => { it.setUp(); return '@step connect\n@result failed No.' }, '@result failed Busy.'] })
    assert.equal((await it.remote.enable(SCRIPT)).error, 'failed')
  })

  test('a PC connected before says so first, and a failure leaves that connection', async () => {
    const it = aPc({ state: CONNECTED, says: ['@result failed No.'] })
    it.setUp()
    const result = await it.remote.enable(SCRIPT)
    assert.equal(result.error, 'not_replaced')
    assert.match(asked(0).detail, /already connected/)
    assert.equal(it.scripts.length, 1)
    assert.equal(it.scripts[0].env.LANGALPHA_REPLACE, '1')
  })

  test('one connected from PowerShell that is down, which the app never saw up, is left too', async () => {
    const it = aPc({ running: [], says: ['@step connect\n@result failed It cannot reach the server.'] })
    it.setUp()
    const result = await it.remote.enable(SCRIPT)
    assert.equal(result.error, 'not_replaced')
    assert.equal(it.scripts.length, 1, 'its connection was turned off')
  })
})

describe('afterwards', () => {
  test('a page resumes a paused PC only with the person\'s yes', async () => {
    const it = aPc({ says: ['@result paused', '@result paused', '@result ok'] })
    it.setUp({ files: { paused: '', 'last-seen': `id=${OWN}\ntunnel_id=tun_1` } })
    setMessageBox(1)
    await it.remote.restart()
    assert.equal(messageBoxes.length, 1, 'a no was reported as a failure')
    setMessageBox(0)
    await it.remote.restart()
    // The PC's own script says it is paused: what the app last saw can be old.
    assert.deepEqual(it.scripts.map((s) => s.env.LANGALPHA_RESUME), [undefined, undefined, '1'])
  })

  test('a fix that fails says what is wrong, until the PC is up again', async () => {
    const it = aPc({ running: [], says: ['@result failed The clock is wrong.'] })
    it.setUp({ files: { 'last-seen': `id=${OWN}\ntunnel_id=tun_1` } })
    assert.equal((await it.remote.restart()).recovery, 'failed')
    assert.equal(asked(-1).detail, 'The clock is wrong.')
    assert.equal(it.remote.menuState(), 'notConnected')
    it.running = ['LangAlpha']
    it.state = CONNECTED
    assert.equal((await it.remote.look({ fresh: true })).recovery, null)
  })

  test('a pause waits for a look under way, which would start again what it stops', async () => {
    const it = aPc({ state: CONNECTED, says: ['@result ok'] })
    it.setUp()
    const looking = it.remote.look({ fresh: true })
    await it.remote.pause()
    await looking
    const paused = it.ran.findIndex((ran) => ran.startsWith('powershell.exe'))
    assert.ok(it.ran.slice(0, paused).some((ran) => ran.startsWith('wsl.exe -d')), 'the pause did not wait')
  })

  test('pause and turning off run the PC\'s own scripts', async () => {
    const it = aPc({ state: CONNECTED, says: ['@result ok', '@result ok'] })
    it.setUp()
    await it.remote.look()
    await it.remote.pause()
    await it.remote.disable()
    assert.match(it.scripts[0].did, /^the fix -Pause$/)
    assert.match(it.scripts[1].did, /^the uninstaller -Disconnect$/)
  })
})

test('a page that does not know of PCs is told there is nothing here', async () => {
  const { registerIpc } = require('../src/remoteControl.js')
  const it = aPc({ state: CONNECTED })
  it.setUp()
  registerIpc(it.remote)
  const win = new electronStub.BrowserWindow()
  win.loadURL('https://app.example.com/chat')
  win.webContents.mainFrame = { origin: 'https://app.example.com' }
  const event = { sender: win.webContents, senderFrame: win.webContents.mainFrame }
  const status = ipcHandlers.get('shell:remote-control-status')
  assert.deepEqual([(await status(event)).supported, (await status(event, { pc: true })).supported], [false, true])
})

test('a restart is asked for, and what the page keeps for after it is written first', async () => {
  const it = aPc()
  setMessageBox(1)
  assert.equal(await it.remote.restartComputer(), false)
  assert.deepEqual([it.ran, it.saved], [[], undefined])
  setMessageBox(0)
  assert.equal(await it.remote.restartComputer(), true)
  assert.deepEqual([it.ran, it.saved], [['shutdown.exe /r /t 0'], 1])
})

test('turning off waits for a fix at work, and is not passed by', async () => {
  let fixed
  const it = aPc({ state: CONNECTED, says: [() => new Promise((done) => { fixed = done }), '@result ok'] })
  it.setUp()
  await it.remote.look()
  const fixing = it.remote.resume()
  await new Promise(setImmediate)
  const off = it.remote.disable()
  assert.equal((await it.remote.enable(SCRIPT)).error, 'cancelled')
  assert.equal(it.scripts.length, 1)
  fixed('@result ok')
  await Promise.all([fixing, off])
  assert.match(it.scripts[1].did, /^the uninstaller -Disconnect$/)
})

test('an environment on another drive, on WSL 1 or half installed is told apart', () => {
  const at = (id, state, version) => `HKEY_CURRENT_USER\\x\\Lxss\\{${id}}\r\n    State    REG_DWORD    ${state}\r\n    DistributionName    REG_SZ    n${id}\r\n    Version    REG_DWORD    ${version}\r\n`
  assert.deepEqual(pc.parseDistributions([at('a', '0x1', '0x2'), at('b', '0x3', '0x2'), at('c', '0x1', '0x1')].join('\r\n')), [{ id: '{a}', name: 'na' }])
})

test('a program that goes on speaking is not cut off, and one that stops is', async () => {
  const say = (script) => pc.runUnseen(process.execPath, ['-e', script], { timeout: 1500, quiet: true })
  assert.equal((await say('let n = 0; const t = setInterval(() => { console.log(n); if (++n === 5) clearInterval(t) }, 500)')).code, 0)
  assert.equal((await say('console.log(1); setTimeout(() => {}, 6000)')).code, null)
})

test('a self-hosted app shows and turns off the server it connected, not a hosted one beside it', async () => {
  loadShell({ edition: 'oss', serverUrl: 'http://localhost:5173' });
  ({ createWindowsRemoteControl } = require('../src/remoteControlWindows.js'))
  const it = aPc({ state: CONNECTED, says: ['@step connect\n@paired\n@result ok', '@step connect\n@result failed No.', '@result ok', '@result ok'] })
  it.setUp()
  assert.equal((await it.remote.look()).paired, false)
  await it.remote.disable()
  assert.deepEqual(it.scripts, [])
  await it.remote.enable(SCRIPT)
  assert.equal(it.remote.status().paired, true)
  assert.equal(require('../src/store.js').get('remoteControlServer'), SERVER)

  // Another server's setup that comes to nothing leaves this one the app's.
  setMessageBox(1)
  const other = SCRIPT.replace('api.', 'other.')
  assert.equal((await it.remote.enable(other)).error, 'cancelled')
  setMessageBox(0)
  assert.equal((await it.remote.enable(other)).error, 'not_replaced', 'the page would turn off the server before')
  assert.equal(it.remote.status().paired, true)
  await it.remote.pause()
  assert.match(it.scripts.at(-1).did, /^the fix -Pause$/)
})

describe('the memory Windows gives Linux', () => {
  const THEIRS = '[wsl2]\r\nnetworkingMode=mirrored\r\n'
  const { totalmem } = os
  before(() => { os.totalmem = () => 32 * 2 ** 30 })
  after(() => { os.totalmem = totalmem })
  const connected = async (says, running = ['LangAlpha', 'Ubuntu-24.04']) => {
    const it = aPc({ says, running, state: CONNECTED })
    it.setUp()
    it.config = () => fs.readFileSync(path.join(it.home, '.wslconfig'), 'utf8')
    fs.writeFileSync(path.join(it.home, '.wslconfig'), THEIRS)
    await it.remote.look()
    return it
  }

  test('the person hears what else stops, then Linux restarts with it and the connection is started', async () => {
    const it = await connected(['@result ok'])
    assert.deepEqual(await it.remote.setLinuxMemory(8), { ok: true })
    assert.match(asked(-1).detail, /Ubuntu-24\.04/)
    assert.doesNotMatch(asked(-1).detail, /LangAlpha,|, LangAlpha/)
    assert.equal(it.fresh, '[wsl2]\r\nmemory=8GB\r\nnetworkingMode=mirrored\r\n')
    assert.deepEqual(it.scripts.map((s) => s.did), ['the fix'])
    assert.equal(it.remote.linuxMemory().share, 8)
  })

  test("the agent's own environment is named too where it is one of the person's", async () => {
    const it = aPc({ running: ['Ubuntu-24.04'], state: CONNECTED, says: ['@result ok'] })
    it.setUp({ files: { environment: '', connected: `${UBUNTU} kim`, tasks: UBUNTU } })
    await it.remote.look()
    await it.remote.setLinuxMemory(8)
    assert.match(asked(-1).detail, /Ubuntu-24\.04/)
  })

  test('a PC that does not say what is running is not stopped', async () => {
    const it = await connected([])
    for (it.lists of [null, 4294967295]) assert.deepEqual(await it.remote.setLinuxMemory(8), { ok: false, error: 'kept' })
    assert.equal(it.config(), THEIRS)
    assert.ok(!it.ran.includes('wsl.exe --shutdown'))
  })

  test('a no, and a size this PC cannot give, change nothing', async () => {
    const it = await connected([])
    setMessageBox(1)
    assert.deepEqual(await it.remote.setLinuxMemory(8), { ok: false, error: 'cancelled' })
    for (const gb of [1, 1.5, '8', 100_000, undefined]) assert.equal((await it.remote.setLinuxMemory(gb)).ok, false)
    assert.equal(it.config(), THEIRS)
    assert.ok(!it.ran.includes('wsl.exe --shutdown'))
  })

  test('one that is paused keeps the new setting and stays paused', async () => {
    const it = await connected(['@result paused'])
    assert.deepEqual(await it.remote.setLinuxMemory(8), { ok: true })
    assert.equal(it.remote.linuxMemory().share, 8)
    assert.deepEqual(it.scripts.map((s) => s.did), ['the fix'])
  })

  test('where ours does not start with it, the setting goes back and Linux starts as before', async () => {
    const it = await connected(['@result failed No.', '@result ok'])
    assert.deepEqual(await it.remote.setLinuxMemory(8), { ok: false, error: 'kept' })
    assert.equal(it.config(), THEIRS)
    assert.equal(it.fresh, THEIRS)
    assert.equal(it.scripts.length, 2)
  })
})
