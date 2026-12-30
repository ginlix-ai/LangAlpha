'use strict'

// Getting the helper running again. What it must never do is undo the person:
// put back an item they paused, or restart a helper in the middle of its work.
// launchctl, pgrep, lsof and the bundled helper are played here, as is the clock; the
// helpers are processes of this suite's own, and the folders temp dirs.

const { test, describe, before, after, beforeEach } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const { spawn } = require('node:child_process')
const { pathToFileURL } = require('node:url')
const {
  loadShell, cleanup, opened, tempDir, loginItems, resetLoginItems, messageBoxes, setMessageBox, electronStub,
} = require('./helpers')
const policy = require('../src/remoteControlState.js')
const { helperIn, awakeClock } = require('../src/remoteControlRecovery.js')

after(cleanup)

const FAST = { poll: 5, start: 150, pair: 400, exit: 150, restart: 60, register: 5, identity: 50 }
const SECOND = 1000
const MINUTE = 60 * SECOND
const SCRIPT = 'https://api.example.com/api/v1/computers/ssh/pairings/0123456789abcdef0123456789abcdef/script'

let rc
let label
before(() => {
  const shell = loadShell({ edition: 'saas' })
  rc = shell.remoteControl
  label = shell.config.helperLabel
})

const realSetLoginItem = electronStub.app.setLoginItemSettings
beforeEach(() => {
  resetLoginItems()
  setMessageBox(0)
  messageBoxes.length = 0
  opened.length = 0
  electronStub.app.setLoginItemSettings = realSetLoginItem
})

const turn = (ms = 0) => new Promise((resolve) => setTimeout(resolve, ms))

/**
 * A paired Mac with its item on. `kickstart` plays launchctl and answers its
 * exit status, `registered` what a register that took starts, `children` pgrep's
 * exit status, `processes` what ps says of them, a command unless told, `files`
 * the files lsof lists them holding, `connections` the helper's own, each null
 * where it fails, and
 * `carried` is the version of the helper in the app.
 */
function mac(t, {
  kickstart = () => 0, registered = () => {}, children = () => 1, connections = () => '', carried = '0.6.3',
  processes = () => '  501   0:00.03 /bin/zsh\n', files = () => '',
  isHelper = () => true, onMenuChange,
} = {}) {
  t.mock.timers.enable({ apis: ['setInterval'] })
  const root = tempDir('la-recovery-')
  const agentPlist = path.join(root, 'agent.plist')
  fs.writeFileSync(agentPlist, '')
  const dir = path.join(root, 'helper')
  const commands = []
  let now = 0

  const m = {
    dir,
    commands,
    ran: (name) => commands.filter(([file]) => path.basename(file) === name),
    /** Writes the state as a running helper of its own process does. */
    helper(fields = {}) {
      const child = spawn(process.execPath, ['-e', 'setTimeout(() => {}, 60000)'], { stdio: 'ignore' })
      t.after(() => child.kill())
      m.write({ state: 'connected', pid: child.pid, version: carried, ...fields })
      return child
    },
    write(fields) {
      fs.mkdirSync(dir, { recursive: true })
      const all = { tunnel_id: 'tun_1', fingerprint: 'SHA256:abc', ...fields }
      const staged = path.join(dir, '.state.tmp')
      fs.writeFileSync(staged, Object.entries(all).map(([k, v]) => `${k}=${v}\n`).join(''))
      fs.renameSync(staged, path.join(dir, 'state'))
    },
    /** The helper's process ends without a word, as on a crash. */
    async gone() {
      const child = m.helper()
      await kill(child)
    },
    /** `ms` later, a look, and whatever it started done. */
    async pass(ms) {
      now += ms
      t.mock.timers.tick(5000)
      await m.settled()
    },
    async settled() {
      await turn()
      while (m.remote.status().recovery === 'restarting') await turn(5)
      await turn()
    },
    calls: () => loginItems.calls.map((c) => c.openAtLogin),
  }

  electronStub.app.setLoginItemSettings = (settings) => {
    realSetLoginItem(settings)
    if (settings.openAtLogin && loginItems.status === 'enabled') registered(m)
  }
  loginItems.status = 'enabled'
  m.launch = () => rc.createRemoteControl({
    dir,
    platform: 'darwin',
    systemVersion: '14.5.0',
    agentPlist,
    timing: FAST,
    machine: null,
    isHelper,
    onMenuChange,
    now: () => now,
    run: async (file, args) => {
      commands.push([file, ...args])
      if (file === '/bin/launchctl') return { code: await kickstart(m), stdout: '' }
      if (file === '/usr/bin/pgrep') {
        const code = await children(m)
        return { code, stdout: code === 0 ? '501\n' : '' }
      }
      if (file === '/bin/ps') return processes() === null ? { code: 1, stdout: '' } : { code: 0, stdout: processes() }
      if (file === '/usr/sbin/lsof') {
        const helpers = args.includes('-iTCP')
        const stdout = helpers ? connections() : files()
        if (stdout === null) return { code: null, stdout: '' }
        // With nothing to list, 1 where asked for connections and 0 for files.
        return { code: helpers && !stdout ? 1 : 0, stdout }
      }
      return carried ? { code: 0, stdout: `langalpha-helper ${carried}\n` } : { code: null, stdout: '' }
    },
  })
  m.remote = m.launch()
  t.after(() => m.remote.unwatch())
  return m
}

async function kill(child) {
  const exited = new Promise((resolve) => child.on('exit', resolve))
  child.kill('SIGKILL')
  await exited
}

const starts = (fields) => (m) => { m.helper(fields); return 0 }

describe('when the person asks', () => {
  test('launchd is asked for a new helper, and the item stays as it was', async (t) => {
    const m = mac(t, { kickstart: starts() })
    m.helper({ state: 'connecting' })
    const seen = []
    m.remote.onStatus((status) => seen.push(status.recovery))
    const status = await m.remote.restart()
    assert.deepEqual(m.commands, [['/bin/launchctl', 'kickstart', '-k', `gui/${process.getuid()}/${label}`]])
    assert.deepEqual({ helper: status.helper, recovery: status.recovery }, { helper: 'connected', recovery: null })
    assert.deepEqual(seen, ['restarting', null])
    assert.deepEqual(m.calls(), [])
    assert.equal(messageBoxes.length, 0)
  })

  for (const [why, kickstart] of [
    ['launchctl fails', () => 113],
    ['launchctl does not answer', () => null],
    ['no other helper comes of it', () => 0],
  ]) {
    test(`where ${why}, the item is registered again with the folder kept`, async (t) => {
      const m = mac(t, { kickstart, registered: starts() })
      await m.gone()
      const status = await m.remote.restart()
      assert.deepEqual(m.calls(), [false, true])
      assert.deepEqual({ service: status.service, helper: status.helper, paired: status.paired },
        { service: 'on', helper: 'connected', paired: true })
    })
  }

  // The folder is locked by the helper serving it.
  test('the old helper is let exit before the item is registered again, and it never reads as paused', async (t) => {
    const m = mac(t, { kickstart: () => 113, registered: starts() })
    const old = m.helper()
    const views = []
    m.remote.onStatus((s) => views.push(s.service))
    const asked = m.remote.restart()
    while (loginItems.status === 'enabled') await turn()
    await turn(20)
    assert.deepEqual(m.calls(), [false], 'registered beside the old helper')
    assert.equal(m.remote.status().service, 'on')
    assert.equal(m.remote.status().recovery, 'restarting')
    await kill(old)
    assert.equal((await asked).helper, 'connected')
    assert.deepEqual(m.calls(), [false, true])
    assert.deepEqual([...new Set(views)], ['on'])
  })

  test('calls at once share one restart', async (t) => {
    const m = mac(t, { kickstart: starts() })
    await m.gone()
    const [a, b] = await Promise.all([m.remote.restart(), m.remote.restart()])
    assert.deepEqual([a.helper, b.helper], ['connected', 'connected'])
    assert.equal(m.commands.length, 1)
  })

  test('a paused Mac is resumed only once they agree, in one native dialog with Cancel the default', async (t) => {
    const m = mac(t)
    m.write({ state: 'stopped' })
    loginItems.status = 'not-registered'
    setMessageBox(1)
    const [status] = await Promise.all([m.remote.restart(), m.remote.restart()])
    assert.equal(status.service, 'off')
    assert.equal(messageBoxes.length, 1)
    const options = messageBoxes[0].at(-1)
    assert.equal(options.buttons[options.defaultId], 'Cancel')
    assert.equal(options.cancelId, options.defaultId)
    assert.deepEqual(m.calls(), [])

    setMessageBox(0)
    assert.equal((await m.remote.restart()).service, 'on')
    assert.deepEqual(m.calls(), [true])
    assert.deepEqual(m.commands, [])
  })

  test('a Mac turned off while the dialog was open is not turned on', async (t) => {
    const m = mac(t)
    m.write({ state: 'stopped' })
    loginItems.status = 'not-registered'
    const asked = m.remote.restart()
    await m.remote.disable()
    assert.equal((await asked).service, 'off')
    assert.deepEqual(m.calls(), [])
  })

  test('nor is it asked about while it is being turned off', async (t) => {
    const m = mac(t)
    const old = m.helper()
    const off = m.remote.disable()
    assert.equal((await m.remote.restart()).service, 'off')
    assert.equal(messageBoxes.length, 0)
    await kill(old)
    await off
    assert.deepEqual(m.calls(), [false])
  })

  // Still paired as the answer comes: the folder stays until the helper has gone.
  test('nor while the turning off still waits for the helper to exit', async (t) => {
    const m = mac(t)
    const old = m.helper()
    loginItems.status = 'not-registered'
    const asked = m.remote.restart()
    const off = m.remote.disable()
    assert.equal((await asked).service, 'off')
    assert.ok(fs.existsSync(m.dir), 'the helper had gone before the answer came')
    await kill(old)
    await off
    assert.deepEqual(m.calls(), [])
    assert.equal(fs.existsSync(m.dir), false)
  })

  test('an item held for approval opens Login Items, one held after it is registered again included', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    await m.gone()
    loginItems.status = 'requires-approval'
    assert.equal((await m.remote.restart()).service, 'needs_approval')
    assert.deepEqual([opened.length, m.commands, m.calls()], [1, [], []])

    loginItems.status = 'enabled'
    loginItems.onRegister = 'requires-approval'
    assert.equal((await m.remote.restart()).service, 'needs_approval')
    assert.deepEqual(opened, [rc.LOGIN_ITEMS_URL, rc.LOGIN_ITEMS_URL])
  })

  test('a Mac not paired is left alone', async (t) => {
    const m = mac(t)
    for (const item of ['enabled', 'not-registered', 'requires-approval']) {
      loginItems.status = item
      assert.equal((await m.remote.restart()).paired, false)
    }
    assert.deepEqual([m.commands, m.calls(), messageBoxes, opened], [[], [], [], []])
  })
})

describe('what the person does during a restart wins', () => {
  // While launchctl works, and while the old helper is on its way out.
  for (const [when, kickstart] of [['as launchd is asked', () => turn(20)], ['with the item away', () => 113]]) {
    for (const act of ['pause', 'disable']) {
      test(`${act} ${when}: the item is not registered again`, async (t) => {
        const m = mac(t, { kickstart })
        const old = m.helper()
        const asked = m.remote.restart()
        if (when === 'with the item away') while (loginItems.status === 'enabled') await turn()
        const done = m.remote[act]()
        assert.equal(m.remote.status().recovery, null)
        await turn(10)
        if (act === 'disable') assert.ok(fs.existsSync(m.dir), 'the folder went under a helper still exiting')
        await kill(old)
        await done
        const status = await asked
        await turn(30)
        assert.equal(status.service, 'off')
        assert.equal(loginItems.status, 'not-registered')
        assert.deepEqual(m.calls(), [false])
        assert.equal(fs.existsSync(m.dir), act === 'pause')
      })
    }
  }

  test('a pairing agreed to has the item back and is left to run it', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    m.helper({ supersedes: '1' })
    const asked = m.remote.restart()
    while (loginItems.status === 'enabled') await turn()
    const paired = m.remote.enable(SCRIPT)
    await asked
    assert.equal(loginItems.status, 'enabled')
    // Nor does anything restart the helper it waits on.
    assert.equal((await m.remote.restart()).recovery, null)
    assert.equal(m.ran('launchctl').length, 1)
    await paired
    assert.deepEqual(m.calls(), [false, true])
  })

  test('one that fails with the item still away leaves it to be put back', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    const old = m.helper({ supersedes: '1' })
    const asked = m.remote.restart()
    while (loginItems.status === 'enabled') await turn()
    loginItems.onRegister = 'not-registered'
    assert.equal((await m.remote.enable(SCRIPT)).error, 'not_replaced')
    await asked
    assert.equal(m.remote.status().service, 'on', 'it reads as paused')
    await kill(old)
    loginItems.onRegister = 'enabled'
    m.remote.watch()
    await m.settled()
    await m.pass(16 * SECOND)
    assert.equal(loginItems.status, 'enabled')
  })

  // Over a helper that does not supersede, the folder goes first: putting the
  // item back would only start a helper on it, and post one more notification.
  test('and is not registered only to be taken down', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    const old = m.helper()
    const asked = m.remote.restart()
    while (loginItems.status === 'enabled') await turn()
    const paired = m.remote.enable(SCRIPT)
    await asked
    await turn(5)
    assert.deepEqual(m.calls(), [false])
    await kill(old)
    await paired
    assert.deepEqual(m.calls(), [false, true, false])
  })

  test('quitting puts back an item that was away', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    m.helper()
    const asked = m.remote.restart()
    while (loginItems.status === 'enabled') await turn()
    m.remote.unwatch()
    await asked
    assert.equal(loginItems.status, 'enabled')
    assert.deepEqual(m.calls(), [false, true])
  })

  // macOS can refuse the first while it still lets go of the old one.
  test('and waits for one that did not register at once', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    m.helper()
    const asked = m.remote.restart()
    while (loginItems.status === 'enabled') await turn()
    loginItems.onRegister = 'not-registered'
    const held = m.remote.unwatch()
    loginItems.onRegister = 'enabled'
    await held
    assert.equal(loginItems.status, 'enabled')
    assert.deepEqual(m.calls(), [false, true, true])
    await asked
    assert.equal(m.remote.unwatch(), null, 'a quit with nothing to put back is held')
  })

  test('a pause while the quit still tries keeps it paused', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    m.helper()
    const asked = m.remote.restart()
    while (loginItems.status === 'enabled') await turn()
    loginItems.onRegister = 'not-registered'
    const held = m.remote.unwatch()
    m.remote.pause()
    loginItems.onRegister = 'enabled'
    await Promise.all([held, asked])
    await turn(30)
    assert.equal(loginItems.status, 'not-registered')
    assert.equal(m.remote.status().service, 'off')
  })

  // Killed between the two, the app is not there to put the item back.
  for (const [what, act, service] of [
    ['has the item put back by the next launch', () => {}, 'enabled'],
    ['but not one the person paused since', (m) => m.remote.pause(), 'not-registered'],
  ]) {
    test(`an app killed with the item away ${what}`, async (t) => {
      const m = mac(t, { kickstart: () => 113 })
      await m.gone()
      loginItems.onRegister = 'not-registered'
      await m.remote.restart()
      act(m)
      loginItems.onRegister = 'enabled'
      m.remote = m.launch()
      assert.equal(m.remote.status().service, service === 'enabled' ? 'on' : 'off')
      m.remote.watch()
      await m.settled()
      await m.pass(16 * SECOND)
      assert.equal(loginItems.status, service)
      assert.equal(fs.existsSync(path.join(m.dir, 'item-away')), false)
    })
  }

  test('an item turned off in System Settings meanwhile is not registered', async (t) => {
    const m = mac(t, { kickstart: () => { loginItems.status = 'requires-approval'; return 113 } })
    await m.gone()
    assert.equal((await m.remote.restart()).service, 'needs_approval')
    assert.deepEqual(m.calls(), [])
  })
})

describe('an item that will not register again', () => {
  test('is tried again by the next restarts, never read as paused, and said to have failed', async (t) => {
    const m = mac(t, { kickstart: () => 113 })
    await m.gone()
    loginItems.onRegister = 'not-registered'
    const status = await m.remote.restart()
    assert.deepEqual(m.calls(), [false, true, true, true])
    assert.deepEqual([status.service, status.helper], ['on', null])

    m.remote.watch()
    for (let i = 0; i < 12; i += 1) await m.pass(10 * SECOND)
    assert.equal(m.calls().length, 4 + 3 * 3)
    assert.equal(m.remote.status().recovery, 'failed')
    // launchd has nothing under that name to restart.
    assert.equal(m.ran('launchctl').length, 1)

    loginItems.onRegister = 'enabled'
    assert.equal((await m.remote.restart()).recovery, 'failed', 'registered, with no helper yet')
    assert.equal(loginItems.status, 'enabled')
    assert.equal(messageBoxes.length, 0)
    m.remote.pause()
    assert.deepEqual([m.remote.status().service, m.remote.status().recovery], ['off', null])
  })
})

describe('a helper that is gone', () => {
  test('is gone though its pid runs something else now, which is asked about once', async (t) => {
    let asked = 0
    const m = mac(t, { isHelper: () => { asked += 1; return false } })
    m.helper()
    for (let i = 0; i < 3; i += 1) assert.equal(m.remote.status().helper, null)
    assert.equal(asked, 1)
  })

  test('nor is one taken at its word for good', async (t) => {
    let helper = true
    const m = mac(t, { isHelper: () => helper })
    m.helper()
    assert.equal(m.remote.status().helper, 'connected')
    helper = false
    await turn(FAST.identity + 10)
    assert.equal(m.remote.status().helper, null)
  })

  test('is restarted by itself once it was gone 15 seconds, asking nobody', async (t) => {
    const m = mac(t, { kickstart: starts() })
    await m.gone()
    m.remote.watch()
    await m.pass(14 * SECOND)
    assert.equal(m.ran('launchctl').length, 0)
    await m.pass(SECOND)
    assert.equal(m.ran('launchctl').length, 1)
    assert.equal(m.remote.status().helper, 'connected')
    assert.equal(messageBoxes.length, 0)
  })

  test('is given up on after three, said so, and still restarted when asked', async (t) => {
    const views = []
    const m = mac(t, { onMenuChange: () => views.push(m.remote.menuState()) })
    await m.gone()
    assert.equal(m.remote.menuState(), 'connecting')
    m.remote.watch()
    for (let i = 0; i < 20; i += 1) await m.pass(10 * SECOND)
    assert.equal(m.ran('launchctl').length, 3)
    assert.equal(m.remote.status().recovery, 'failed')
    assert.deepEqual(views, ['notConnected'])

    await m.remote.restart()
    assert.equal(m.ran('launchctl').length, 4)
    assert.equal(m.remote.status().recovery, 'failed')
    m.helper()
    assert.equal(m.remote.status().recovery, null, 'failed beside a running helper')
  })

  test('is left alone while the person is asked something, and where nothing is paired or on', async (t) => {
    const m = mac(t)
    await m.gone()
    let answer
    const real = electronStub.dialog.showMessageBox
    electronStub.dialog.showMessageBox = () => new Promise((resolve) => { answer = resolve })
    t.after(() => { electronStub.dialog.showMessageBox = real })
    m.remote.watch()
    const asked = m.remote.enable(SCRIPT)
    await m.pass(MINUTE)
    assert.deepEqual(m.commands, [])
    answer({ response: 1 })
    await asked

    m.remote.pause()
    await m.pass(MINUTE)
    await m.pass(MINUTE)
    loginItems.status = 'requires-approval'
    await m.pass(MINUTE)
    await m.pass(MINUTE)
    assert.deepEqual(m.commands, [])
    assert.deepEqual(m.calls(), [false])
  })
})

describe('the restarts by itself, as decided', () => {
  const on = { service: 'on', paired: true, helper: null }
  const up = { ...on, helper: 'connected' }
  /** Looks at `[at, status, pid]` in turn: when each restart came, and the memory left. */
  function looks(steps, memory = policy.freshWatch()) {
    const restarts = []
    for (const [now, status, pid = null] of steps) {
      const seen = policy.watchHelper(memory, { now, status, pid })
      memory = seen.memory
      if (seen.restart) restarts.push(now)
    }
    return { restarts, memory }
  }
  const every = (from, to, status, pid) => {
    const steps = []
    for (let at = from; at <= to; at += 5 * SECOND) steps.push([at, status, pid])
    return steps
  }
  const spent = looks(every(0, 2 * MINUTE, on)).memory

  test('three, each after 15 seconds gone, then none', () => {
    const { restarts, memory } = looks(every(0, 10 * MINUTE, on))
    assert.deepEqual(restarts, [15, 35, 55].map((s) => s * SECOND))
    assert.equal(memory.spent, true)
  })

  test('a helper back in between starts the 15 seconds again', () => {
    assert.deepEqual(looks([[0, on], [10 * SECOND, up, 7], [20 * SECOND, on], [30 * SECOND, on]]).restarts, [])
  })

  test('the count clears only once one helper stayed up ten minutes', () => {
    assert.equal(looks(every(0, 9 * MINUTE, up, 7), spent).memory.tries, 3)
    assert.equal(looks(every(0, 10 * MINUTE, up, 7), spent).memory.tries, 0)
    // Two in a row, neither of them up that long.
    assert.equal(looks([...every(0, 6 * MINUTE, up, 7), ...every(6 * MINUTE, 12 * MINUTE, up, 8)], spent).memory.tries, 3)
  })

  test('paused, held or not paired forgets them', () => {
    for (const status of [{ ...on, service: 'off' }, { ...on, service: 'needs_approval' }, { ...on, paired: false }]) {
      assert.deepEqual(looks([[0, status]], spent).memory, policy.freshWatch())
    }
  })

  test('pausing, and pairing again, forget them for the running app', async (t) => {
    const m = mac(t)
    await m.gone()
    m.remote.watch()
    const spend = async () => { for (let i = 0; i < 12; i += 1) await m.pass(10 * SECOND) }
    await spend()
    m.remote.pause()
    assert.equal(m.remote.status().recovery, null)
    m.remote.resume()
    await spend()
    assert.equal(m.ran('launchctl').length, 6)
  })
})

describe('a running helper older than the one in this app', () => {
  test('a version is compared by number, and one unread is never older', () => {
    const older = (a, b) => policy.isOlder(policy.parseVersion(a), policy.parseVersion(b))
    assert.ok(older('0.6.2', 'langalpha-helper 0.6.3\n'))
    assert.ok(older('0.6.9', '0.6.10'))
    assert.ok(older('0.9.9', '1.0.0'))
    for (const [a, b] of [['0.6.3', '0.6.3'], ['0.6.10', '0.6.9'], ['1.0.0', '0.9.9'], ['dev', '0.6.3'], ['', '0.6.3'], ['0.6.2', '']]) {
      assert.equal(older(a, b), false, `${a} before ${b}`)
    }
  })

  test('is restarted after two minutes, once it runs no command', async (t) => {
    let busy = true
    const m = mac(t, { children: () => (busy ? 0 : 1), kickstart: starts() })
    const old = m.helper({ version: '0.6.2' })
    m.remote.watch()
    await m.settled()
    await m.pass(119 * SECOND)
    assert.equal(m.ran('pgrep').length, 0)
    await m.pass(SECOND)
    assert.deepEqual(m.ran('pgrep'), [['/usr/bin/pgrep', '-P', String(old.pid)]])
    assert.equal(m.ran('launchctl').length, 0)
    busy = false
    await m.pass(5 * SECOND)
    assert.equal(m.ran('launchctl').length, 1)
    assert.deepEqual(m.calls(), [])
  })

  // The deployment keeps a file session open between calls, so waiting for it
  // to close would put the restart off for the whole hour.
  test('is restarted with a file session open, once that is seen doing nothing twice', async (t) => {
    const session = (time) => `  501   ${time} /usr/libexec/sftp-server\n`
    let ps = session('0:00.01')
    let open = 'p501\nf3\nn/Users/sam/report.pdf\n'
    const m = mac(t, { children: () => 0, processes: () => ps, files: () => open, kickstart: starts() })
    m.helper({ version: '0.6.2' })
    m.remote.watch()
    await m.settled()
    await m.pass(3 * MINUTE)
    // A transfer waiting on the network uses no CPU time, a run of short calls does.
    for (const [next, files] of [
      [ps, open], [ps, null], [ps, ''], [session('0:00.02'), ''], [`${session('0:00.02')}  502   0:00.00 /bin/zsh\n`, ''],
      [null, ''], [session('0:00.02'), ''],
    ]) {
      ps = next
      open = files
      await m.pass(5 * SECOND)
      assert.equal(m.ran('launchctl').length, 0, `${next} with ${files}`)
    }
    await m.pass(5 * SECOND)
    assert.equal(m.ran('launchctl').length, 1)
  })

  // A forward runs in the helper itself, so pgrep does not see it.
  test('is let finish a forward to this Mac, its own connection to the server aside', async (t) => {
    const server = 'p4321\nf9\nn192.0.2.7:50123->203.0.113.5:443\n'
    let listed = `${server}f12\nn127.0.0.1:50200->127.0.0.1:5432\n`
    const m = mac(t, { connections: () => listed, kickstart: starts() })
    m.helper({ version: '0.6.2' })
    m.remote.watch()
    await m.settled()
    await m.pass(3 * MINUTE)
    for (const other of [`${server}f12\nn[::1]:50200->[::1]:5432\n`, null]) {
      listed = other
      await m.pass(5 * SECOND)
    }
    assert.equal(m.ran('launchctl').length, 0)
    listed = server
    await m.pass(5 * SECOND)
    assert.equal(m.ran('launchctl').length, 1)
  })

  // One that has just come up may be the one an update started.
  test('is given its two minutes again when another takes its place, or after a pause', async (t) => {
    const m = mac(t, { children: () => 0, kickstart: starts() })
    const first = m.helper({ version: '0.6.2' })
    m.remote.watch()
    await m.settled()
    await m.pass(50 * MINUTE)
    m.helper({ version: '0.6.2' })
    await kill(first)
    await m.pass(5 * SECOND)
    await m.pass(50 * MINUTE)
    assert.equal(m.ran('launchctl').length, 0)
    m.remote.pause()
    m.remote.resume()
    await m.pass(5 * SECOND)
    await m.pass(50 * MINUTE)
    assert.equal(m.ran('launchctl').length, 0)
  })

  test('is restarted after an hour whatever it runs, or where pgrep does not say', async (t) => {
    for (const children of [() => 0, () => null]) {
      const m = mac(t, { children, kickstart: starts() })
      m.helper({ version: '0.6.2' })
      m.remote.watch()
      await m.settled()
      await m.pass(61 * MINUTE)
      assert.equal(m.ran('launchctl').length, 0)
      await m.pass(MINUTE)
      assert.equal(m.ran('launchctl').length, 1)
      m.remote.unwatch()
      t.mock.timers.reset()
    }
  })

  test('that launchd starts again as old has the item registered again, once in a launch', async (t) => {
    const old = { version: '0.6.2' }
    const m = mac(t, {
      kickstart: starts(old),
      registered: starts(old),
    })
    await kill(m.helper(old))
    m.helper(old)
    m.remote.watch()
    await m.settled()
    await m.pass(3 * MINUTE)
    assert.deepEqual([m.ran('launchctl').length, m.calls()], [1, [false, true]])
    await m.pass(3 * MINUTE)
    await m.pass(70 * MINUTE)
    assert.deepEqual([m.ran('launchctl').length, m.calls()], [1, [false, true]])
  })

  test('the same or a newer one is left alone, as is any where this app cannot tell', async (t) => {
    for (const [version, carried] of [['0.6.3', '0.6.3'], ['0.7.0', '0.6.3'], ['0.6.2', null]]) {
      const m = mac(t, { carried })
      m.helper({ version })
      m.remote.watch()
      await m.settled()
      await m.pass(3 * MINUTE)
      await m.pass(70 * MINUTE)
      assert.equal(m.commands.length, 1, `${version} beside ${carried}`)
      assert.equal(m.commands[0][1], '--version')
      m.remote.unwatch()
      t.mock.timers.reset()
    }
  })

  test('a pause while it is asked whether the helper is idle leaves it paused', async (t) => {
    const m = mac(t, { children: async (it) => { it.remote.pause(); return 1 } })
    m.helper({ version: '0.6.2' })
    m.remote.watch()
    await m.settled()
    await m.pass(3 * MINUTE)
    assert.equal(m.ran('launchctl').length, 0)
    assert.deepEqual(m.calls(), [false])
  })

  test('the app quitting while it is asked whether the helper is idle leaves it be', async (t) => {
    const m = mac(t, { children: async (it) => { assert.equal(it.remote.unwatch(), null); return 1 } })
    m.helper({ version: '0.6.2' })
    m.remote.watch()
    await m.settled()
    await m.pass(3 * MINUTE)
    assert.equal(m.ran('pgrep').length, 1)
    assert.deepEqual([m.ran('launchctl').length, m.calls()], [0, []])
  })

  // The one hour it is given is of use, not of a night with the lid closed.
  test('time asleep is not counted', () => {
    let at = 5000
    const now = awakeClock(() => at)
    for (let i = 0; i < 4; i += 1) { at += 5 * SECOND; now() }
    assert.equal(now(), 20 * SECOND)
    at += 8 * 60 * MINUTE
    assert.equal(now(), 25 * SECOND)
  })

  test('the app looks for its own where the bundle keeps it', async () => {
    const { HELPER_BINARY } = await import(pathToFileURL(path.join(__dirname, '..', 'scripts', 'launch-agent.mjs')).href)
    assert.equal(
      helperIn('/Applications/LangAlpha.app/Contents/Library/LaunchAgents/ai.example.helper.plist'),
      `/Applications/LangAlpha.app/Contents/MacOS/${HELPER_BINARY}`,
    )
  })
})
