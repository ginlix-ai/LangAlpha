'use strict'

const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { net, session } = require('electron')

const config = require('./config')
const { t, current: language } = require('./language')
const store = require('./store')
const { parseState, toStatus, menuState } = require('./remoteControlState')
const { account, pairingUrl, show, askNatively, createConsent } = require('./remoteControlConsent')
const pc = require('./windowsPc')
const memory = require('./windowsMemory')

// ---------------------------------------------------------------------------
// Remote control of this PC (Preview).
//
// The helper is a Linux one, so on a PC it runs in a Linux environment (WSL): one
// the setup adds, or one of the person's own. All of that is the server's own
// setup script, the one a person can paste into PowerShell, and the fix and the
// uninstaller it leaves on the PC (src/server/services/ssh_pairing/scripts). The
// app runs those unseen and asks in its own dialogs what they would ask, so a PC
// connected either way is the same PC, and the app carries no copy to grow old.
//
// A run says `@step <name>` as it goes, `@paired` once the PC has the connection it
// was for, and ends with `@result <name> [text]`. A
// result that is a question is asked here and the script run again with the
// answer. Windows runs the environment whether or not the app is open.
// ---------------------------------------------------------------------------

const TIMING = {
  /** Between looks for the menu, each a program or two started. */
  watch: 15_000,
  /** How old a look may be and still answer a page. */
  fresh: 1_000,
  /** For a program that only looks: a WSL that is stuck answers nothing. */
  look: 8_000,
  /** For Windows to bring the environment back by itself, as it does within a minute. */
  comeback: 90_000,
  /** How long the setup may say nothing: WSL's own download, while a slow one of ours goes on speaking. */
  setup: 20 * 60_000,
  /** For the setup script itself to arrive, whole. */
  download: 60_000,
  /** For all of Linux to stop. */
  stop: 60_000,
  /** For the fix, the pause and the disconnect. */
  tool: 10 * 60_000,
  /** How long a yes holds for the restart it waits on. */
  agreed: 24 * 60 * 60_000,
}

// Every script goes in on the input. The setup holds the pairing's code, and a
// program's arguments are logged on many a PC; and where a company's policy lets
// no script file run, one it left there still can.
const RUN_INPUT = '& ([ScriptBlock]::Create((New-Object IO.StreamReader('
  + '[Console]::OpenStandardInput(), [Text.Encoding]::UTF8)).ReadToEnd()))'

const RUN_ONCE = 'HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\RunOnce'

/** The setup's questions, and what tells it the person said yes. */
const QUESTIONS = { wsl_missing: 'LANGALPHA_WSL', held: 'LANGALPHA_HELD', taken: 'LANGALPHA_REPLACE', broken: 'LANGALPHA_RENEW' }

const STEPS = new Set(['windows', 'download', 'linux', 'connect'])

/**
 * Hears a run's output: `onProgress` at each step and whole percent of the download,
 * and `result()` at the end, with whether it paired the PC. No name where it did not say.
 */
function listen(onProgress = () => {}) {
  let rest = ''
  let step = null
  let percent = null
  let result = { name: null, text: '' }
  let paired = false
  const line = (text) => {
    if (text.trim() === '@paired') paired = true
    const [, kind, name, said] = /^@(step|result) (\S+) ?(.*)$/.exec(text.trim()) || []
    if (kind === 'result') result = { name, text: said }
    if (kind !== 'step' || !STEPS.has(name)) return
    step = name
    percent = null
    onProgress({ step })
  }
  return {
    onText(text, from) {
      if (from === 'stdout') {
        const parts = (rest + text).split('\n')
        rest = parts.pop()
        parts.forEach(line)
        return
      }
      // curl's progress bar.
      const now = step === 'download' ? /(\d+)(?:\.\d+)?%(?!.*%)/s.exec(text)?.[1] : undefined
      if (now === undefined || Number(now) === percent) return
      percent = Number(now)
      onProgress({ step, percent })
    },
    result() {
      line(rest)
      return { ...result, paired }
    },
  }
}

async function fetchText(url) {
  const response = await net.fetch(url, { cache: 'no-store', signal: AbortSignal.timeout(TIMING.download) })
  if (!response.ok) throw new Error(`status ${response.status}`)
  return response.text()
}

/** The same calls as a Mac's (remoteControl.js); the options are what a test stands in for. */
function createWindowsRemoteControl({
  root = path.join(process.env.LOCALAPPDATA || path.join(os.homedir(), 'AppData', 'Local'), 'langalpha-computers'),
  home = os.homedir(),
  run = pc.runUnseen,
  download = fetchText,
  // What the page keeps for after the restart sits in memory for a while, and a
  // restart of Windows ends the app with no time to write it.
  savePages = () => session.defaultSession.flushStorageData(),
  timing = TIMING,
  now = Date.now,
  onMenuChange = () => {},
} = {}) {
  const consent = createConsent()
  // The one server whose connection is this app's to show and turn off: another
  // edition's, or another server's, can be on the same PC.
  let server = config.pairingOrigin ?? store.get('remoteControlServer')
  const observers = new Set()
  /** What the last look found; nothing before the first. */
  let seen = { at: null, dir: null, service: 'off', state: null, place: null, linux: [] }
  let looking = null
  let goneSince = null
  let failed = false
  /** The script at work on the PC, one at a time. */
  let working = null
  let timer = null
  let shown = null

  const wsl = (args, timeout = timing.look) => run(path.join(pc.SYSTEM, 'wsl.exe'), args, { timeout })

  async function distributions() {
    const { code, stdout } = await run(path.join(pc.SYSTEM, 'reg.exe'), ['query', pc.LXSS, '/s'], { timeout: timing.look })
    // Not the same as none, which ends the query with an error of its own: a PC
    // too busy to answer would look as if it was never connected.
    if (code === null) throw new Error('Windows did not list its Linux environments')
    return pc.parseDistributions(stdout)
  }

  /** The helper's own state file in `place`, as long as its process runs; null where it has none. */
  async function helperState(place, deployment) {
    // No double quotes in it: wsl.exe takes its command line apart its own way.
    const { stdout } = await wsl(['-d', place.name, '-u', place.login, '--cd', '~', '--exec', 'sh', '-c',
      `cd .langalpha/helpers/${deployment}/state && cat state && [ -d /proc/$(sed -n s/^pid=//p state) ] && echo alive=1`])
    const { alive, pid, ...state } = parseState(stdout)
    if (!state.tunnel_id) return null
    return alive ? state : { ...state, state: 'stopped' }
  }

  /**
   * What is kept of a state for when its environment is down: which computer
   * this PC is. The folder goes with the pairing, and this in it.
   */
  function remember(dir, place, { tunnel_id, fingerprint = '' }) {
    const text = `id=${place.id}\ntunnel_id=${tunnel_id}\nfingerprint=${fingerprint}\n`
    const file = path.join(dir, 'last-seen')
    try {
      if (!fs.existsSync(file) || fs.readFileSync(file, 'utf8') !== text) fs.writeFileSync(file, text)
    } catch (err) {
      console.warn(`[remote] could not keep what this PC is: ${err.code || err.message}`)
    }
  }

  /** The PC as it stands for the server at `origin`. Throws where Windows does not say. */
  async function lookAt(origin, { page = true } = {}) {
    const dir = origin && pc.folderFor(root, origin)
    // Nothing connected, and nobody asking what could be: nothing is started,
    // and what a page was last told of the person's own Linux stands.
    if (!dir && !page) return { ...seen, dir, service: 'off', state: null, place: null }
    const all = await distributions()
    const found = { at: now(), dir, service: 'off', state: null, place: null, linux: pc.ownedByPerson(root, all) }
    const kept = dir ? pc.connectedIn(dir, all) : []
    const paused = !!dir && fs.existsSync(path.join(dir, 'paused'))
    // Asked first: a look into one that is not running would start it.
    const running = kept.length && !paused ? pc.namesIn((await wsl(['-l', '--running', '-q'])).stdout) : []
    for (const place of kept) {
      if (!running.includes(place.name)) continue
      const state = await helperState(place, path.basename(dir))
      if (!state) continue
      Object.assign(found, { state, place })
      remember(dir, place, state)
      break
    }
    if (!found.state && kept.length) {
      const last = parseState(pc.lines(path.join(dir, 'last-seen')).join('\n'))
      const place = kept.find((k) => k.id === last.id)
      if (place) Object.assign(found, { state: { ...last, state: 'stopped' }, place })
    }
    const held = pc.lines(path.join(dir ?? root, 'tasks'))
    if (found.place && !paused && held.includes(found.place.id)) found.service = 'on'
    return found
  }

  /** Looks at the PC, or shares a look under way, and answers the status. */
  async function look({ page = true, fresh = false } = {}) {
    // A script halfway through its work is not where the PC stands.
    if (working && !fresh) return status()
    if (looking) await looking
    if (!fresh && seen.at !== null && now() - seen.at < timing.fresh) return status()
    looking ??= lookAt(server, { page }).then((found) => {
      seen = found
      const down = seen.service === 'on' && !!seen.state?.tunnel_id && toStatus('on', seen.state, () => true).helper === null
      if (!down) failed = false
      goneSince = down ? goneSince ?? now() : null
    }, (err) => {
      console.warn(`[remote] could not look at this PC: ${err.message}`)
    }).finally(() => { looking = null })
    await looking
    notify()
    return status()
  }

  // A menu can keep its last reading while WSL is busy. Starting a login
  // needs a live helper and its Linux user from the same observation.
  async function loginPlace(fingerprint) {
    if (working) return null
    const found = await lookAt(server, { page: false })
    const current = toStatus(found.service, found.state, () => true)
    return !working && current.paired && current.helper === 'connected' && current.fingerprint === fingerprint
      ? found.place : null
  }

  function recovery() {
    if (failed) return 'failed'
    return goneSince !== null && now() - goneSince < timing.comeback ? 'restarting' : null
  }

  const pairedIn = ({ service, state }) => toStatus(service, state, () => true).paired

  function status() {
    const at = toStatus(seen.service, seen.state, () => true, recovery())
    return { ...at, account: account(), linux: at.paired ? [] : seen.linux }
  }

  const failure = (error, message) => ({ ok: false, error, ...(message ? { message } : {}), status: status() })

  function onStatus(listener) {
    observers.add(listener)
    return () => observers.delete(listener)
  }

  function notify() {
    const at = status()
    for (const listener of observers) listener(at)
    const next = menuState(at)
    if (next === shown) return
    shown = next
    onMenuChange()
  }

  /** `script` unseen, with its switches: how it said it ended. */
  async function runScript(script, { switches = [], env, onProgress, quiet = false, timeout = timing.tool }) {
    const heard = listen(onProgress)
    const { code } = await run(pc.POWERSHELL, ['-NoProfile', '-NonInteractive', '-Command', [RUN_INPUT, ...switches].join(' ')], {
      timeout, quiet, input: script, env: { LANGALPHA_APP: language(), ...env }, onText: heard.onText,
    })
    const result = heard.result()
    if (result.name !== 'ok') console.warn(`[remote] the script ended with ${code}: ${result.name ?? 'no result'} ${result.text}`)
    return result
  }

  /** The fix or the uninstaller the setup of the server at `origin` left on the PC, one run at a time. */
  async function runTool(origin, script, switches = [], env = {}) {
    const dir = origin && pc.folderFor(root, origin)
    const file = dir && path.join(dir, script)
    if (!file || !fs.existsSync(file)) return null
    return runScript(fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, ''), { switches, env })
  }

  /**
   * Runs `work` once nothing else is at work on the PC, and looks at the PC after.
   * Only what turns it off waits its turn; anything else is not run, as undefined.
   */
  async function alone(work, { waits = false } = {}) {
    if (working && !waits) return undefined
    while (working) await working
    // A look under way could start again the environment this is about to stop.
    const running = Promise.resolve(looking).then(work)
    working = running.then(() => {}, () => {})
    try {
      return await running
    } finally {
      working = null
      await look({ fresh: true })
    }
  }

  function confirm(win, host, own, replacing) {
    const place = own ? t('remotePc.placeOwn', { name: own, host }) : t('remotePc.placeNew', { host })
    return askNatively(win, {
      title: t('remote.confirmTitle'),
      message: t('remotePc.confirmMessage', { who: account() }),
      detail: [t('remotePc.confirmDetail', { place, who: account() }), ...(replacing ? [t('remotePc.confirmReplacing')] : [])].join('\n\n'),
      yes: t('remote.turnOn'),
    })
  }

  function askQuestion(win, name, about) {
    return askNatively(win, {
      title: t('remote.confirmTitle'),
      message: t(`remotePc.${name}.message`, { name: about }),
      detail: t(`remotePc.${name}.detail`, { name: about }),
      yes: t(`remotePc.${name}.yes`),
    })
  }

  /** Which start of Windows this is, a number it counts up at each; null where it does not say. */
  async function bootId() {
    const { stdout } = await run(path.join(pc.SYSTEM, 'reg.exe'), ['query', pc.PREFETCH, '/v', 'BootId'], { timeout: timing.look })
    return /BootId\s+REG_DWORD\s+(0x[0-9a-f]+)/i.exec(stdout)?.[1] ?? null
  }

  /** Whether the person said yes before a restart that has happened since, to that server and that place. Used up by this. */
  async function agreedBefore(host, linux) {
    const given = store.get('remoteControlAgreed')
    if (!given) return false
    store.reset('remoteControlAgreed')
    if (given.host !== host || given.linux !== linux || !(now() - given.at < timing.agreed)) return false
    const boot = await bootId()
    return boot !== null && given.boot !== null && boot !== given.boot
  }

  async function pair(url, { win, linux = null, onProgress }) {
    const { host, origin } = new URL(url)
    // Its own look: until this server's connection stands, another's is the app's.
    const there = await lookAt(origin)
    const before = pairedIn(there)
    // Set up before, though it may be down and never seen by this app: from PowerShell, say.
    const setUp = before || pc.lines(path.join(there.dir ?? root, 'tasks')).length > 0
    // Where this PC is connected already it stays, unless another was picked.
    const into = linux ?? (before && !there.place.own ? there.place.id : null)
    // By the PC's own name for it: which one it is, is what the person agrees to.
    const own = into && [...there.linux, there.place].find((l) => l?.id === into)?.name
    if (into && !own) return failure('not_replaced', t('remotePc.gone'))
    const carriesOn = await agreedBefore(host, linux) && !before
    if (!carriesOn && !(await consent.ask(() => confirm(win, host, own, before)))) return failure('cancelled')
    onProgress({ step: 'windows' })
    const script = await download(url.replace(/\/script$/, '/windows'))
    const env = { ...(into ? { LANGALPHA_INTO: into } : {}), ...(before ? { LANGALPHA_REPLACE: '1' } : {}) }
    for (;;) {
      // From its last step on, a run can leave something running.
      let connecting = false
      const hear = (progress) => {
        connecting ||= progress.step === 'connect'
        onProgress(progress)
      }
      const result = await runScript(script, { env, onProgress: hear, quiet: true, timeout: timing.setup })
      const answer = QUESTIONS[result.name]
      if (answer && !env[answer]) {
        if (!(await consent.ask(() => askQuestion(win, result.name, result.text)))) return failure('cancelled')
        env[answer] = '1'
        continue
      }
      if (result.name === 'cancelled') return failure('cancelled')
      if (result.name === 'restart') {
        store.set('remoteControlAgreed', { host, linux, at: now(), boot: await bootId() })
        await openAfterRestart()
        // Once the page has the answer, for a person who restarts the PC their own way.
        setTimeout(savePages, timing.fresh).unref()
        return failure('needs_restart')
      }
      const cleaned = result.paired || setUp || !connecting
        || [undefined, 'ok'].includes((await runTool(origin, 'uninstall.ps1', ['-Disconnect']))?.name)
      // Nothing of this run is left to end. One it was to replace can be down by now, and Reconnect is for that.
      if (!result.paired && cleaned) return failure('not_replaced', result.text)
      // The app's from here on, to show and to turn off, and where it failed the page's to end.
      server = origin
      store.set('remoteControlServer', origin)
      return result.name === 'ok' ? { ok: true, status: status() } : failure('failed', result.text)
    }
  }

  async function enable(scriptUrl, { win, linux, onProgress = () => {} } = {}) {
    const url = pairingUrl(scriptUrl)
    if (!url || (linux !== undefined && !/^\{[0-9a-f-]{36}\}$/i.test(linux))) return failure('bad_url')
    const result = await alone(() => pair(url, { win, linux, onProgress }).catch((err) => {
      console.warn(`[remote] the setup did not start: ${err.message}`)
      return failure('not_replaced')
    })) ?? failure('cancelled')
    return { ...result, status: status() }
  }

  /** The app opens by itself after the restart WSL needs, for the page to carry on from. */
  function openAfterRestart() {
    return run(path.join(pc.SYSTEM, 'reg.exe'), ['add', RUN_ONCE, '/v', config.appName, '/d', `"${process.execPath}"`, '/f'])
  }

  async function restartComputer({ win } = {}) {
    const agreed = await consent.ask(() => askNatively(win, {
      title: t('remotePc.restart.title'), message: t('remotePc.restart.message'), detail: t('remotePc.restart.detail'), yes: t('remotePc.restart.yes'),
    }))
    if (!agreed) return false
    savePages()
    // With no wait given, Windows lets an app with unsaved work hold it.
    return (await run(path.join(pc.SYSTEM, 'shutdown.exe'), ['/r', '/t', '0'])).code === 0
  }

  async function disable() {
    const result = await alone(
      async () => (server && pc.folderFor(root, server) ? runTool(server, 'uninstall.ps1', ['-Disconnect']) : { name: 'ok' }),
      { waits: true },
    )
    if (result?.name !== 'ok') await tell(null, t('remotePc.notOff'), result?.text)
    return status()
  }

  function tell(win, message, detail) {
    return show(win, { type: 'warning', title: config.appName, message, detail: detail || t('remotePc.noReason'), buttons: [t('dialog.ok')], noLink: true })
  }

  /** The menu's switch: the environment stops, and what is in it and the pairing stay. */
  async function pause() {
    const result = await alone(() => runTool(server, 'fix.ps1', ['-Pause']), { waits: true })
    if (result?.name !== 'ok') await tell(null, t('remotePc.notPaused'), result?.text)
    return status()
  }

  /**
   * The fix: it starts what is off and says what it could not. The PC's own script
   * says whether the person had paused it, which only their yes undoes.
   */
  async function fix({ win, resuming = false } = {}) {
    if (working) return status()
    const begin = () => {
      failed = false
      goneSince = now()
      notify()
    }
    const result = await alone(async () => {
      if (resuming || seen.service === 'on') begin()
      let ended = await runTool(server, 'fix.ps1', [], resuming ? { LANGALPHA_RESUME: '1' } : {})
      if (ended?.name === 'paused') {
        if (!(await consent.ask(() => confirmResume(win)))) return ended
        begin()
        ended = await runTool(server, 'fix.ps1', [], { LANGALPHA_RESUME: '1' })
      }
      failed = ended?.name !== 'ok'
      return ended
    })
    if (failed) await tell(win, t('remotePc.notConnected'), result?.text)
    return status()
  }

  /** What Windows gives Linux of this PC's memory, null where its settings cannot be read. */
  function linuxMemory() {
    try {
      return { ...memory.bounds(), share: memory.shareIn(memory.readConfig(home)) }
    } catch (err) {
      console.warn(`[remote] could not read Windows' settings for Linux: ${err.message}`)
      return null
    }
  }

  /**
   * Gives Linux `gb` of this PC's memory, or with null what Windows would. All of
   * Linux stops for it, the person's own included, so they agree first to what is
   * running. Where ours does not start with the new one, only this setting goes
   * back: the file is theirs, and may have been edited meanwhile.
   */
  async function setLinuxMemory(gb, { win } = {}) {
    const has = linuxMemory()
    if (!has || !(gb === null || (Number.isInteger(gb) && gb >= has.least && gb <= has.most))) return { ok: false, error: 'kept' }
    const { code, stdout } = await wsl(['-l', '--running', '-q'])
    // Not the same as none, which is an empty list: the person would not hear what stops.
    if (code !== 0) return { ok: false, error: 'kept' }
    const running = pc.namesIn(stdout)
    // An environment of theirs that the agent works in is theirs to hear of too.
    const theirs = running.filter((name) => !(seen.place?.own && name === seen.place.name))
    const agreed = await consent.ask(() => askNatively(win, {
      title: t('remotePc.memory.title'),
      message: gb === null ? t('remotePc.memory.messageWindows') : t('remotePc.memory.message', { gb: String(gb) }),
      detail: theirs.length ? t('remotePc.memory.detailRunning', { names: theirs.join(', ') }) : t('remotePc.memory.detail'),
      yes: t('remotePc.memory.yes'),
    }))
    if (!agreed) return { ok: false, error: 'cancelled' }
    // One that is paused stays so, with nothing of ours to come back.
    const restartLinux = async () =>
      (await wsl(['--shutdown'], timing.stop)).code === 0
      && ['ok', 'paused'].includes((await runTool(server, 'fix.ps1'))?.name)
    const error = await alone(async () => {
      goneSince = now()
      const putBack = memory.change(gb, home)
      if (await restartLinux()) return null
      const back = putBack()
      await restartLinux()
      return back ? 'kept' : 'failed'
    }).catch((err) => {
      console.warn(`[remote] could not change Linux's memory: ${err.message}`)
      return 'failed'
    })
    return error === null ? { ok: true } : { ok: false, error: error ?? 'busy' }
  }

  function confirmResume(win) {
    return askNatively(win, {
      title: t('remote.resumeTitle'),
      message: t('remotePc.resumeMessage', { who: account() }),
      detail: t('remotePc.resumeDetail', { who: account() }),
      yes: t('remote.resume'),
    })
  }

  /** The menu's Resume, a yes of its own. */
  const resume = ({ win } = {}) => fix({ win, resuming: true })

  /** Get remote control running again for a page, whose script must not undo a pause alone. */
  async function restart({ win } = {}) {
    await look({ fresh: true })
    return status().paired ? fix({ win }) : status()
  }

  function watch(ms = timing.watch) {
    if (timer) return
    const tick = () => { if (!working) void look({ page: false }) }
    timer = setInterval(tick, ms)
    tick()
  }

  function unwatch() {
    clearInterval(timer)
    timer = null
  }

  return {
    dir: root,
    pc: true,
    loginPlace,
    status,
    look,
    enable,
    disable,
    restart,
    pause,
    resume,
    restartComputer,
    linuxMemory,
    setLinuxMemory,
    menuState: () => menuState(status()),
    watch,
    unwatch,
    onStatus,
  }
}

module.exports = { createWindowsRemoteControl, listen, QUESTIONS }
