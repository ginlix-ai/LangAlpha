'use strict'

const fs = require('node:fs')
const path = require('node:path')
const { spawn } = require('node:child_process')

// ---------------------------------------------------------------------------
// The PC remote control works on, as remoteControlWindows.js asks it: programs
// run unseen, the Linux environments Windows has, and the folder the setup
// script keeps on the PC for each server it connected.
// ---------------------------------------------------------------------------

const SYSTEM = path.join(process.env.SystemRoot || 'C:\\Windows', 'System32')
const POWERSHELL = path.join(SYSTEM, 'WindowsPowerShell', 'v1.0', 'powershell.exe')

/** How long a program that was told to end has for it, in ms. */
const ENDING = 3_000

/**
 * Runs `file` with no window, answering its exit status, null where it did not
 * run or was cut off, and what it printed. `onText` hears each piece as it comes.
 * It is cut off after `timeout`, counted with `quiet` from what it last said.
 */
function runUnseen(file, args, { timeout = 10_000, quiet = false, env = {}, input, onText } = {}) {
  return new Promise((resolve) => {
    let stdout = ''
    let ended = false
    let cut = false
    const child = spawn(file, args, { windowsHide: true, env: { ...process.env, WSL_UTF8: '1', ...env } })
    const end = (code) => {
      if (ended) return
      ended = true
      clearTimeout(timer)
      resolve({ code: cut ? null : code, stdout })
    }
    // With all it started, which would hold what it holds, and answered once it is
    // gone: what comes next can need the same lock. One it could not end is not waited for.
    const giveUp = () => {
      cut = true
      const late = () => { clearTimeout(timer); timer = setTimeout(end, ENDING) }
      spawn(path.join(SYSTEM, 'taskkill.exe'), ['/f', '/t', '/pid', String(child.pid)], { windowsHide: true, stdio: 'ignore' })
        .on('error', late).on('exit', late)
    }
    let timer = setTimeout(giveUp, timeout)
    const heard = (text, from) => {
      if (quiet && !cut) {
        clearTimeout(timer)
        timer = setTimeout(giveUp, timeout)
      }
      onText?.(text, from)
    }
    child.stdout.setEncoding('utf8').on('data', (text) => {
      stdout += text
      heard(text, 'stdout')
    })
    child.stderr.setEncoding('utf8').on('data', (text) => heard(text, 'stderr'))
    child.stdin.on('error', () => {}) // One that ended before it read.
    child.stdin.end(input)
    child.on('error', () => end(null))
    child.on('close', end)
  })
}

const LXSS = 'HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Lxss'
/** Where Windows counts its starts, as `BootId`. */
const PREFETCH = 'HKLM\\SYSTEM\\CurrentControlSet\\Control\\Session Manager\\Memory Management\\PrefetchParameters'

/** What `reg query` prints of the Linux environments, as `{ id, name }`; only those whole, on WSL 2. */
function parseDistributions(text) {
  return text.split(/\r?\n(?=HKEY_)/).flatMap((block) => {
    const id = /^\s*HKEY_[^\r\n]*\\(\{[0-9a-f-]+\})\s*$/im.exec(block)?.[1]
    const value = (name) => new RegExp(`^\\s+${name}\\s+REG_\\w+\\s+(.+?)\\s*$`, 'm').exec(block)?.[1]
    const name = value('DistributionName')
    return id && name && Number(value('State')) === 1 && Number(value('Version')) === 2 ? [{ id, name }] : []
  })
}

/** One name a line, as `wsl.exe -q` prints them. */
const namesIn = (text) => text.split(/\r?\n/).map((name) => name.trim()).filter(Boolean)

// Docker's and others' own, which are no place to work in.
const NOT_A_PLACE = /^(docker-desktop|rancher-desktop|podman-)/

function lines(file) {
  try {
    return fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, '').split(/\r?\n/).map((line) => line.trim()).filter(Boolean)
  } catch {
    return []
  }
}

/** Every server's folder on this PC. */
function folders(root) {
  try {
    return fs.readdirSync(root, { withFileTypes: true }).filter((e) => e.isDirectory()).map((e) => path.join(root, e.name))
  } catch {
    return []
  }
}

const originOf = (address) => (URL.canParse(address) ? new URL(address).origin : null)

/** The folder of the server at `origin`; the last set up, where one moved its data and left an older. */
function folderFor(root, origin) {
  return folders(root)
    .flatMap((dir) => {
      const [at] = lines(path.join(dir, 'server'))
      return at && originOf(at) === origin ? [{ dir, set: fs.statSync(path.join(dir, 'server')).mtimeMs }] : []
    })
    .sort((a, b) => b.set - a.set)[0]?.dir ?? null
}

/** The environments one folder's server was connected in, its own first, as `{ id, name, login, own }`. */
function connectedIn(dir, distributions) {
  const own = lines(path.join(dir, 'environment')).at(-1)
  const named = [
    ...(own ? [{ id: own, login: 'agent', own: true }] : []),
    ...lines(path.join(dir, 'connected')).reverse().map((line) => {
      const [id, ...login] = line.split(' ')
      return { id, login: login.join(' '), own: false }
    }),
  ]
  return named.flatMap((kept) => {
    const found = distributions.find((d) => d.id === kept.id)
    return found ? [{ ...kept, name: found.name }] : []
  })
}

/** The person's own environments: none of any server's here. */
function ownedByPerson(root, distributions) {
  const ours = new Set(folders(root).flatMap((dir) => lines(path.join(dir, 'environment'))))
  return distributions.filter((d) => !ours.has(d.id) && !NOT_A_PLACE.test(d.name)).map(({ id, name }) => ({ id, name }))
}

module.exports = {
  SYSTEM, POWERSHELL, LXSS, PREFETCH, runUnseen, parseDistributions, namesIn, lines, folderFor, connectedIn, ownedByPerson,
}
