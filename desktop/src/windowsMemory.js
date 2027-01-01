'use strict'

const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')

// ---------------------------------------------------------------------------
// How much of this PC's memory Windows gives Linux: one share for every Linux
// environment on it, the person's own included. It is Windows' own setting,
// `memory` under [wsl2] in the person's .wslconfig, which the other settings
// there and their comments outlive. Windows reads it when Linux next starts.
// ---------------------------------------------------------------------------

const GB = 2 ** 30
/** What each side keeps at least: Linux to run the agent in, Windows to run at all. */
const LEAST = 4

const fileIn = (home) => path.join(home, '.wslconfig')

/** The file's text, '' where there is none. Throws for one this cannot write back as it was. */
function readConfig(home = os.homedir()) {
  let bytes
  try {
    bytes = fs.readFileSync(fileIn(home))
  } catch (err) {
    if (err.code === 'ENOENT') return ''
    throw err
  }
  const text = bytes.toString('utf8')
  if (!Buffer.from(text, 'utf8').equals(bytes) || text.includes('\0')) throw new Error('.wslconfig is not UTF-8')
  return text
}

function writeConfig(text, home = os.homedir()) {
  if (text) fs.writeFileSync(fileIn(home), text)
  else fs.rmSync(fileIn(home), { force: true })
}

/** Each line with the section it is in, and whether it is the setting. */
function linesOf(text) {
  let section = ''
  return text.split(/(?<=\n)/).map((line) => {
    const header = /^\uFEFF?\s*\[([^\]]*)\]/.exec(line)
    if (header) section = header[1].trim().toLowerCase()
    const inWsl = section === 'wsl2'
    return { line, header: !!header && inWsl, memory: inWsl && /^\s*memory\s*=/i.test(line) }
  })
}

/** The share the file asks for, in whole GB; null where it leaves it to Windows. */
function shareIn(text) {
  const said = linesOf(text).filter((l) => l.memory).at(-1)?.line
  const [, count, unit] = /=\s*(\d+)\s*([KMGT]?)B?\s*(?:#.*)?$/i.exec(said?.trim() ?? '') || []
  if (!count) return null
  return Math.round((Number(count) * 1024 ** ' KMGT'.indexOf(unit.toUpperCase() || ' ')) / GB)
}

/** What the file says of it, line for line. */
const saidIn = (text) => linesOf(text).filter((l) => l.memory).map((l) => l.line.trim())

/** `text` asking for `gb`, or with null leaving it to Windows; everything else in it stays. */
const withShare = (text, gb) => withSaid(text, gb === null ? [] : [`memory=${gb}GB`])

function withSaid(text, said) {
  const end = text.includes('\r\n') || !text ? '\r\n' : '\n'
  const lines = linesOf(text).filter((l) => !l.memory)
  const setting = said.map((line) => line + end).join('')
  const all = lines.map((l) => l.line)
  if (!setting) return all.join('')
  const at = lines.findIndex((l) => l.header)
  if (at === -1) {
    const before = all.join('')
    return `${before}${before && !before.endsWith('\n') ? end : ''}[wsl2]${end}${setting}`
  }
  if (!all[at].endsWith('\n')) all[at] += end
  all.splice(at + 1, 0, setting)
  return all.join('')
}

/**
 * Has the file ask for `gb`. Answers what undoes it, which leaves any edit made
 * since and is false where the setting itself was one: that is the person's now.
 */
function change(gb, home = os.homedir()) {
  const before = readConfig(home)
  const ours = withShare(before, gb)
  writeConfig(ours, home)
  return () => {
    const found = readConfig(home)
    if (found === ours) writeConfig(before, home)
    else if (saidIn(found).join() === saidIn(ours).join()) writeConfig(withSaid(found, saidIn(before)), home)
    else return false
    return true
  }
}

/** This PC's memory in whole GB, and the most and least that Linux can be given of it. */
function bounds(total = os.totalmem()) {
  const gb = Math.round(total / GB)
  return { total: gb, least: LEAST, most: gb - LEAST }
}

module.exports = { readConfig, shareIn, withShare, change, bounds }
