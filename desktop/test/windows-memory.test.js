'use strict'

// The share of the PC's memory Linux gets is a line in the person's own
// settings file: what matters is that the rest of it stays to the letter.

const { test, after } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')

const { cleanup, tempDir } = require('./helpers')
const { readConfig, shareIn, withShare, change, bounds } = require('../src/windowsMemory.js')

after(cleanup)

const THEIRS = '# mine\r\n[wsl2]\r\nnetworkingMode=mirrored\r\nvmIdleTimeout=-1\r\n[experimental]\r\nsparseVhd=true\r\n'

test('the setting goes in, changes and comes out, and the rest of the file stays', () => {
  const set = withShare(THEIRS, 64)
  assert.equal(set, THEIRS.replace('[wsl2]\r\n', '[wsl2]\r\nmemory=64GB\r\n'))
  assert.equal(shareIn(set), 64)
  assert.equal(shareIn(withShare(set, 32)), 32)
  assert.equal(withShare(set, null), THEIRS)
})

test('a file without the section, or none, gets one', () => {
  assert.equal(withShare('', 16), '[wsl2]\r\nmemory=16GB\r\n')
  assert.equal(withShare('[general]\ninstanceIdleTimeout=-1', 16), '[general]\ninstanceIdleTimeout=-1\n[wsl2]\nmemory=16GB\n')
})

test('it is read as WSL does: under its section only, in any unit, the last one counting', () => {
  assert.equal(shareIn('[wsl2]\nmemory = 8192MB # half\n'), 8)
  assert.equal(shareIn('[wsl2]\nMemory=8GB\nmemory=12GB\n'), 12)
  assert.equal(shareIn('[wsl2]\n#memory=8GB\n[other]\nmemory=9GB\n'), null)
  assert.equal(shareIn(''), null)
})

test('a file it cannot write back as it was is left alone', () => {
  const home = tempDir('la-wslconfig-')
  const file = path.join(home, '.wslconfig')
  assert.equal(readConfig(home), '')
  fs.writeFileSync(file, Buffer.from('[wsl2]\r\n', 'utf16le'))
  assert.throws(() => change(8, home), /UTF-8/)
  assert.deepEqual(fs.readFileSync(file), Buffer.from('[wsl2]\r\n', 'utf16le'))
})

test('undoing it puts the file back to the letter, and leaves what was edited since', () => {
  const home = tempDir('la-wslconfig-')
  const file = path.join(home, '.wslconfig')
  const text = () => fs.readFileSync(file, 'utf8')
  const twice = '[wsl2]\r\nmemory=12GB\r\nswap=0\r\nmemory = 16GB # more\r\n'
  fs.writeFileSync(file, twice)
  change(8, home)()
  assert.equal(text(), twice)

  const undo = change(8, home)
  fs.writeFileSync(file, `${text()}processors=6\r\n`)
  undo()
  assert.equal(text(), '[wsl2]\r\nmemory=12GB\r\nmemory = 16GB # more\r\nswap=0\r\nprocessors=6\r\n')

  const theirs = change(8, home)
  fs.writeFileSync(file, '[wsl2]\r\nmemory=24GB\r\n')
  assert.equal(theirs(), false)
  assert.equal(text(), '[wsl2]\r\nmemory=24GB\r\n')

  fs.rmSync(file)
  change(8, home)()
  assert.equal(fs.existsSync(file), false)
})

test('Windows keeps some', () => {
  assert.deepEqual(bounds(93.6 * 2 ** 30), { total: 94, least: 4, most: 90 })
})
