'use strict'

// The oldest macOS an update runs on, as an installed app reads it from the feed.

const { test } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')

const floor = import('../scripts/update-floor.mjs')

function manifest(t, text = 'version: 1.0.0\npath: app.zip\n') {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'la-floor-'))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  const file = path.join(dir, 'latest-mac.yml')
  fs.writeFileSync(file, text)
  return file
}

test('the manifest names the Darwin version of the apps\' oldest macOS', async (t) => {
  const { writeUpdateFloor } = await floor
  const file = manifest(t)
  assert.equal(writeUpdateFloor(file, ['13.0', '13.0']), '22.0.0')
  assert.equal(fs.readFileSync(file, 'utf8'), 'version: 1.0.0\npath: app.zip\nminimumSystemVersion: 22.0.0\n')
})

test('a macOS it does not know, apps that differ, and no app at all stop the build', async (t) => {
  const { writeUpdateFloor } = await floor
  const file = manifest(t)
  assert.throws(() => writeUpdateFloor(file, ['99.0']), /macOS 99\.0/)
  assert.throws(() => writeUpdateFloor(file, ['']), /\(none\)/)
  assert.throws(() => writeUpdateFloor(file, ['13.0', '13.5']), /different macOS versions/)
  assert.throws(() => writeUpdateFloor(file, []), /none was found/)
  assert.equal(fs.readFileSync(file, 'utf8'), 'version: 1.0.0\npath: app.zip\n')
})

test('the installed Electron has a floor that is listed', { skip: process.platform !== 'darwin' }, async () => {
  const { darwinFloor } = await floor
  const plist = path.join(path.dirname(require.resolve('electron/package.json')), 'dist', 'Electron.app', 'Contents', 'Info.plist')
  const { execFileSync } = require('node:child_process')
  assert.ok(darwinFloor(execFileSync('plutil', ['-extract', 'LSMinimumSystemVersion', 'raw', plist], { encoding: 'utf8' }).trim()))
})
