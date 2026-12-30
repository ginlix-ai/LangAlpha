'use strict'

// How scripts/sign-mac.mjs retries a codesign: Apple's timestamp service drops
// out for minutes, so its failures wait and go again, and every other failure,
// which would only repeat, ends the build at once.

const { test } = require('node:test')
const assert = require('node:assert/strict')
const path = require('node:path')

const scripts = (name) => import(path.join(__dirname, '..', 'scripts', name))

// codesign's own words for the ways the timestamp service fails, as
// execFile's error carries them after the command line.
const NO_TIMESTAMP = 'Command failed: codesign --sign X --timestamp App.app\nApp.app: A timestamp was expected but was not found.'
const NO_SERVICE = 'Command failed: codesign --sign X --timestamp App.app\nApp.app: The timestamp service is not available.'
const UNTRUSTED = 'Command failed: codesign --sign X --timestamp App.app\nApp.app: The timestamp was not trusted.'
const SEALED = 'Command failed: codesign --sign X --timestamp App.app\nApp.app: code object is not signed at all\nIn subcomponent: App.app/Contents/MacOS/helper'

async function attempts(failures, finalError) {
  const { STAMP_RETRY } = await scripts('sign-mac.mjs')
  const { retrying } = await scripts('retrying.mjs')
  const logged = []
  let calls = 0
  const run = retrying('signing App.app', async () => {
    calls++
    if (calls <= failures.length) throw new Error(failures[calls - 1])
    if (finalError) throw new Error(finalError)
    return 'signed'
  }, { ...STAMP_RETRY, delayMs: 1, log: (line) => logged.push(line) })
  return { run, calls: () => calls, logged }
}

test('a timestamp the service did not give is asked for again until it comes', async () => {
  const { run, calls, logged } = await attempts([NO_TIMESTAMP, NO_SERVICE, UNTRUSTED])
  assert.equal(await run, 'signed')
  assert.equal(calls(), 4)
  assert.match(logged[0], /^\[sign\] signing App\.app failed \(attempt 1 of 5\)/)
})

test('a timestamp service that stays down fails the build after the last attempt', async () => {
  const { run, calls } = await attempts([], NO_TIMESTAMP)
  await assert.rejects(run, /failed 5 times[\s\S]*A timestamp was expected/)
  assert.equal(calls(), 5)
})

test('any other codesign failure is thrown on the first attempt', async () => {
  const { run, calls, logged } = await attempts([SEALED])
  await assert.rejects(run, /code object is not signed at all/)
  assert.equal(calls(), 1)
  assert.deepEqual(logged, [])
})
