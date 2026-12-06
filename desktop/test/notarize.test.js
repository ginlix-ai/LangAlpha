'use strict'

// scripts/notarize.mjs against a stand-in `xcrun` that answers from a script, so
// a connection Apple drops partway through its queue can be played on demand.

const { test, beforeEach, after } = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')

const skip = process.platform === 'win32' && 'the stand-in xcrun is a POSIX script'
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'la-notarize-test-'))
const PLAN = path.join(dir, 'plan.json')
const CALLS = path.join(dir, 'calls.jsonl')

// Answers the nth call of each step with the nth scripted reply, or the last.
fs.writeFileSync(path.join(dir, 'xcrun'), `#!/usr/bin/env node
const fs = require('node:fs')
const args = process.argv.slice(2)
const step = args[0] === 'stapler' ? 'staple' : args[1]
const calls = fs.existsSync(${JSON.stringify(CALLS)}) ? fs.readFileSync(${JSON.stringify(CALLS)}, 'utf8').trim().split('\\n').filter(Boolean).map(JSON.parse) : []
const n = calls.filter((c) => c.step === step).length
fs.appendFileSync(${JSON.stringify(CALLS)}, JSON.stringify({ step, args }) + '\\n')
const replies = JSON.parse(fs.readFileSync(${JSON.stringify(PLAN)}, 'utf8'))[step] || [{}]
const reply = replies[Math.min(n, replies.length - 1)]
if (reply.stdout) process.stdout.write(reply.stdout)
if (reply.stderr) process.stderr.write(reply.stderr)
process.exit(reply.code || 0)
`, { mode: 0o755 })

process.env.PATH = `${dir}${path.delimiter}${process.env.PATH}`
process.env.APPLE_KEYCHAIN_PROFILE = 'example'

const quick = { delayMs: 0, log: () => {} }
const submitted = { stdout: JSON.stringify({ id: 'sub-1', message: 'Successfully uploaded file' }) + '\n' }
const dropped = { code: 1, stderr: 'Error: HTTPError(statusCode: nil, error: Error Domain=NSURLErrorDomain Code=-1001 "The request timed out.")' }
const verdict = (status) => ({ stdout: JSON.stringify({ id: 'sub-1', status, message: `Processing complete` }) + '\n' })

const plan = (steps) => fs.writeFileSync(PLAN, JSON.stringify(steps))
const calls = (step) => fs.readFileSync(CALLS, 'utf8').trim().split('\n').map(JSON.parse).filter((c) => c.step === step)
const load = () => import(path.join(__dirname, '..', 'scripts', 'notarize.mjs'))

beforeEach(() => fs.rmSync(CALLS, { force: true }))
after(() => fs.rmSync(dir, { recursive: true, force: true }))

test('a dropped wait waits on the same submission again instead of failing', { skip }, async () => {
  const { notarize } = await load()
  plan({ submit: [submitted], wait: [dropped, dropped, verdict('Accepted')] })
  await notarize('/tmp/App.zip', quick)
  assert.equal(calls('submit').length, 1, 'the file was uploaded again')
  assert.deepEqual(calls('wait').map((c) => c.args[2]), ['sub-1', 'sub-1', 'sub-1'])
})

test('an answer spread over several lines is read whole', { skip }, async () => {
  const { notarize } = await load()
  const pretty = (o) => ({ stdout: JSON.stringify(o, null, 2) + '\n' })
  plan({ submit: [pretty({ id: 'sub-1', message: 'Successfully uploaded file' })], wait: [pretty({ id: 'sub-1', status: 'Accepted' })] })
  await notarize('/tmp/App.zip', { ...quick, attempts: 1 })
})

test("a refused submission fails at once with Apple's account of it", { skip }, async () => {
  const { notarize } = await load()
  plan({ submit: [submitted], wait: [verdict('Invalid')], log: [{ stdout: 'The binary is not signed with a valid Developer ID certificate.' }] })
  await assert.rejects(notarize('/tmp/App.zip', quick), /Invalid[\s\S]*valid Developer ID/)
  assert.equal(calls('wait').length, 1, 'a verdict was retried')
})

test('a connection that never comes back fails after the last attempt', { skip }, async () => {
  const { notarize } = await load()
  plan({ submit: [submitted], wait: [dropped] })
  await assert.rejects(notarize('/tmp/App.zip', { ...quick, attempts: 3 }), /failed 3 times[\s\S]*timed out/)
  assert.equal(calls('wait').length, 3)
})

test('a failed upload is tried again', { skip }, async () => {
  const { notarize } = await load()
  plan({ submit: [dropped, submitted], wait: [verdict('Accepted')] })
  await notarize('/tmp/App.zip', quick)
  assert.equal(calls('submit').length, 2)
})

test('stapling is retried until the ticket is there', { skip }, async () => {
  const { staple } = await load()
  plan({ staple: [{ code: 65, stderr: 'CloudKit query for App.dmg failed due to "Record not found".' }, {}] })
  await staple('/tmp/App.dmg', quick)
  assert.equal(calls('staple').length, 2)
})
