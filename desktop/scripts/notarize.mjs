/**
 * Notarization, made to outlast a dropped connection.
 *
 * `notarytool submit --wait` holds one connection to Apple for the whole of their
 * queue, often half an hour, and a single dropped request in that time fails the
 * build even though the submission carries on and is usually accepted. The Intel
 * runners drop one often enough to fail a release. So the upload and the wait are
 * separate calls here, and only the call that failed is retried: a lost wait
 * waits on the same submission again rather than uploading another copy.
 *
 * Used for both artifacts Apple has to see: the .app, from electron-builder's
 * `afterSign` hook so the DMG and the updater's zip are built around the stapled
 * app, and each DMG, from scripts/build.mjs once electron-builder returns.
 */
import { spawn } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'

const env = (name) => (process.env[name] || '').trim()

/**
 * Which complete set of notarytool credentials is present, or null. Three ways
 * to authenticate, and a partial set is not one of them: notarizing with none
 * packages for twenty minutes and then fails at the submission.
 */
export function notarizeAuth() {
  return (env('APPLE_ID') && env('APPLE_APP_SPECIFIC_PASSWORD') && env('APPLE_TEAM_ID') && 'APPLE_ID') ||
    (env('APPLE_API_KEY') && env('APPLE_API_KEY_ID') && env('APPLE_API_ISSUER') && 'APPLE_API_KEY') ||
    (env('APPLE_KEYCHAIN_PROFILE') && 'APPLE_KEYCHAIN_PROFILE') ||
    null
}

function notarytoolAuth() {
  const auth = notarizeAuth()
  if (auth === 'APPLE_API_KEY') {
    return ['--key', env('APPLE_API_KEY'), '--key-id', env('APPLE_API_KEY_ID'), '--issuer', env('APPLE_API_ISSUER')]
  }
  if (auth === 'APPLE_ID') {
    // notarytool offers no way to pass this off the command line, so it is
    // visible to `ps` while it runs. The API key path has no such exposure,
    // which is one more reason CI uses it.
    return ['--apple-id', env('APPLE_ID'), '--password', env('APPLE_APP_SPECIFIC_PASSWORD'), '--team-id', env('APPLE_TEAM_ID')]
  }
  if (auth === 'APPLE_KEYCHAIN_PROFILE') return ['--keychain-profile', env('APPLE_KEYCHAIN_PROFILE')]
  throw new Error('no complete set of Apple notarization credentials')
}

/** Resolves rather than rejects, so the caller decides what a failure means. */
function run(cmd, args) {
  return new Promise((resolve) => {
    const child = spawn(cmd, args)
    let stdout = ''
    let output = ''
    child.stdout.on('data', (d) => { stdout += d; output += d })
    child.stderr.on('data', (d) => { output += d })
    child.on('error', (err) => resolve({ code: 1, stdout, output: err.message }))
    child.on('close', (code) => resolve({ code, stdout, output: output.trim() }))
  })
}

/**
 * notarytool's JSON answer, or null when the call died before giving one. The
 * whole output first, whatever its layout; then its last object on one line, in
 * case anything was printed ahead of it.
 */
function answer(stdout) {
  const parse = (text) => {
    try {
      return JSON.parse(text)
    } catch {
      return null
    }
  }
  const line = stdout.trim().split('\n').reverse().find((l) => l.trim().startsWith('{'))
  return parse(stdout.trim()) ?? (line ? parse(line) : null)
}

async function retrying(what, step, { attempts, delayMs, log }) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await step()
    } catch (err) {
      if (attempt >= attempts) throw new Error(`${what} failed ${attempts} times; the last:\n${err.message}`)
      const wait = delayMs * 2 ** (attempt - 1)
      log(`[notarize] ${what} failed (attempt ${attempt} of ${attempts}); trying again in ${Math.round(wait / 1000)}s:\n${err.message}`)
      await new Promise((resolve) => setTimeout(resolve, wait))
    }
  }
}

const DONE = new Set(['Accepted', 'Invalid', 'Rejected'])

/**
 * Submits `file` to Apple and waits for the verdict. Rejects on any verdict but
 * Accepted, with Apple's log of what it found.
 */
export async function notarize(file, { attempts = 5, delayMs = 30_000, log = console.log } = {}) {
  const name = path.basename(file)
  const options = { attempts, delayMs, log }
  const id = await retrying(`submitting ${name}`, async () => {
    const r = await run('xcrun', ['notarytool', 'submit', file, '--output-format', 'json', ...notarytoolAuth()])
    const submitted = answer(r.stdout)?.id
    if (r.code !== 0 || !submitted) throw new Error(r.output || `notarytool exited ${r.code}`)
    return submitted
  }, options)
  log(`[notarize] ${name}: submission ${id}, waiting on Apple's queue`)
  const status = await retrying(`waiting on ${name} (${id})`, async () => {
    const r = await run('xcrun', ['notarytool', 'wait', id, '--output-format', 'json', ...notarytoolAuth()])
    const verdict = answer(r.stdout)?.status
    if (!DONE.has(verdict)) throw new Error(r.output || `notarytool exited ${r.code}`)
    return verdict
  }, options)
  if (status !== 'Accepted') {
    const details = await run('xcrun', ['notarytool', 'log', id, ...notarytoolAuth()])
    throw new Error(`Apple returned ${status} for ${name} (submission ${id}):\n${details.output}`)
  }
  log(`[notarize] ${name}: accepted`)
}

/**
 * Attaches the ticket to `file`. Retried like the wait: the ticket is fetched
 * from Apple, and it can take a moment after acceptance to be there at all.
 */
export async function staple(file, { attempts = 5, delayMs = 30_000, log = console.log } = {}) {
  await retrying(`stapling ${path.basename(file)}`, async () => {
    const r = await run('xcrun', ['stapler', 'staple', file])
    if (r.code !== 0) throw new Error(r.output || `stapler exited ${r.code}`)
  }, { attempts, delayMs, log })
}

/**
 * electron-builder's `afterSign` hook, which scripts/build.mjs names only when it
 * is notarizing. It runs once the .app is signed and before any target is built
 * from it. notarytool takes a zip of a bundle rather than the bundle itself.
 */
export async function afterSign(context) {
  if (context.electronPlatformName !== 'darwin') return
  const app = path.join(context.appOutDir, `${context.packager.appInfo.productFilename}.app`)
  const dir = mkdtempSync(path.join(os.tmpdir(), 'la-notarize-'))
  try {
    const zip = path.join(dir, `${path.basename(app, '.app')}.zip`)
    const zipped = await run('ditto', ['-c', '-k', '--sequesterRsrc', '--keepParent', app, zip])
    if (zipped.code !== 0) throw new Error(`could not zip ${app} for notarization:\n${zipped.output}`)
    await notarize(zip)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
  await staple(app)
}

// electron-builder's documented contract for a hook named by path; the version
// in use also takes the named export, but a later one need not.
export default afterSign
