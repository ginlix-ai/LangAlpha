/**
 * electron-builder's own macOS signing, retried for long enough to outlast Apple's
 * timestamp service, with two things signed first and on their own terms: the
 * remote-control helper, and the bundled backend tree where a build carries one.
 *
 * First, because @electron/osx-sign signs the deepest files first and leaves
 * files of one depth in directory order, which reaches the app's main
 * executable before the helper beside it in Contents/MacOS. Signing the main
 * executable seals the bundle, so codesign refuses it while the helper is still
 * unsigned ("code object is not signed at all, In subcomponent").
 *
 * On its own terms, because electron-builder signs every nested Mach-O with
 * `entitlementsInherit`, which here relaxes W^X for the JIT Electron's own
 * helpers need. The remote-control helper takes logins from the network and
 * needs none of it, so it is signed with an empty set, which the repo keeps as
 * a file so the grant stays visible. Identity, keychain, timestamp, hardened
 * runtime and extra arguments are taken as electron-builder resolved them for
 * that file.
 *
 * The backend tree is signed here for a different reason. @electron/osx-sign signs
 * every file `isbinaryfile` calls binary, and in that tree that means every .pyc,
 * font and data file, each getting a signature in its extended attributes. Only
 * Mach-O files are code, so those are found by their headers and signed here,
 * and the walk is told to leave the tree alone.
 *
 * Installed as `mac.sign` by scripts/build.mjs, on a build that carries either.
 */
import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'

import { HELPER_BINARY } from './launch-agent.mjs'
import { MH_EXECUTE, MH_OBJECT, nativeFiles } from './native-files.mjs'
import { retrying } from './retrying.mjs'

const here = path.dirname(fileURLToPath(import.meta.url))

export const HELPER_ENTITLEMENTS = path.join(here, '..', 'resources', 'entitlements.helper.plist')

const HELPER_IN_BUNDLE = path.join('Contents', 'MacOS', HELPER_BINARY)

const helperIn = (opts) => path.resolve(opts.app, HELPER_IN_BUNDLE)

/**
 * Python's and the packages' executables keep the pair V8 and wasmtime need, and
 * nothing is granted `disable-library-validation`: every library in the tree is
 * signed here with the same identity, so validation passes. That is also why
 * wheels downloaded at runtime never load into this interpreter: third-party MCP
 * servers run on the computer, on an environment of their own.
 */
export const PYTHON_ENTITLEMENTS = path.join(here, '..', 'resources', 'entitlements.python.plist')
/** Postgres and Valkey run no JIT and are started by the shell, so they get nothing. */
export const NATIVE_ENTITLEMENTS = path.join(here, '..', 'resources', 'entitlements.native.plist')

const BACKEND_IN_BUNDLE = path.join('Contents', 'Resources', 'backend')

/**
 * The entitlements a Mach-O signs with, null for none, or undefined for a file
 * that is not signed: an object file, which is not code that runs. A universal
 * file in these trees is always a library or an extension module, the
 * interpreter being one uv's build ships thin, so it signs as a library.
 */
function signedAs({ file, native }, python) {
  if (native.format === 'macho-universal') return null
  if (native.format !== 'macho') return undefined
  const { filetype } = native.slices[0]
  if (filetype === null || filetype === MH_OBJECT) return undefined
  if (filetype !== MH_EXECUTE) return null
  return file.startsWith(python) ? PYTHON_ENTITLEMENTS : NATIVE_ENTITLEMENTS
}

/** Every Mach-O under the tree, with the entitlements it signs with, or null for none. */
export function backendSignPlan(appPath) {
  const tree = path.resolve(appPath, BACKEND_IN_BUNDLE)
  if (!existsSync(tree)) return []
  const python = path.join(tree, 'python') + path.sep
  const plan = []
  for (const found of nativeFiles(tree)) {
    const entitlements = signedAs(found, python)
    if (entitlements !== undefined) plan.push({ file: found.file, entitlements })
  }
  return plan
}

/** codesign's arguments for one file in the tree, under the app's identity and hardened runtime. */
export function backendSignArgs(opts, { file, entitlements }) {
  if (!opts.identity) throw new Error('no signing identity for the bundled backend')
  const args = ['--sign', opts.identity, '--force', '--options', 'runtime']
  if (opts.keychain) args.push('--keychain', opts.keychain)
  args.push('--timestamp')
  if (entitlements) args.push('--entitlements', entitlements)
  return [...args, file]
}

const isUnderBackend = (opts, file) => path.resolve(file).startsWith(path.resolve(opts.app, BACKEND_IN_BUNDLE) + path.sep)

/** Two thousand codesigns, each a timestamp round trip to Apple, a few at a time. */
async function signBackendTree(opts) {
  const plan = backendSignPlan(opts.app)
  const run = promisify(execFile)
  let next = 0
  const worker = async () => {
    while (next < plan.length) {
      const item = plan[next++]
      await stamping(`signing ${path.basename(item.file)}`, () => run('codesign', backendSignArgs(opts, item)))
    }
  }
  await Promise.all(Array.from({ length: 8 }, worker))
  console.log(`[build] signed ${plan.length} native files in the bundled backend`)
}

/** codesign's arguments for the helper, built as @electron/osx-sign builds them for any file. */
export function helperSignArgs(opts) {
  if (!opts.identity) throw new Error('no signing identity for the remote control helper')
  const file = helperIn(opts)
  const options = opts.optionsForFile ? opts.optionsForFile(file) : {}
  const args = ['--sign', opts.identity, '--force']
  if (opts.keychain) args.push('--keychain', opts.keychain)
  args.push(options.timestamp ? `--timestamp=${options.timestamp}` : '--timestamp')
  if (options.hardenedRuntime) args.push('--options', 'runtime')
  args.push(...(options.additionalArguments || []))
  return [...args, '--entitlements', HELPER_ENTITLEMENTS, file]
}

/**
 * The sign options electron-builder built, with the helper left out of the
 * walk. One function wrapping electron-builder's own, which it always passes
 * as a function: @electron/osx-sign drops an `ignore` given as an array.
 */
export function withoutHelper(opts) {
  const files = path.resolve(opts.app, 'Contents/Helpers/LangAlpha Files.app')
  const helper = helperIn(opts)
  const ignored = opts.ignore
  return {
    ...opts,
    ignore: (file) => path.resolve(file) === helper || path.resolve(file) === files
      || path.resolve(file).startsWith(files + path.sep) || isUnderBackend(opts, file) || !!ignored?.(file),
  }
}

/**
 * What Finder and System Settings call the app's Finder folder: the app's name,
 * as Settings writes it, so the page and macOS name the same thing. Both
 * editions are one product to a reader, so the self-hosted mark is left off.
 */
export const filesLabel = (app) => `${path.basename(app, '.app').replace(/ OSS$/, '')} Files`

// codesign's words, never the bare word: every command line here carries
// --timestamp, and an execFile error's message starts with the command line.
const TIMESTAMP_MISSING = /A timestamp was expected but was not found|The timestamp service is not available|The timestamp was not trusted/

/**
 * Every codesign here asks Apple's timestamp service to countersign, and that
 * service stops answering for minutes at a time, which codesign reports as a
 * timestamp it expected and did not get, or got and could not trust. Those
 * failures wait and try again on notarization's schedule, about seven minutes in
 * all. Any other codesign failure repeats however long it waits, so it is thrown
 * at once.
 */
export const STAMP_RETRY = { attempts: 5, delayMs: 30_000, tag: 'sign', when: (err) => TIMESTAMP_MISSING.test(err?.message ?? '') }

const stamping = (what, step) => retrying(what, step, STAMP_RETRY)

/**
 * What electron-builder calls in place of its signer. Signs the helper and the
 * backend tree, whichever this bundle has, then the rest with @electron/osx-sign,
 * loaded through electron-builder's own dependency so the two cannot drift apart
 * in version. electron-builder's signer is that call wrapped in three retries
 * five to fifteen seconds apart, too short to outlast the timestamp service; the
 * walk is retried here instead, and from the start, since it signs with --force.
 */
export async function sign(opts) {
  const builder = createRequire(import.meta.url).resolve('electron-builder')
  const signer = createRequire(builder).resolve('app-builder-lib/out/codeSign/macCodeSign')
  const { signAsync } = createRequire(signer)('@electron/osx-sign')
  if (existsSync(helperIn(opts))) {
    await stamping('signing the remote control helper', () => promisify(execFile)('codesign', helperSignArgs(opts)))
    if (process.env.APPLE_TEAM_ID) {
      const run = promisify(execFile)
      const { stdout } = await run('/usr/bin/plutil', [
        '-extract', 'CFBundleIdentifier', 'raw', '-o', '-', path.join(opts.app, 'Contents/Info.plist'),
      ])
      await stamping('signing LangAlpha Files', () => run('/bin/bash', [
        path.join(here, '../file-provider/build.sh'), path.resolve(opts.app, 'Contents/Helpers/LangAlpha Files.app'),
        stdout.trim() + '.files', process.env.APPLE_TEAM_ID, opts.identity, opts.keychain || '',
      ], { env: { ...process.env, FILES_LABEL: filesLabel(opts.app) } }))
    }
  }
  await signBackendTree(opts)
  await stamping(`signing ${path.basename(opts.app)}`, () => signAsync(withoutHelper(opts)))
}
