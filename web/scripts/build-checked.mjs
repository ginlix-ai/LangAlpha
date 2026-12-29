// Builds the app with the packs named into its own directory, beside the
// usual `dist`, and holds it to scripts/check-pack-boundary.mjs, nothing of a
// pack the build did not select, and to scripts/catalog-reads.mjs, nothing in
// the main catalog the entry does not read. The first-load ceiling and chunk
// set in check-critical-path.mjs are measured on the shipped build, so they
// are not run here. The rest of the build's env (host mode, Supabase
// variables) is the caller's, as for `pnpm build`.
//
//   node scripts/build-checked.mjs <out-dir> [packs] [pack roots]
//   pnpm build:no-packs     no pack, into dist-no-packs/
//   pnpm build:example      the sample pack alone, into dist-example/
//
// Packs and roots are comma lists as `VITE_PACKS` and `VITE_PACK_ROOTS` take
// them; no packs means none, and no roots means src/packs.

import { spawnSync } from 'node:child_process'
import { mkdirSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'

const [out, packs = '', roots] = process.argv.slice(2)
if (!out) {
  console.error('usage: node scripts/build-checked.mjs <out-dir> [packs] [pack roots]')
  process.exit(2)
}

const WEB = join(import.meta.dirname, '..')
const MAP = join(WEB, `node_modules/.cache/pack-boundary/${out}.json`)
const vite = join(dirname(createRequire(import.meta.url).resolve('vite/package.json')), 'bin/vite.js')

mkdirSync(dirname(MAP), { recursive: true })
/** @type {NodeJS.ProcessEnv} */
const env = { ...process.env, VITE_PACKS: packs, MODULE_MAP: MAP }
if (roots === undefined) delete env.VITE_PACK_ROOTS
else env.VITE_PACK_ROOTS = roots
/** @param {string[]} args */
function run(args) {
  const { status } = spawnSync(process.execPath, args, { cwd: WEB, env, stdio: 'inherit' })
  if (status !== 0) process.exit(status ?? 1)
}
// Its own directory, so it can run beside another build of this checkout.
run([vite, 'build', '--outDir', out, '--logLevel', 'warn', '--bypass-lock'])
run([join(WEB, 'scripts/check-pack-boundary.mjs'), MAP, out])
run([join(WEB, 'scripts/catalog-reads.mjs'), out])
