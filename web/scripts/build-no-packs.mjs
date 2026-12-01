// Builds the app with no pack into its own directory, beside the usual `dist`,
// and holds it to scripts/check-pack-boundary.mjs. The rest of the build's env
// (host mode, Supabase variables) is the caller's, as for `pnpm build`.
//
//   pnpm build:no-packs

import { spawnSync } from 'node:child_process'
import { mkdirSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'

const WEB = join(import.meta.dirname, '..')
const OUT = 'dist-no-packs'
const MAP = join(WEB, 'node_modules/.cache/pack-boundary/module-map.json')
const vite = join(dirname(createRequire(import.meta.url).resolve('vite/package.json')), 'bin/vite.js')

mkdirSync(dirname(MAP), { recursive: true })
const env = { ...process.env, VITE_PACKS: '', MODULE_MAP: MAP }
/** @param {string[]} args */
function run(args) {
  const { status } = spawnSync(process.execPath, args, { cwd: WEB, env, stdio: 'inherit' })
  if (status !== 0) process.exit(status ?? 1)
}
run([vite, 'build', '--outDir', OUT, '--logLevel', 'warn'])
run([join(WEB, 'scripts/check-pack-boundary.mjs'), MAP, OUT])
