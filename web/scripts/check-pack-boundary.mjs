// How much pack code a build carries, read from the module map a build writes
// with `MODULE_MAP=<file>` (scripts/vite-plugins/moduleMap.ts):
//
//   MODULE_MAP=map.json VITE_PACKS= pnpm build && node scripts/check-pack-boundary.mjs map.json
//
// A module counts when it sits in a pack's folder (`src/packs/<name>/`) or on
// the finance lists the import ratchet keeps (src/__tests__/financeBoundary.test.ts),
// which are read from that file so the two never disagree. It only reports
// for now: a build without packs still reaches finance through files not yet
// split, and the count is what each slice lowers.

import { readFileSync } from 'node:fs'
import { join } from 'node:path'

const mapFile = process.argv[2]
if (!mapFile) {
  console.error('usage: node scripts/check-pack-boundary.mjs <module-map.json>')
  process.exit(2)
}

const ratchet = readFileSync(join(import.meta.dirname, '../src/__tests__/financeBoundary.test.ts'), 'utf8')
/** @param {string} name */
function listed(name) {
  const body = new RegExp(`const ${name} = \\[([^\\]]*)\\]`).exec(ratchet)?.[1]
  if (!body) throw new Error(`no ${name} list in financeBoundary.test.ts`)
  return [...body.matchAll(/'([^']+)'/g)].map((m) => m[1])
}
const dirs = listed('FINANCE_DIRS')
const files = listed('FINANCE_FILES')

/** @param {string} id a module id relative to web/ */
function packModule(id) {
  if (!id.startsWith('src/')) return false
  const mod = id.slice(4).replace(/\?.*$/, '')
  const bare = mod.replace(/\.(ts|tsx|js|jsx)$/, '').replace(/\/index$/, '')
  const inPack = /^packs\/(?!slots\/|__tests__\/)[^/]+\//.test(mod)
  return inPack || dirs.some((dir) => mod.startsWith(`${dir}/`)) || files.includes(bare)
}

/** @type {{ name: string; bytes: number; modules: Record<string, number> }[]} */
const chunks = JSON.parse(readFileSync(mapFile, 'utf8'))
/** @type {Map<string, { bytes: number; chunks: string[] }>} */
const found = new Map()
for (const chunk of chunks) {
  for (const [id, bytes] of Object.entries(chunk.modules)) {
    if (!packModule(id)) continue
    const hit = found.get(id) ?? { bytes: 0, chunks: [] }
    hit.bytes += bytes
    hit.chunks.push(chunk.name)
    found.set(id, hit)
  }
}

const total = [...found.values()].reduce((sum, hit) => sum + hit.bytes, 0)
console.log(`pack modules in the bundle: ${found.size} (${(total / 1024).toFixed(1)} kB rendered)`)
const top = [...found].sort(([, a], [, b]) => b.bytes - a.bytes).slice(0, 15)
for (const [id, { bytes, chunks: where }] of top) {
  console.log(`  ${(bytes / 1024).toFixed(1).padStart(7)} kB  ${id}  [${where.join(', ')}]`)
}
/** @type {Map<string, number>} */
const byArea = new Map()
for (const id of found.keys()) {
  const area = id.slice(4).split('/').slice(0, 2).join('/')
  byArea.set(area, (byArea.get(area) ?? 0) + 1)
}
console.log('by area:')
for (const [area, count] of [...byArea].sort((a, b) => b[1] - a[1])) console.log(`  ${String(count).padStart(4)}  ${area}`)
