// Fails a build that carries a pack it was not built with. Reads the module
// map a build writes with `MODULE_MAP=<file>` (scripts/vite-plugins/moduleMap.ts)
// and the files it emitted:
//
//   VITE_PACKS= MODULE_MAP=map.json pnpm exec vite build --outDir out
//   VITE_PACKS= node scripts/check-pack-boundary.mjs map.json out
//
// `pnpm build:no-packs` and `pnpm build:example` do both
// (scripts/build-checked.mjs). The packs the build left out are those in its
// pack roots that `VITE_PACKS` does not name (unset is finance, empty is none;
// the roots are `VITE_PACK_ROOTS`, src/packs when unset), so run this with the
// build's own `VITE_PACKS` and `VITE_PACK_ROOTS`. For each one the build must
// hold:
//
//  - no module from its folder (`<root>/<name>/`), and for finance none on
//    the lists the import ratchet keeps (src/__tests__/packBoundary.test.ts),
//    which are read from that file so the two never disagree;
//  - no read of a namespace it owns in any emitted file: a key with it, its
//    `ns` option, a `useTranslation` or i18next call given it, or a list of
//    namespaces holding it (scripts/packNamespaceReads.ts);
//  - none of its strings: a sample of every catalog it ships (its namespaces,
//    the keys it adds to base's, the base strings it rewords), each one that
//    base's own catalogs and code do not also hold.

import { existsSync, readFileSync, readdirSync } from 'node:fs'
import { join, relative, resolve } from 'node:path'
import { namespaceReads } from './packNamespaceReads.ts'
import { packFolders, packRoots } from './vite-plugins/packRoots.ts'

const WEB = join(import.meta.dirname, '..')
const SRC = join(WEB, 'src')
/** Strings sampled from each catalog file, longest first: the long ones are the pack's own. */
const PER_FILE = 25

const mapFile = process.argv[2] ?? process.env.MODULE_MAP
const outDir = resolve(process.argv[3] ?? 'dist')
if (!mapFile || !existsSync(mapFile) || !existsSync(outDir)) {
  console.error('usage: VITE_PACKS=<as built> node scripts/check-pack-boundary.mjs <module-map.json> <out-dir>')
  process.exit(2)
}

const selected = process.env.VITE_PACKS === undefined
  ? ['finance']
  : process.env.VITE_PACKS.split(',').map((name) => name.trim()).filter(Boolean)
/** Each pack in the build's roots and its folder. */
const folders = packFolders(WEB, packRoots(process.env.VITE_PACK_ROOTS))
const onDisk = [...folders.keys()]
const absent = onDisk.filter((name) => !selected.includes(name))
/** Each absent pack's folder as a module id starts, relative to web/. */
const absentPrefixes = absent.map((pack) => ({ pack, prefix: `${relative(WEB, /** @type {string} */ (folders.get(pack))).split('\\').join('/')}/` }))

const ratchet = readFileSync(join(SRC, '__tests__/packBoundary.test.ts'), 'utf8')
/** @param {string} name */
function listed(name) {
  const body = new RegExp(`const ${name} = \\[([^\\]]*)\\]`).exec(ratchet)?.[1]
  if (!body) throw new Error(`no ${name} list in packBoundary.test.ts`)
  return [...body.matchAll(/'([^']+)'/g)].map((m) => m[1])
}
const financeLists = { dirs: listed('FINANCE_DIRS'), files: listed('FINANCE_FILES') }
const financeDirs = absent.includes('finance') ? financeLists.dirs : []
const financeFiles = absent.includes('finance') ? financeLists.files : []

/** The absent pack a module id (relative to web/) belongs to, or null. */
function ownerOf(/** @type {string} */ id) {
  const owner = absentPrefixes.find(({ prefix }) => id.startsWith(prefix))
  if (owner) return owner.pack
  if (!id.startsWith('src/')) return null
  const mod = id.slice(4).replace(/\?.*$/, '')
  const bare = mod.replace(/\.(ts|tsx|js|jsx)$/, '').replace(/\/index$/, '')
  return financeDirs.some((dir) => mod.startsWith(`${dir}/`)) || financeFiles.includes(bare) ? 'finance' : null
}

/** @type {string[]} */
const failures = []

/** @type {{ name: string; modules: Record<string, number> }[]} */
const chunks = JSON.parse(readFileSync(mapFile, 'utf8'))
/** @type {Map<string, string[]>} */
const modules = new Map()
for (const chunk of chunks) {
  for (const id of Object.keys(chunk.modules)) {
    if (ownerOf(id)) modules.set(id, [...(modules.get(id) ?? []), chunk.name])
  }
}
for (const [id, where] of [...modules].sort()) failures.push(`module ${id}  [${where.join(', ')}]`)

/** @param {unknown} node @param {string[]} into */
function leaves(node, into = []) {
  if (typeof node === 'string') into.push(node)
  else if (node && typeof node === 'object') for (const value of Object.values(node)) leaves(value, into)
  return into
}
/** @param {string} dir */
function jsonFiles(dir) {
  return readdirSync(dir, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile() && entry.name.endsWith('.json'))
    .map((entry) => join(entry.parentPath, entry.name))
}

const baseStrings = new Set(jsonFiles(join(SRC, 'locales')).flatMap((file) => leaves(JSON.parse(readFileSync(file, 'utf8')))))
// A pack string base copy holds inside a longer one ("earnings calendar" in
// "the earnings calendar") is no sign of the pack either.
const baseCopy = [...baseStrings].join('\n')
// Base code's own text, tests aside: a pack string base also writes out (a
// sentence both say) is no sign of the pack.
const baseSource = readdirSync(SRC, { recursive: true, withFileTypes: true })
  .filter((entry) => entry.isFile() && /\.(ts|tsx|js|jsx)$/.test(entry.name) && !/\.test\./.test(entry.name))
  .map((entry) => relative(SRC, join(entry.parentPath, entry.name)).split('\\').join('/'))
  .filter((file) => {
    const bare = file.replace(/\.(ts|tsx|js|jsx)$/, '').replace(/\/index$/, '')
    return !/(^|\/)__tests__\//.test(file)
      && !/^packs\/(?!slots\/)[^/]+\//.test(file)
      && !financeLists.dirs.some((dir) => file.startsWith(`${dir}/`))
      && !financeLists.files.includes(bare)
  })
  .map((file) => readFileSync(join(SRC, file), 'utf8'))
  .join('\n')
// A string a chunk may hold escaped is left out of the sample rather than
// searched for in every escaping a bundler might pick.
const plain = (/** @type {string} */ value) => !/["'`\\\n]/.test(value)
const telling = (/** @type {string} */ value) => /[\u4e00-\u9fff]{6}/.test(value) || (value.length >= 16 && value.includes(' '))

/** A pack's own namespaces: the folders in its locales/ that are no fragment or rewording. */
function ownedNamespaces(/** @type {string} */ pack) {
  const locales = join(/** @type {string} */ (folders.get(pack)), 'locales')
  if (!existsSync(locales)) return []
  return readdirSync(locales, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && /^[^+=.]/.test(entry.name))
    .map((entry) => entry.name)
}
const knownNamespaces = new Set([
  'translation',
  ...readdirSync(join(SRC, 'locales'), { withFileTypes: true }).filter((entry) => entry.isDirectory()).map((entry) => entry.name),
  ...onDisk.flatMap(ownedNamespaces),
])
const absentNamespaces = absent.map((pack) => ({ pack, namespaces: ownedNamespaces(pack) }))

/** @type {{ pack: string; probe: string; from: string }[]} */
const probes = []
for (const pack of absent) {
  const locales = join(/** @type {string} */ (folders.get(pack)), 'locales')
  if (!existsSync(locales)) continue
  for (const entry of readdirSync(locales, { withFileTypes: true })) {
    if (!entry.isDirectory()) continue
    for (const file of jsonFiles(join(locales, entry.name))) {
      const sample = [...new Set(leaves(JSON.parse(readFileSync(file, 'utf8'))))]
        .filter((value) => plain(value) && telling(value) && !baseCopy.includes(value) && !baseSource.includes(value))
        .sort((a, b) => b.length - a.length || a.localeCompare(b))
        .slice(0, PER_FILE)
      const from = relative(locales, file)
      for (const probe of sample) probes.push({ pack, probe, from })
    }
  }
}

const emitted = readdirSync(outDir, { recursive: true, withFileTypes: true })
  .filter((entry) => entry.isFile() && /\.(js|mjs|html|json)$/.test(entry.name))
  .map((entry) => join(entry.parentPath, entry.name))
let reads = 0
for (const file of emitted) {
  const text = readFileSync(file, 'utf8')
  for (const { pack, namespaces } of absentNamespaces) {
    for (const { ns, shape, excerpt } of namespaceReads(text, namespaces, knownNamespaces)) {
      reads += 1
      failures.push(`${pack} namespace "${ns}" read (${shape}) in ${relative(outDir, file)}: ${JSON.stringify(excerpt)}`)
    }
  }
  for (const { pack, probe, from } of probes) {
    if (text.includes(probe)) failures.push(`${pack} string from ${from} in ${relative(outDir, file)}: ${JSON.stringify(probe)}`)
  }
}

const left = absent.length ? absent.join(', ') : 'none'
const namespaceCount = absentNamespaces.reduce((sum, { namespaces }) => sum + namespaces.length, 0)
console.log(`packs left out: ${left}; ${modules.size} of their modules, ${reads} reads of their ${namespaceCount} namespaces, ${probes.length} probe strings over ${emitted.length} files`)
if (failures.length) {
  console.error(`✗ the build carries ${failures.length} piece(s) of a pack it was built without:`)
  for (const line of failures.slice(0, 50)) console.error(`  ${line}`)
  if (failures.length > 50) console.error(`  … and ${failures.length - 50} more`)
  process.exit(1)
}
console.log('✓ no pack it was built without')
