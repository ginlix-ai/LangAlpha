// Holds the main i18n catalog to what first paint needs.
//
// Every visitor downloads the main catalog (`locales/<locale>.json`, with the
// selected packs' `+translation` merged in) before the app renders, so a key
// there that only lazy code reads is paid for on every load. Copy that only
// lazy code reads belongs in a namespace folder, loaded beside the chunk that
// reads it (`withCopy`, src/i18n.ts). This check fails the build on a main key
// the entry does not read, unless main-catalog-exceptions.json excuses it.
//
// Reads are found in the emitted chunks rather than the source, since only the
// bundle knows which module landed in the entry. A chunk reads a key when it
// holds a string that names it: the key itself, its plural or context base
// (`files_one` and `open_chart` are read as `files` and `open`), a group above
// it (`t('x.list', { returnObjects: true })` or a prefix held in a variable,
// `S + '.title'`), a prefix a key is completed from at runtime (the head of a
// template, `` `status.${s}` ``, or a literal ending in `.` or `_`), or a key
// any chunk completes with a suffix (`` `${key}Unnamed` ``). A lone section
// name is never a read of the whole section, since words like `chat` are
// everywhere; a reader of a whole section is an exception.

import { readFileSync, readdirSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { parseAst } from 'vite'
import { CATALOG_URL } from './locale-preload.ts'

/** @typedef {{ type: string, [key: string]: unknown }} AstNode */

export const EXCEPTIONS = join(import.meta.dirname, 'main-catalog-exceptions.json')

/** @param {unknown} v @returns {v is AstNode} */
const isNode = (v) => typeof v === 'object' && v !== null && typeof (/** @type {AstNode} */ (v)).type === 'string'

/** A chunk's file name without its content hash. @param {string} file */
const chunkName = (file) => file.replace(/\.js$/, '').replace(/-[A-Za-z0-9_-]{8}$/, '')

/**
 * The strings a chunk holds (literals and template text), the heads of its
 * templates, the text after an empty head, and the chunks it imports statically.
 * @param {string} code
 */
function scanChunk(code) {
  /** @type {Set<string>} */ const literals = new Set()
  /** @type {Set<string>} */ const heads = new Set()
  /** @type {Set<string>} */ const tails = new Set()
  /** @type {Set<string>} */ const imports = new Set()
  /** @param {unknown} node */
  const walk = (node) => {
    if (Array.isArray(node)) {
      for (const child of node) walk(child)
      return
    }
    if (!isNode(node)) return
    if (node.type === 'Literal' && typeof node.value === 'string') literals.add(node.value)
    else if (node.type === 'TemplateLiteral') {
      const quasis = /** @type {{ value: { cooked: string | null, raw: string } }[]} */ (node.quasis)
      const expressions = /** @type {unknown[]} */ (node.expressions)
      quasis.forEach((q, i) => {
        const text = q.value.cooked ?? q.value.raw
        if (i === 0 && expressions.length) heads.add(text)
        else literals.add(text)
        if (i === 1 && quasis[0].value.cooked === '' && /^[A-Za-z]/.test(text)) tails.add(text)
      })
    } else if (
      (node.type === 'ImportDeclaration' || node.type === 'ExportAllDeclaration' || node.type === 'ExportNamedDeclaration')
      && isNode(node.source) && typeof node.source.value === 'string'
    ) {
      imports.add(node.source.value.split('/').pop() ?? '')
    }
    for (const [key, value] of Object.entries(node)) {
      if (key !== 'type' && key !== 'start' && key !== 'end' && typeof value === 'object') walk(value)
    }
  }
  walk(parseAst(code))
  return { literals, heads, tails, imports }
}

/** @param {Record<string, unknown>} tree @param {string} [prefix] @param {string[]} [out] */
function leaves(tree, prefix = '', out = []) {
  for (const [key, value] of Object.entries(tree)) {
    const at = prefix ? `${prefix}.${key}` : key
    if (value && typeof value === 'object') leaves(/** @type {Record<string, unknown>} */ (value), at, out)
    else out.push(at)
  }
  return out
}

/**
 * Which main-catalog keys a build reads, and from which chunks.
 * @param {string} outDir
 */
export async function catalogReads(outDir) {
  const assets = join(outDir, 'assets')
  const html = readFileSync(join(outDir, 'index.html'), 'utf8')

  // The main catalogs as the build wrote them, the selected packs' keys merged in.
  const catalogFiles = [...html.matchAll(CATALOG_URL)].map(([, locale, file]) => ({ locale, file }))
  if (!catalogFiles.length) throw new Error(`no locale catalog preload in ${join(outDir, 'index.html')}`)
  /** @type {Set<string>} */
  const keySet = new Set()
  for (const { locale, file } of catalogFiles) {
    const mod = await import(pathToFileURL(resolve(assets, file)).href)
    // The default export is the whole catalog. Named exports leave out any
    // section whose name is no JS identifier (`my-pack`), so they are only the
    // fallback for a chunk with no default.
    const named = Object.fromEntries(Object.entries(mod).filter(([name]) => name !== 'default'))
    const catalog = mod.default ?? named
    if (!catalog || typeof catalog !== 'object' || !Object.keys(catalog).length) {
      throw new Error(`the ${locale} catalog chunk ${file} holds no keys`)
    }
    for (const key of leaves(catalog)) keySet.add(key)
  }
  const keys = [...keySet].sort()
  const sections = new Set(keys.map((k) => k.slice(0, k.indexOf('.'))))

  /** Keys starting with `prefix`, from the sorted list. @param {string} prefix */
  const startingWith = (prefix) => {
    let lo = 0
    let hi = keys.length
    while (lo < hi) {
      const mid = (lo + hi) >> 1
      if (keys[mid] < prefix) lo = mid + 1
      else hi = mid
    }
    const out = []
    for (let i = lo; i < keys.length && keys[i].startsWith(prefix); i++) out.push(keys[i])
    return out
  }
  /** The keys a string names. @param {string} s @param {boolean} head */
  const named = (s, head) => {
    const dot = s.indexOf('.')
    // A top-level string (`t('title')`) is a key of its own, not a section.
    if (dot < 0) return keySet.has(s) ? [s] : []
    if (dot === 0 || !sections.has(s.slice(0, dot))) return []
    if (head || s.endsWith('.') || s.endsWith('_')) return startingWith(s)
    const out = keySet.has(s) ? [s] : []
    // A plural or an i18next context (`{ context: kind }` reads `key_kind`).
    for (const k of startingWith(`${s}_`)) if (!k.includes('.', s.length)) out.push(k)
    out.push(...startingWith(`${s}.`))
    return out
  }

  // Only a chunk holding something key-like is parsed: most of the bundle is
  // vendor code and syntax grammars, and parsing all of it costs seconds.
  const escape = (/** @type {string} */ s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  const keyish = new RegExp(`["'\`](?:${[...sections].map(escape).join('|')})\\.|\\$\\{[^}\`]*\\}[A-Za-z]`)
  const catalogChunks = new Set(catalogFiles.map((c) => c.file))
  const files = new Set(readdirSync(assets).filter((f) => f.endsWith('.js') && !catalogChunks.has(f)))
  /** @type {Map<string, ReturnType<typeof scanChunk>>} */
  const scans = new Map()
  const scanOf = (/** @type {string} */ file) => {
    let scan = scans.get(file)
    if (!scan) scans.set(file, (scan = scanChunk(readFileSync(join(assets, file), 'utf8'))))
    return scan
  }
  /** @type {Map<string, Set<string>>} */
  const readers = new Map()
  const addReader = (/** @type {string} */ key, /** @type {string} */ file) => {
    let set = readers.get(key)
    if (!set) readers.set(key, (set = new Set()))
    set.add(file)
  }
  /** @type {Set<string>} */
  const tails = new Set()
  for (const file of files) {
    if (!keyish.test(readFileSync(join(assets, file), 'utf8'))) continue
    const scan = scanOf(file)
    for (const s of scan.literals) for (const key of named(s, false)) addReader(key, file)
    for (const s of scan.heads) for (const key of named(s, true)) addReader(key, file)
    for (const tail of scan.tails) tails.add(tail)
  }
  // A suffix one chunk appends (a helper's `${key}Unnamed`) to a key another
  // chunk reads: the suffixed key is read wherever the key is.
  for (const [key, chunks] of [...readers]) {
    for (const tail of tails) if (keySet.has(key + tail)) for (const c of chunks) addReader(key + tail, c)
  }

  /** The chunks given and everything they import statically. @param {string[]} roots */
  const closure = (roots) => {
    /** @type {Set<string>} */
    const seen = new Set()
    const queue = [...roots]
    while (queue.length) {
      const file = /** @type {string} */ (queue.pop())
      if (seen.has(file) || !files.has(file)) continue
      seen.add(file)
      for (const dep of scanOf(file).imports) queue.push(dep)
    }
    return seen
  }
  const entries = [...html.matchAll(/<script\b[^>]*\bsrc="[^"]*\/assets\/([^"]+\.js)"/g)].map((m) => m[1])
  if (!entries.length) throw new Error(`no entry script in ${join(outDir, 'index.html')}`)
  const entryFiles = closure(entries)
  /** @type {Set<string>} */
  const entry = new Set()
  for (const [key, chunks] of readers) if ([...chunks].some((c) => entryFiles.has(c))) entry.add(key)
  return { keys, entry, readers, entryFiles, files, closure }
}

/** @typedef {{ chunks: Record<string, string>, keys: Record<string, string> }} Exceptions */

/**
 * The main keys a build has no reason to carry: the entry does not read them
 * and no exception covers them. An exception names a chunk, whose keys (its
 * static imports' included) stay in main, or a key, or a group as `prefix.*`.
 * @param {string} outDir
 * @param {Exceptions} exceptions
 */
export async function strayMainKeys(outDir, exceptions) {
  const { keys, entry, readers, files, closure } = await catalogReads(outDir)
  // An exception can name a chunk or a key a build with other packs or
  // another host mode does not have, so one that matches nothing is no error.
  const excused = closure([...files].filter((f) => Object.hasOwn(exceptions.chunks, chunkName(f))))
  const patterns = Object.keys(exceptions.keys)
  const matches = (/** @type {string} */ p, /** @type {string} */ key) => (p.endsWith('.*') ? key.startsWith(p.slice(0, -1)) : key === p)
  /** @type {{ key: string, chunks: string[] }[]} */
  const stray = []
  for (const key of keys) {
    if (entry.has(key) || patterns.some((p) => matches(p, key))) continue
    const chunks = [...(readers.get(key) ?? [])]
    if (chunks.some((c) => excused.has(c))) continue
    stray.push({ key, chunks: [...new Set(chunks.map(chunkName))].sort() })
  }
  return { stray, keyCount: keys.length, entryCount: entry.size }
}

/**
 * The exceptions file, read strictly: a missing file, another shape or an
 * entry without its reason fails rather than excusing nothing or everything.
 * @returns {Exceptions}
 */
export function readExceptions(file = EXCEPTIONS) {
  const parsed = JSON.parse(readFileSync(file, 'utf8'))
  for (const part of ['chunks', 'keys']) {
    const table = parsed?.[part]
    if (!table || typeof table !== 'object' || Object.values(table).some((why) => typeof why !== 'string' || !why.trim())) {
      throw new Error(`${file}: "${part}" must map each name to the reason it stays in the main catalog`)
    }
  }
  return parsed
}

// `node scripts/catalog-reads.mjs [dist]` runs the check alone and lists every stray key.
if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const started = Date.now()
  const { stray, keyCount, entryCount } = await strayMainKeys(process.argv[2] || 'dist', readExceptions())
  console.log(`${keyCount} main keys, ${entryCount} read by the entry, ${stray.length} stray (${Date.now() - started} ms)`)
  for (const { key, chunks } of stray) console.log(`  ${key}  ${chunks.length ? `read by ${chunks.join(', ')}` : 'read by nothing'}`)
  process.exit(stray.length ? 1 : 0)
}
