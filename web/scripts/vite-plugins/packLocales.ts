import fs from 'node:fs';
import path from 'node:path';
import { DEFAULT_PACK_ROOTS, packFolders } from './packRoots.ts';

// A pack's copy sits in `<root>/<name>/locales/` (`src/packs/<name>/locales/`
// for a pack in the default root), beside base's `src/locales/`:
//
//  - `<ns>/<locale>.json`: a namespace the pack owns, which `virtual:packs/locales`
//    adds to the loaders in src/i18n.ts, so its keys are `ns:key` like a base one's.
//  - `+<ns>/<locale>.json`: keys the pack adds to a base namespace (`+translation`
//    is the main catalog), merged into the base file as it loads, so a key keeps
//    its name and arrives in the same chunk whichever side holds it.
//  - `=<ns>/<locale>.json`: base strings the pack words its own way, for copy that
//    names what only the pack brings ("search threads, files, tickers"). Base
//    holds the wording for a build without it; each leaf here must be a string
//    base holds, and two selected packs may not reword one.
//  - `copy.json`: what a base lazy import also loads when the pack is in, keyed by
//    the `__PACK_COPY_*__` constant that import's `withCopy` list spreads
//    (src/packs/slots/copySites.d.ts), since the chunk it loads reads the pack's keys.

const COPY_SITES = 'packs/slots/copySites.d.ts';
const SITE = /declare const (__PACK_COPY_[A-Z0-9_]+__)\b/g;

type Tree = { [key: string]: unknown };
const isTree = (value: unknown): value is Tree => typeof value === 'object' && value !== null && !Array.isArray(value);

export interface PackLocales {
  /** Each owned namespace, its locales and their files, in pack order. */
  namespaces: Map<string, Map<string, string>>;
  /**
   * Each base catalog file a selected pack adds to or rewords, and the
   * fragments, in pack order. Both are in Vite's spelling of a path (forward
   * slashes), which is how the module id and a watcher's file name reach them.
   */
  fragments: Map<string, string[]>;
  /** The fragments among them that reword base's strings rather than add keys. */
  rewords: Set<string>;
  /** Every copy site base declares, with what the selected packs add to it. */
  copy: Record<string, string[]>;
  /** The folders the owned namespaces sit in. */
  dirs: string[];
}

/**
 * A path as Vite spells a module id and a watched file: forward slashes, on
 * every platform. Vite's own `normalizePath` turns backslashes only on Windows,
 * and importing `vite` here would load the bundler into every test of this file.
 */
export function vitePath(file: string): string {
  return path.posix.normalize(file.replaceAll('\\', '/'));
}

// A dotfile is the file system's or an editor's (`.DS_Store`), never copy.
const hidden = (name: string) => name.startsWith('.');

function folders(dir: string): string[] {
  if (!fs.existsSync(dir)) return [];
  return fs.readdirSync(dir, { withFileTypes: true }).filter((e) => e.isDirectory() && !hidden(e.name)).map((e) => e.name).sort();
}

function jsonFiles(dir: string): string[] {
  return fs.readdirSync(dir).filter((f) => f.endsWith('.json') && !hidden(f)).sort();
}

/**
 * Base keys in file order, then each later source's, deeper keys merged the
 * same way. A key two sources both set (a leaf, or a leaf against a group) is
 * an error naming both, so no source can quietly change another's string.
 */
export function mergeCatalog(sources: readonly { source: string; catalog: Tree }[]): Tree {
  const owners = new Map<string, string>();
  const into = (target: Tree, add: Tree, source: string, at: string): Tree => {
    for (const [key, value] of Object.entries(add)) {
      const where = at ? `${at}.${key}` : key;
      const prior = Object.hasOwn(target, key) ? target[key] : undefined;
      if (prior === undefined) {
        owners.set(where, source);
        target[key] = isTree(value) ? into({}, value, source, where) : value;
      } else if (isTree(prior) && isTree(value)) {
        into(prior, value, source, where);
      } else {
        throw new Error(`[packs] the key "${where}" is in both ${owners.get(where)} and ${source}; keep one`);
      }
    }
    return target;
  };
  const merged: Tree = {};
  for (const { source, catalog } of sources) into(merged, catalog, source, '');
  return merged;
}

/** Reads and checks the selected packs' locales, so a misplaced file fails the build before anything loads. */
export function packLocales(srcDir: string, names: readonly string[], roots: readonly string[] = DEFAULT_PACK_ROOTS): PackLocales {
  const src = path.resolve(srcDir);
  const web = path.dirname(src);
  const homes = packFolders(web, roots);
  const shown = (file: string) => path.relative(web, file).split(path.sep).join('/');
  const base = path.join(src, 'locales');
  const baseNamespaces = new Set(['translation', ...folders(base)]);
  const sites = new Set([...fs.readFileSync(path.join(src, COPY_SITES), 'utf8').matchAll(SITE)].map((m) => m[1]));

  const owner = new Map<string, string>();
  const result: PackLocales = {
    namespaces: new Map(),
    fragments: new Map(),
    rewords: new Set(),
    copy: Object.fromEntries([...sites].map((site) => [site, []])),
    dirs: [],
  };

  for (const pack of names) {
    const home = homes.get(pack);
    if (home === undefined) continue;
    const dir = path.join(home, 'locales');
    if (!fs.existsSync(dir)) continue;
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      if (entry.isDirectory() || entry.name === 'copy.json' || hidden(entry.name)) continue;
      throw new Error(`[packs] ${shown(path.join(dir, entry.name))}: a pack's locales/ holds namespace folders, +fragments, =rewordings and copy.json`);
    }
    const owned = new Set<string>();
    for (const ns of folders(dir)) {
      const files = jsonFiles(path.join(dir, ns));
      if (ns.startsWith('+') || ns.startsWith('=')) {
        const target = ns.slice(1);
        const verb = ns.startsWith('+') ? 'adds to' : 'rewords';
        if (!baseNamespaces.has(target)) {
          throw new Error(`[packs] ${shown(path.join(dir, ns))} ${verb} "${target}", which is no base namespace`);
        }
        const targetDir = target === 'translation' ? base : path.join(base, target);
        for (const file of files) {
          const into = path.join(targetDir, file);
          if (!fs.existsSync(into)) throw new Error(`[packs] ${shown(path.join(dir, ns, file))} ${verb} ${shown(into)}, which does not exist`);
          const key = vitePath(fs.realpathSync(into));
          const fragment = vitePath(path.join(dir, ns, file));
          result.fragments.set(key, [...(result.fragments.get(key) ?? []), fragment]);
          if (ns.startsWith('=')) result.rewords.add(fragment);
        }
        continue;
      }
      const prior = baseNamespaces.has(ns) ? 'base' : owner.get(ns);
      if (prior) throw new Error(`[packs] the "${ns}" namespace is claimed by ${prior} and by ${pack}`);
      owner.set(ns, pack);
      owned.add(ns);
      result.namespaces.set(ns, new Map(files.map((file) => [path.basename(file, '.json'), path.join(dir, ns, file)])));
    }
    if (owned.size) result.dirs.push(dir);

    const copyFile = path.join(dir, 'copy.json');
    if (!fs.existsSync(copyFile)) continue;
    const copy: unknown = JSON.parse(fs.readFileSync(copyFile, 'utf8'));
    if (!isTree(copy)) throw new Error(`[packs] ${shown(copyFile)} is not an object of copy sites`);
    for (const [site, list] of Object.entries(copy)) {
      if (!sites.has(site)) throw new Error(`[packs] ${shown(copyFile)} names ${site}, which src/${COPY_SITES} does not declare`);
      if (!Array.isArray(list) || list.some((ns) => typeof ns !== 'string' || !owned.has(ns))) {
        throw new Error(`[packs] ${shown(copyFile)}: ${site} lists namespaces other than ${pack}'s own`);
      }
      for (const ns of list as string[]) if (!result.copy[site].includes(ns)) result.copy[site].push(ns);
    }
  }
  return result;
}

/** `virtual:packs/locales`: each owned namespace's loaders, in the shape src/i18n.ts keeps its own. */
export function namespacesCode(namespaces: PackLocales['namespaces']): string {
  const rows = [...namespaces].map(([ns, files]) => {
    const loaders = [...files].map(([lng, file]) => `${JSON.stringify(lng)}: () => import(${JSON.stringify(file.split(path.sep).join('/'))})`);
    return `  ${JSON.stringify(ns)}: { ${loaders.join(', ')} },`;
  });
  return `export default {\n${rows.join('\n')}\n};\n`;
}

/**
 * Base's catalog with its strings reworded: each leaf a source sets must be a
 * string base's catalog holds, and no two sources may set one.
 */
export function rewordCatalog(base: { source: string; catalog: Tree }, rewords: readonly { source: string; catalog: Tree }[]): Tree {
  const owners = new Map<string, string>();
  // A string only ever replaces a string, so base's shape is the same throughout.
  const into = (target: Tree, words: Tree, source: string, at: string): void => {
    for (const [key, value] of Object.entries(words)) {
      const where = at ? `${at}.${key}` : key;
      const prior = Object.hasOwn(target, key) ? target[key] : undefined;
      if (isTree(value)) {
        if (!isTree(prior)) throw new Error(`[packs] ${source} rewords "${where}", which ${base.source} holds no group of strings at`);
        into(prior, value, source, where);
      } else if (typeof value !== 'string' || typeof prior !== 'string') {
        throw new Error(`[packs] ${source} rewords "${where}", which is no string of ${base.source}`);
      } else if (owners.has(where)) {
        throw new Error(`[packs] the string "${where}" is reworded by both ${owners.get(where)} and ${source}; give it a slot instead`);
      } else {
        owners.set(where, source);
        target[key] = value;
      }
    }
  };
  for (const { source, catalog } of rewords) into(base.catalog, catalog, source, '');
  return base.catalog;
}

/** A base catalog with the selected packs' fragments merged in and their rewordings applied, named by file in an error. */
export function mergedCatalog(
  srcDir: string,
  file: string,
  code: string,
  fragments: readonly string[],
  rewords: ReadonlySet<string> = new Set(),
): string {
  const web = path.dirname(path.resolve(srcDir));
  const shown = (f: string) => path.relative(web, f).split(path.sep).join('/');
  const read = (fragment: string) => ({ source: shown(fragment), catalog: JSON.parse(fs.readFileSync(fragment, 'utf8')) as Tree });
  const base = { source: shown(file), catalog: JSON.parse(code) as Tree };
  const words = fragments.filter((fragment) => rewords.has(fragment)).map(read);
  const reworded = { source: base.source, catalog: rewordCatalog(base, words) };
  const added = fragments.filter((fragment) => !rewords.has(fragment)).map(read);
  return JSON.stringify(mergeCatalog([reworded, ...added]));
}
