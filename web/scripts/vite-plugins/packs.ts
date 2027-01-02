import fs from 'node:fs';
import path from 'node:path';
import type { Plugin, ViteDevServer } from 'vite';
import type {} from 'vitest/config'; // gives Plugin its `configureVitest`
import { mergedCatalog, namespacesCode, packLocales, vitePath, type PackLocales } from './packLocales.ts';
import { DEFAULT_PACK_ROOTS, packFolders, shownPath } from './packRoots.ts';

// A pack adds to a table the app already has by putting a file at
// `<root>/<name>/slots/<slot>.ts(x)`, where a root is one of `VITE_PACK_ROOTS`
// (packRoots.ts; src/packs when unset). The base module that holds the table
// imports `virtual:packs/<slot>`, which this plugin answers with the selected
// packs' files for that slot, so each pack's part lands in the same chunk as the
// table it joins and a build without the pack never sees its code. A pack's
// copy reaches the app the same way (packLocales.ts).

const PREFIX = 'virtual:packs/';
const RESOLVED = `\0${PREFIX}`;
/** Not a slot: the selected packs' own namespaces, generated from their locales folders. */
const LOCALES = 'locales';
/**
 * The server loads a pack by the same rule (`src/packs/__init__.py`), so a
 * name runs on both sides or on neither. `base` is the owner merge errors give
 * the app's own entries, `runtime` names the server's own part of the agent,
 * and `general` and `all` name the bot profiles that are not one pack's.
 */
const NAME = /^[a-z][a-z0-9_]*$/;
const RESERVED = new Set(['base', 'runtime', 'general', 'all']);
/** A slot is named like the part it fills (`settingsMeta`). */
const SLOT = /^[a-z][a-zA-Z0-9]*$/;
/** A folder under src/packs/ that holds base's side of the seam, not a pack. */
const NOT_PACKS = new Set(['slots']);
const DECLARED = /declare module ['"]virtual:packs\/([^'"]+)['"]/g;

/** The packs a build carries, in order: `VITE_PACKS` as a comma list, finance when unset, none when empty. */
export function selectedPacks(value: string | undefined): string[] {
  if (value === undefined) return ['finance'];
  return value
    .split(',')
    .map((name) => name.trim())
    .filter(Boolean);
}

/** Whether `name` can name a pack, by the rule the server holds too. */
export function isPackName(name: string): boolean {
  return NAME.test(name) && !RESERVED.has(name) && !NOT_PACKS.has(name);
}

/** The slots base declares: every `virtual:packs/<slot>` module in `src/packs/slots/*.virtual.d.ts`. */
export function declaredSlots(srcDir: string): Set<string> {
  const dir = path.join(path.resolve(srcDir), 'packs', 'slots');
  const slots = new Set<string>();
  for (const file of fs.readdirSync(dir).filter((name) => name.endsWith('.virtual.d.ts'))) {
    for (const match of fs.readFileSync(path.join(dir, file), 'utf8').matchAll(DECLARED)) slots.add(match[1]);
  }
  slots.delete(LOCALES);
  return slots;
}

/** The folder each of `names` sits in under `roots`; a name on no root is left out. */
export function selectedFolders(srcDir: string, names: readonly string[], roots: readonly string[] = DEFAULT_PACK_ROOTS): Map<string, string> {
  const found = packFolders(path.dirname(path.resolve(srcDir)), roots);
  return new Map(names.flatMap((name) => (found.has(name) ? [[name, found.get(name)!] as const] : [])));
}

/**
 * The files in a pack's `slots/` that fill no declared slot. Only a declared
 * slot's file is ever imported, so a misspelled one would otherwise be left
 * out without a word. A test beside them is not a slot file.
 */
export function straySlotFiles(
  srcDir: string,
  pack: string,
  declared: ReadonlySet<string>,
  roots: readonly string[] = DEFAULT_PACK_ROOTS,
): string[] {
  const home = selectedFolders(srcDir, [pack], roots).get(pack);
  if (home === undefined) return [];
  const dir = path.join(home, 'slots');
  if (!fs.existsSync(dir)) return [];
  return fs
    .readdirSync(dir, { withFileTypes: true })
    .filter((entry) => !entry.name.startsWith('.') && entry.name !== '__tests__' && !/\.test\.tsx?$/.test(entry.name))
    .filter((entry) => {
      const slot = entry.isFile() ? /^(.+)\.tsx?$/.exec(entry.name)?.[1] : undefined;
      return !(slot && declared.has(slot));
    })
    .map((entry) => `${shownPath(path.dirname(path.resolve(srcDir)), dir)}/${entry.name}`)
    .sort();
}

function strayError(stray: readonly string[]): string {
  return `[packs] ${stray.join(', ')} fill${stray.length === 1 ? 's' : ''} no slot: a pack's slots/ holds <slot>.ts(x) for a slot src/packs/slots/*.virtual.d.ts declares`;
}

function slotFile(packDir: string, slot: string): string | null {
  const found = ['.ts', '.tsx']
    .map((ext) => path.join(packDir, 'slots', slot + ext))
    .filter((file) => fs.existsSync(file));
  if (found.length > 1) throw new Error(`[packs] ${found.join(' and ')} both define the "${slot}" slot; keep one`);
  return found[0] ?? null;
}

/**
 * The shell slot also exports `usePackGates`: each pack's `useGates` called
 * once, in a fixed order, so hooks run the same way on every render.
 */
function gatesCode(imports: { pack: string; local: string }[]): string {
  if (!imports.length) return 'const NONE = {};\nexport function usePackGates() {\n  return NONE;\n}\n';
  const lines = ["import { useMemo } from 'react';", 'const none = () => undefined;'];
  imports.forEach(({ local }, i) => lines.push(`const useGates${i} = ${local}.useGates ?? none;`));
  lines.push('export function usePackGates() {');
  imports.forEach((_, i) => lines.push(`  const gates${i} = useGates${i}();`));
  const fields = imports.map(({ pack }, i) => `${JSON.stringify(pack)}: gates${i}`).join(', ');
  const deps = imports.map((_, i) => `gates${i}`).join(', ');
  lines.push(`  return useMemo(() => ({ ${fields} }), [${deps}]);`, '}');
  return `${lines.join('\n')}\n`;
}

/** The build-time constants: the packs themselves (`__PACKS__`) and each copy site's namespaces. */
function definesOf(names: readonly string[], locales: PackLocales): Record<string, string> {
  return {
    __PACKS__: JSON.stringify(names),
    ...Object.fromEntries(Object.entries(locales.copy).map(([site, list]) => [site, JSON.stringify(list)])),
  };
}

/** What adding or removing a file under a pack root changes in a dev server already running. */
export type PackFileChange = { kind: 'slot'; slot: string } | { kind: 'locales' } | null;

/** The file base declares its copy sites in, which the defines are read from. */
const COPY_SITES = ['slots', 'copySites.d.ts'];

/**
 * What `file` is to the selected packs: a slot file (`<pack>/slots/<slot>.ts(x)`),
 * part of their copy (a namespace folder or a catalog in it, a `+<ns>` fragment,
 * `copy.json`, or base's list of copy sites), or nothing the plugin reads.
 */
export function packFileChange(
  srcDir: string,
  names: readonly string[],
  file: string,
  roots: readonly string[] = DEFAULT_PACK_ROOTS,
): PackFileChange {
  const full = path.resolve(file);
  if (path.relative(path.join(path.resolve(srcDir), 'packs'), full).split(path.sep).join('/') === COPY_SITES.join('/')) {
    return { kind: 'locales' };
  }
  const inside = [...selectedFolders(srcDir, names, roots).values()]
    .map((home) => path.relative(home, full).split(path.sep))
    .find((parts) => parts[0] !== '..' && !path.isAbsolute(parts.join(path.sep)));
  if (!inside) return null;
  const [area, ...rest] = inside;
  if (rest.length === 0 || rest.length > 2) return null;
  if (area === 'slots') {
    const slot = rest.length === 1 ? /^(.+)\.tsx?$/.exec(rest[0])?.[1] : undefined;
    return slot && SLOT.test(slot) ? { kind: 'slot', slot } : null;
  }
  if (area !== 'locales') return null;
  if (rest.length === 1) return rest[0] === 'copy.json' || !rest[0].includes('.') ? { kind: 'locales' } : null;
  return rest[1].endsWith('.json') ? { kind: 'locales' } : null;
}

function invalidate(server: ViteDevServer, ids: readonly string[], files: readonly string[]): void {
  for (const environment of Object.values(server.environments)) {
    const graph = environment.moduleGraph;
    for (const id of ids) {
      const mod = graph.getModuleById(id);
      if (mod) graph.invalidateModule(mod);
    }
    for (const file of files) for (const mod of graph.getModulesByFile(file) ?? []) graph.invalidateModule(mod);
  }
  server.ws.send({ type: 'full-reload' });
}

/** The folders holding the namespaces the selected packs own, for the copy-namespace check. */
export function packNamespaceDirs(srcDir: string, names: readonly string[], roots: readonly string[] = DEFAULT_PACK_ROOTS): string[] {
  return packLocales(srcDir, names, roots).dirs;
}

const listing = (imports: readonly { file: string }[]) => imports.map(({ file }) => file).join('\n');

/** The files the selected packs' copy is read from, to tell a file added or removed from an edit. */
function localesListing(locales: PackLocales): string {
  return JSON.stringify([[...locales.namespaces].map(([ns, files]) => [ns, [...files]]), [...locales.fragments]]);
}

function fragmentTargets(locales: PackLocales): Map<string, string[]> {
  const targets = new Map<string, string[]>();
  for (const [target, fragments] of locales.fragments) {
    for (const fragment of fragments) targets.set(fragment, [...(targets.get(fragment) ?? []), target]);
  }
  return targets;
}

/**
 * Tailwind lines for the selected packs outside src/, which the stylesheet's
 * own `@source` lines (src/index.css) do not reach, written as that file
 * excludes base's tests, previews and intro scenes.
 */
export function packSourceLines(srcDir: string, folders: ReadonlyMap<string, string>): string {
  const src = path.resolve(srcDir);
  const lines: string[] = [];
  for (const home of folders.values()) {
    const rel = path.relative(src, home).split(path.sep).join('/');
    if (!rel.startsWith('../')) continue;
    lines.push(
      `@source '${rel}/**/*.{js,ts,jsx,tsx}';`,
      `@source not '${rel}/**/__tests__/**';`,
      `@source not '${rel}/**/*.test.{js,ts,jsx,tsx}';`,
      `@source not '${rel}/**/__preview__/**';`,
      `@source not '${rel}/introScenes/**';`,
    );
  }
  return lines.length ? `\n/* The selected packs kept outside src/ (scripts/vite-plugins/packs.ts). */\n${lines.join('\n')}\n` : '';
}

/** The stylesheet whose `@source` lines say where Tailwind looks for classes. */
const STYLESHEET = 'index.css';

export function packs(srcDir: string, names: readonly string[], roots: readonly string[] = DEFAULT_PACK_ROOTS): Plugin {
  const seen = new Set<string>();
  const folders = selectedFolders(srcDir, names, roots);
  for (const name of names) {
    if (!isPackName(name)) {
      throw new Error(`[packs] VITE_PACKS names "${name}", which is not a pack name: lower-case letters, digits and underscores, starting with a letter, and not "base", "runtime", "general" or "all"`);
    }
    if (seen.has(name)) throw new Error(`[packs] VITE_PACKS names "${name}" twice`);
    seen.add(name);
    if (!folders.has(name)) {
      const where = roots.length === 1 ? `${roots[0].replace(/\/+$/, '')}/${name}/ folder` : `${name}/ folder in ${roots.join(', ') || 'no pack root'}`;
      throw new Error(`[packs] VITE_PACKS names "${name}", but there is no ${where}`);
    }
  }
  const strays = (declared: ReadonlySet<string>) => names.flatMap((name) => straySlotFiles(srcDir, name, declared, roots));
  const stray = strays(declaredSlots(srcDir));
  if (stray.length) throw new Error(strayError(stray));

  let locales = packLocales(srcDir, names, roots);
  const stylesheet = vitePath(path.join(path.resolve(srcDir), STYLESHEET));
  const sources = packSourceLines(srcDir, folders);
  /** Each slot's files as its virtual module last listed them, for the dev server to notice one added or removed. */
  const slotListing = new Map<string, string>();
  const slotImports = (slot: string) => {
    const imports: { pack: string; local: string; file: string }[] = [];
    for (const pack of names) {
      const file = slotFile(folders.get(pack)!, slot);
      if (file) imports.push({ pack, local: `part${imports.length}`, file: file.split(path.sep).join('/') });
    }
    return imports;
  };
  /** Each fragment and the base files it merges into, so editing one reloads them. */
  let mergedInto = fragmentTargets(locales);

  return {
    name: 'la-packs',
    enforce: 'pre',
    config() {
      return { define: definesOf(names, locales) };
    },
    resolveId(id) {
      return id.startsWith(PREFIX) ? `\0${id}` : null;
    },
    transform(code, id) {
      const file = vitePath(id.replace(/\?.*$/, ''));
      if (sources && file === stylesheet) return { code: code + sources, map: null };
      const fragments = file.endsWith('.json') ? locales.fragments.get(file) : undefined;
      if (!fragments) return null;
      for (const fragment of fragments) this.addWatchFile(fragment);
      return { code: mergedCatalog(srcDir, file, code, fragments, locales.rewords), map: null };
    },
    // Vitest keeps each transformed module on disk, under a key made of the
    // module's own text. A catalog here also holds its fragments', so without
    // them in the key a changed fragment reads as the copy saved before it.
    configureVitest({ defineCacheKeyGenerator }) {
      defineCacheKeyGenerator(({ id, sourceCode }) => {
        const file = vitePath(id.replace(/\?.*$/, ''));
        const fragments = locales.fragments.get(file);
        return fragments && mergedCatalog(srcDir, file, sourceCode, fragments, locales.rewords);
      });
    },
    // A file added or removed under a selected pack changes what the plugin
    // read at start: a slot's list of parts, or the packs' copy. A copy site's
    // list is a define, which only a restart applies, and so is a site base
    // declares. The watcher may report a new file as changed, so every event
    // compares what is on disk now with what was read; an edit that changes
    // neither is the usual hot update. A stray slot file stops the next start,
    // so the running server only says so.
    configureServer(server) {
      server.watcher.on('all', (event, file) => {
        const change = packFileChange(srcDir, names, file, roots);
        if (event === 'add' && path.basename(path.dirname(file)) === 'slots') {
          const stray = strays(declaredSlots(srcDir));
          if (stray.length) server.config.logger.error(strayError(stray));
        }
        if (!change) return;
        if (change.kind === 'slot') {
          const read = slotListing.get(change.slot);
          if (read !== undefined && read !== listing(slotImports(change.slot))) invalidate(server, [`${RESOLVED}${change.slot}`], []);
          return;
        }
        let next: PackLocales;
        try {
          next = packLocales(srcDir, names, roots);
        } catch (error) {
          server.config.logger.error(String(error instanceof Error ? error.message : error));
          return;
        }
        if (JSON.stringify(definesOf(names, next)) !== JSON.stringify(definesOf(names, locales))) {
          void server.restart();
          return;
        }
        if (localesListing(next) === localesListing(locales)) return;
        const targets = new Set([...locales.fragments.keys(), ...next.fragments.keys()]);
        locales = next;
        mergedInto = fragmentTargets(next);
        invalidate(server, [`${RESOLVED}${LOCALES}`], [...targets]);
      });
    },
    // The dev server records no import for a JSON module, so a fragment's edit
    // reaches the catalog it merges into only through here.
    hotUpdate({ file, modules }) {
      const targets = mergedInto.get(vitePath(file));
      if (!targets) return;
      const graph = this.environment.moduleGraph;
      return [...modules, ...targets.flatMap((target) => [...(graph.getModulesByFile(target) ?? [])])];
    },
    load(id) {
      if (!id.startsWith(RESOLVED)) return null;
      const slot = id.slice(RESOLVED.length);
      if (slot === LOCALES) return namespacesCode(locales.namespaces);
      if (!SLOT.test(slot)) throw new Error(`[packs] "${PREFIX}${slot}" is not a slot name`);
      const imports = slotImports(slot);
      slotListing.set(slot, listing(imports));
      const head = imports.map(({ local, file }) => `import ${local} from ${JSON.stringify(file)};`);
      const list = imports.map(({ pack, local }) => `{ pack: ${JSON.stringify(pack)}, part: ${local} }`);
      const code = [...head, `export default [${list.join(', ')}];`].join('\n');
      return `${code}\n${slot === 'shell' ? gatesCode(imports) : ''}`;
    },
  };
}
