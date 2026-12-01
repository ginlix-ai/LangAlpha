import fs from 'node:fs';
import path from 'node:path';
import type { Plugin, ViteDevServer } from 'vite';
import { mergedCatalog, namespacesCode, packLocales, type PackLocales } from './packLocales.ts';

// A pack adds to a table the app already has by putting a file at
// `src/packs/<name>/slots/<slot>.ts(x)`. The base module that holds the table
// imports `virtual:packs/<slot>`, which this plugin answers with the selected
// packs' files for that slot, so each pack's part lands in the same chunk as the
// table it joins and a build without the pack never sees its code. A pack's
// copy reaches the app the same way (packLocales.ts).

const PREFIX = 'virtual:packs/';
const RESOLVED = `\0${PREFIX}`;
/** Not a slot: the selected packs' own namespaces, generated from their locales folders. */
const LOCALES = 'locales';
const NAME = /^[a-z][a-z0-9-]*$/;
/** A slot is named like the part it fills (`settingsMeta`). */
const SLOT = /^[a-z][a-zA-Z0-9]*$/;
/** Folders under src/packs/ that hold base's side of the seam, not a pack. */
const NOT_PACKS = new Set(['slots']);

/** The packs a build carries, in order: `VITE_PACKS` as a comma list, finance when unset, none when empty. */
export function selectedPacks(value: string | undefined): string[] {
  if (value === undefined) return ['finance'];
  return value
    .split(',')
    .map((name) => name.trim())
    .filter(Boolean);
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

/** What adding or removing a file under `src/packs/` changes in a dev server already running. */
export type PackFileChange = { kind: 'slot'; slot: string } | { kind: 'locales' } | null;

/**
 * What `file` is to the selected packs: a slot file (`<pack>/slots/<slot>.ts(x)`),
 * part of their copy (a namespace folder or a catalog in it, a `+<ns>` fragment,
 * `copy.json`), or nothing the plugin reads.
 */
export function packFileChange(srcDir: string, names: readonly string[], file: string): PackFileChange {
  const parts = path.relative(path.join(path.resolve(srcDir), 'packs'), path.resolve(file)).split(path.sep);
  const [pack, area, ...rest] = parts;
  if (!names.includes(pack) || rest.length === 0 || rest.length > 2) return null;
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
export function packNamespaceDirs(srcDir: string, names: readonly string[]): string[] {
  return packLocales(srcDir, names).dirs;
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

export function packs(srcDir: string, names: readonly string[]): Plugin {
  const root = path.join(path.resolve(srcDir), 'packs');
  const seen = new Set<string>();
  for (const name of names) {
    if (!NAME.test(name) || NOT_PACKS.has(name)) throw new Error(`[packs] VITE_PACKS names "${name}", which is not a pack name`);
    if (seen.has(name)) throw new Error(`[packs] VITE_PACKS names "${name}" twice`);
    seen.add(name);
    const dir = path.join(root, name);
    if (!fs.existsSync(dir) || !fs.statSync(dir).isDirectory()) {
      throw new Error(`[packs] VITE_PACKS names "${name}", but there is no src/packs/${name}/ folder`);
    }
  }

  let locales = packLocales(srcDir, names);
  /** Each slot's files as its virtual module last listed them, for the dev server to notice one added or removed. */
  const slotListing = new Map<string, string>();
  const slotImports = (slot: string) => {
    const imports: { pack: string; local: string; file: string }[] = [];
    for (const pack of names) {
      const file = slotFile(path.join(root, pack), slot);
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
      const file = id.replace(/\?.*$/, '');
      const fragments = file.endsWith('.json') ? locales.fragments.get(file) : undefined;
      if (!fragments) return null;
      for (const fragment of fragments) this.addWatchFile(fragment);
      return { code: mergedCatalog(srcDir, file, code, fragments, locales.rewords), map: null };
    },
    // A file added or removed under a selected pack changes what the plugin
    // read at start: a slot's list of parts, or the packs' copy. A copy site's
    // list is a define, which only a restart applies. The watcher may report a
    // new file as changed, so every event compares what is on disk now with
    // what was read; an edit that changes neither is the usual hot update.
    configureServer(server) {
      server.watcher.on('all', (_event, file) => {
        const change = packFileChange(srcDir, names, file);
        if (!change) return;
        if (change.kind === 'slot') {
          const read = slotListing.get(change.slot);
          if (read !== undefined && read !== listing(slotImports(change.slot))) invalidate(server, [`${RESOLVED}${change.slot}`], []);
          return;
        }
        let next: PackLocales;
        try {
          next = packLocales(srcDir, names);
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
      const targets = mergedInto.get(file);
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
