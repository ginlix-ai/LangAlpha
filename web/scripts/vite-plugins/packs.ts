import fs from 'node:fs';
import path from 'node:path';
import type { Plugin } from 'vite';

// A pack adds to a table the app already has by putting a file at
// `src/packs/<name>/slots/<slot>.ts(x)`. The base module that holds the table
// imports `virtual:packs/<slot>`, which this plugin answers with the selected
// packs' files for that slot, so each pack's part lands in the same chunk as the
// table it joins and a build without the pack never sees its code.

const PREFIX = 'virtual:packs/';
const RESOLVED = `\0${PREFIX}`;
const NAME = /^[a-z][a-z0-9-]*$/;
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

  return {
    name: 'la-packs',
    enforce: 'pre',
    resolveId(id) {
      return id.startsWith(PREFIX) ? `\0${id}` : null;
    },
    load(id) {
      if (!id.startsWith(RESOLVED)) return null;
      const slot = id.slice(RESOLVED.length);
      if (!NAME.test(slot)) throw new Error(`[packs] "${PREFIX}${slot}" is not a slot name`);
      const imports: { pack: string; local: string; file: string }[] = [];
      for (const pack of names) {
        const file = slotFile(path.join(root, pack), slot);
        if (file) imports.push({ pack, local: `part${imports.length}`, file: file.split(path.sep).join('/') });
      }
      const head = imports.map(({ local, file }) => `import ${local} from ${JSON.stringify(file)};`);
      const list = imports.map(({ pack, local }) => `{ pack: ${JSON.stringify(pack)}, part: ${local} }`);
      const code = [...head, `export default [${list.join(', ')}];`].join('\n');
      return `${code}\n${slot === 'shell' ? gatesCode(imports) : ''}`;
    },
  };
}
