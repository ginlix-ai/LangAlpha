// @vitest-environment node
import { afterAll, describe, expect, it } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { declaredSlots, isPackName, packFileChange, packs, straySlotFiles } from '../../../scripts/vite-plugins/packs';
import { packLocales } from '../../../scripts/vite-plugins/packLocales';
import { packFolders, REPO_PACK_ROOTS } from '../../../scripts/vite-plugins/packRoots';

/**
 * A pack's slot files as the packs plugin finds them: each one fills a slot
 * base declares, its default is held to that slot's part type
 * (`slotParts.test-d.ts`), and a pack is named by the rule the server holds.
 */

const SRC = path.resolve(__dirname, '../..');
/** Every pack in every root the repository keeps them in, and its folder. */
const FOLDERS = packFolders(path.dirname(SRC), REPO_PACK_ROOTS);

const packsOnDisk = () => [...FOLDERS.keys()];

/** Each pack's slot files, without their extension. */
function slotFilesOnDisk(): string[] {
  return [...FOLDERS.values()].flatMap((home) => {
    const dir = path.join(home, 'slots');
    if (!fs.existsSync(dir)) return [];
    return fs
      .readdirSync(dir)
      .flatMap((file) => /^([a-zA-Z0-9]+)\.tsx?$/.exec(file)?.[1] ?? [])
      .map((slot) => path.join(dir, slot));
  });
}

describe('the packs on disk', () => {
  it('are named by the rule the server holds', () => {
    expect(packsOnDisk().filter((pack) => !isPackName(pack))).toEqual([]);
  });

  it('put nothing in slots/ but a declared slot’s file', () => {
    const declared = declaredSlots(SRC);
    expect(declared.size).toBeGreaterThan(0);
    expect(packsOnDisk().flatMap((pack) => straySlotFiles(SRC, pack, declared, REPO_PACK_ROOTS))).toEqual([]);
  });

  it('have every slot file held to its slot’s part type in slotParts.test-d.ts', () => {
    const table = fs.readFileSync(path.join(__dirname, 'slotParts.test-d.ts'), 'utf8');
    const rows = [...table.matchAll(/Fills<typeof import\('([^']+)\/slots\/(\w+)'\), typeof import\('virtual:packs\/(\w+)'\)>/g)];
    expect(rows.filter(([, , file, slot]) => file !== slot).map(([row]) => row), 'rows that hold a file to another slot').toEqual([]);
    const held = rows.map(([, home, file]) => path.resolve(__dirname, home, 'slots', file));
    expect(held.sort(), 'one row per slot file').toEqual(slotFilesOnDisk().sort());
  });

  it('import types alone in a refusals file, which loads under api/errors.ts', () => {
    const valueImports = slotFilesOnDisk()
      .filter((file) => path.basename(file) === 'refusals')
      .flatMap((file) => {
        const source = fs.readFileSync(fs.existsSync(`${file}.ts`) ? `${file}.ts` : `${file}.tsx`, 'utf8');
        return [...source.matchAll(/^\s*(?:import|export)\b(?!\s+type\b)[^;]*?\bfrom\s+['"][^'"]+['"]|^\s*import\s+['"][^'"]+['"]/gm)]
          .map(([line]) => `${path.relative(SRC, file)}: ${line.trim()}`);
      });
    expect(valueImports).toEqual([]);
  });
});

describe('the packs plugin', () => {
  const roots: string[] = [];
  afterAll(() => {
    for (const root of roots) fs.rmSync(root, { recursive: true, force: true });
  });

  function tree(files: Record<string, string>): string {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'packs-slots-'));
    roots.push(root);
    const all = {
      'src/locales/en-US.json': '{}',
      'src/packs/slots/copySites.d.ts': '',
      'src/packs/slots/chat.virtual.d.ts': "declare module 'virtual:packs/chat' {}\ndeclare module 'virtual:packs/chatTools' {}\n",
      'src/packs/slots/locales.virtual.d.ts': "declare module 'virtual:packs/locales' {}\n",
      ...files,
    };
    for (const [file, text] of Object.entries(all)) {
      fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true });
      fs.writeFileSync(path.join(root, file), text);
    }
    return path.join(root, 'src');
  }

  it('reads the declared slots from the virtual module declarations, locales aside', () => {
    expect([...declaredSlots(tree({}))].sort()).toEqual(['chat', 'chatTools']);
  });

  it('refuses to start with a slot file that fills no declared slot', () => {
    const src = tree({
      'src/packs/p/slots/chatTools.ts': 'export default {};',
      'src/packs/p/slots/chatTool.ts': 'export default {};',
      'src/packs/p/slots/locales.ts': 'export default {};',
      'src/packs/p/slots/notes.md': '',
    });
    expect(() => packs(src, ['p'])).toThrow(
      'src/packs/p/slots/chatTool.ts, src/packs/p/slots/locales.ts, src/packs/p/slots/notes.md fill no slot',
    );
  });

  it('passes over a test and a dotfile beside the slot files', () => {
    const src = tree({
      'src/packs/p/slots/chat.ts': 'export default {};',
      'src/packs/p/slots/chat.test.ts': '',
      'src/packs/p/slots/__tests__/chat.test.ts': '',
      'src/packs/p/slots/.DS_Store': '',
    });
    expect(() => packs(src, ['p'])).not.toThrow();
  });

  it('takes a pack name only in lower case, with digits and underscores, and never base, runtime, general or all', () => {
    const names = ['fin_ance2', 'Finance', 'fin-ance', '_finance', '1finance', 'café', 'base', 'runtime', 'general', 'all'];
    const src = tree(Object.fromEntries(names.map((name) => [`src/packs/${name}/index.ts`, ''])));
    expect(() => packs(src, ['fin_ance2'])).not.toThrow();
    for (const name of names.slice(1)) expect(() => packs(src, [name]), name).toThrow(`VITE_PACKS names "${name}", which is not a pack name`);
  });

  describe('with more than one pack root', () => {
    const ROOTS = ['src/packs', 'extra'];
    const FILES = {
      'src/packs/p/slots/chat.ts': 'export default {};',
      'extra/q/slots/chat.ts': 'export default {};',
      'extra/q/locales/x/en-US.json': '{}',
    };
    const run = (plugin: ReturnType<typeof packs>, name: 'load' | 'transform', ...args: string[]) => {
      const value = plugin[name];
      const fn = (typeof value === 'function' ? value : value?.handler) as unknown as (this: unknown, ...a: string[]) => unknown;
      return fn.call({ addWatchFile: () => {} }, ...args);
    };

    it('finds a pack in any root it is given, and in no other', () => {
      const src = tree(FILES);
      expect(() => packs(src, ['q'])).toThrow('VITE_PACKS names "q", but there is no src/packs/q/ folder');
      const code = run(packs(src, ['p', 'q'], ROOTS), 'load', '\0virtual:packs/chat') as string;
      const root = path.dirname(src);
      expect(code).toContain(`{ pack: "p", part: part0 }, { pack: "q", part: part1 }`);
      expect(code).toContain(JSON.stringify(path.join(root, 'extra/q/slots/chat.ts').split(path.sep).join('/')));
    });

    it('refuses a name two roots hold, naming both folders', () => {
      const src = tree({ ...FILES, 'extra/p/slots/chat.ts': 'export default {};' });
      expect(() => packs(src, ['q'], ROOTS)).toThrow('a pack named "p" is in both src/packs/p/ and extra/p/; keep one');
    });

    it('refuses a root that is no folder', () => {
      expect(() => packs(tree(FILES), [], ['src/packs', 'nope'])).toThrow('VITE_PACK_ROOTS names "nope", which is no folder');
    });

    it('reads the copy, the stray slot files and the dev server’s file events of a pack in another root', () => {
      const src = tree({ ...FILES, 'extra/q/slots/chatTool.ts': '' });
      const root = path.dirname(src);
      expect([...packLocales(src, ['q'], ROOTS).namespaces.keys()]).toEqual(['x']);
      expect(straySlotFiles(src, 'q', declaredSlots(src), ROOTS)).toEqual(['extra/q/slots/chatTool.ts']);
      const slot = path.join(root, 'extra/q/slots/chat.ts');
      expect(packFileChange(src, ['q'], slot, ROOTS)).toEqual({ kind: 'slot', slot: 'chat' });
      expect(packFileChange(src, ['q'], path.join(root, 'extra/q/locales/x/en-US.json'), ROOTS)).toEqual({ kind: 'locales' });
      expect(packFileChange(src, ['q'], slot)).toBeNull();
      expect(packFileChange(src, ['p'], slot, ROOTS)).toBeNull();
    });

    it('points Tailwind at a selected pack outside src/, and leaves the stylesheet alone otherwise', () => {
      const src = tree(FILES);
      const css = path.join(src, 'index.css');
      expect(run(packs(src, ['p'], ROOTS), 'transform', '@source "./**";', css)).toBeNull();
      const out = run(packs(src, ['p', 'q'], ROOTS), 'transform', '@source "./**";', `${css}?direct`) as { code: string };
      expect(out.code.startsWith('@source "./**";\n')).toBe(true);
      expect(out.code).toContain("@source '../extra/q/**/*.{js,ts,jsx,tsx}';");
      expect(out.code).toContain("@source not '../extra/q/**/__tests__/**';");
      expect(out.code).not.toContain('src/packs/p');
    });
  });
});
