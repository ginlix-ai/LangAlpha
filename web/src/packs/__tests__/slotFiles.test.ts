// @vitest-environment node
import { afterAll, describe, expect, it } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { declaredSlots, isPackName, packs, straySlotFiles } from '../../../scripts/vite-plugins/packs';

/**
 * A pack's slot files as the packs plugin finds them: each one fills a slot
 * base declares, its default is held to that slot's part type
 * (`slotParts.test-d.ts`), and a pack is named by the rule the server holds.
 */

const SRC = path.resolve(__dirname, '../..');
const PACKS = path.join(SRC, 'packs');
/** Base's side of the seam under src/packs/. */
const BASE_DIRS = new Set(['slots', '__tests__']);

const packsOnDisk = () =>
  fs
    .readdirSync(PACKS, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && !BASE_DIRS.has(entry.name))
    .map((entry) => entry.name);

/** Each pack's slot files, as `<pack>/<slot>`. */
function slotFilesOnDisk(): string[] {
  return packsOnDisk().flatMap((pack) => {
    const dir = path.join(PACKS, pack, 'slots');
    if (!fs.existsSync(dir)) return [];
    return fs
      .readdirSync(dir)
      .flatMap((file) => /^([a-zA-Z0-9]+)\.tsx?$/.exec(file)?.[1] ?? [])
      .map((slot) => `${pack}/${slot}`);
  });
}

describe('the packs on disk', () => {
  it('are named by the rule the server holds', () => {
    expect(packsOnDisk().filter((pack) => !isPackName(pack))).toEqual([]);
  });

  it('put nothing in slots/ but a declared slot’s file', () => {
    const declared = declaredSlots(SRC);
    expect(declared.size).toBeGreaterThan(0);
    expect(packsOnDisk().flatMap((pack) => straySlotFiles(SRC, pack, declared))).toEqual([]);
  });

  it('have every slot file held to its slot’s part type in slotParts.test-d.ts', () => {
    const table = fs.readFileSync(path.join(__dirname, 'slotParts.test-d.ts'), 'utf8');
    const rows = [...table.matchAll(/Fills<typeof import\('\.\.\/(\w+)\/slots\/(\w+)'\), typeof import\('virtual:packs\/(\w+)'\)>/g)];
    expect(rows.filter(([, , file, slot]) => file !== slot).map(([row]) => row), 'rows that hold a file to another slot').toEqual([]);
    expect(rows.map(([, pack, file]) => `${pack}/${file}`).sort(), 'one row per slot file').toEqual(slotFilesOnDisk().sort());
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

  it('takes a pack name only in lower case, with digits and underscores, and never base or runtime', () => {
    const names = ['fin_ance2', 'Finance', 'fin-ance', '_finance', '1finance', 'café', 'base', 'runtime'];
    const src = tree(Object.fromEntries(names.map((name) => [`src/packs/${name}/index.ts`, ''])));
    expect(() => packs(src, ['fin_ance2'])).not.toThrow();
    for (const name of names.slice(1)) expect(() => packs(src, [name]), name).toThrow(`VITE_PACKS names "${name}", which is not a pack name`);
  });
});
