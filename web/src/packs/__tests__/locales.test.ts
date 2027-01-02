// @vitest-environment node
import { afterAll, describe, expect, it } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { Plugin, Rollup } from 'vite';
import { mergeCatalog, mergedCatalog, packLocales, rewordCatalog, vitePath } from '../../../scripts/vite-plugins/packLocales';
import { packs } from '../../../scripts/vite-plugins/packs';

/**
 * A pack's copy, as the packs plugin hands it to the build: its own namespaces
 * through `virtual:packs/locales`, its keys merged into base's catalogs, and
 * nothing of it in a build that does not select it.
 */

const SRC = path.resolve(__dirname, '../..');
const MAIN = fs.realpathSync(path.join(SRC, 'locales/en-US.json'));
const FINANCE = ['customDashboard', 'dashboard', 'marketView', 'orders'];
const MOVED = ['dashboard', 'marketView'];

function hook(plugin: Plugin, name: 'config' | 'load' | 'transform') {
  const value = plugin[name];
  const fn = typeof value === 'function' ? value : value?.handler;
  if (!fn) throw new Error(`no ${name} hook`);
  return fn;
}

function loadLocales(plugin: Plugin): string {
  const load = hook(plugin, 'load') as (this: unknown, id: string) => string | null;
  return load.call({}, '\0virtual:packs/locales') ?? '';
}

function transform(plugin: Plugin, file: string): { code: string; watched: string[] } | null {
  const watched: string[] = [];
  const run = hook(plugin, 'transform') as (this: unknown, code: string, id: string) => Rollup.TransformResult;
  const out = run.call({ addWatchFile: (f: string) => watched.push(f) }, fs.readFileSync(file.replace(/\?.*$/, ''), 'utf8'), file);
  return out && typeof out === 'object' && typeof out.code === 'string' ? { code: out.code, watched } : null;
}

const sidebarOf = (code: string) => (JSON.parse(code) as { sidebar: Record<string, string> }).sidebar;

describe('a build with no pack', () => {
  const plugin = packs(SRC, []);

  it('loads none of finance’s namespaces', () => {
    const code = loadLocales(plugin);
    for (const ns of FINANCE) expect(code).not.toContain(JSON.stringify(ns));
    expect(code).not.toContain('import(');
  });

  it('leaves the main catalog without the keys finance adds', () => {
    expect(transform(plugin, MAIN)).toBeNull();
    const sidebar = sidebarOf(fs.readFileSync(MAIN, 'utf8'));
    for (const key of MOVED) expect(sidebar).not.toHaveProperty(key);
  });

  it('defines every copy site as an empty list', () => {
    const config = hook(plugin, 'config') as () => { define: Record<string, string> };
    const define = config().define;
    expect(Object.keys(define).length).toBeGreaterThan(0);
    expect(Object.values(define).every((list) => list === '[]')).toBe(true);
  });
});

describe('a build with finance', () => {
  const plugin = packs(SRC, ['finance']);

  it('loads finance’s namespaces from its own folder', () => {
    const code = loadLocales(plugin);
    for (const ns of FINANCE) {
      expect(code).toContain(`"${ns}": { "en-US": () => import("${SRC}/packs/finance/locales/${ns}/en-US.json")`);
    }
  });

  it('adds finance’s keys after base’s, and watches the fragments', () => {
    const merged = transform(plugin, MAIN);
    expect(merged?.watched).toEqual([
      path.join(SRC, 'packs/finance/locales/+translation/en-US.json'),
      path.join(SRC, 'packs/finance/locales/=translation/en-US.json'),
    ]);
    const keys = Object.keys(sidebarOf(merged!.code));
    expect(keys.slice(-MOVED.length)).toEqual(MOVED);
    expect(keys.slice(0, -MOVED.length)).toEqual(Object.keys(sidebarOf(fs.readFileSync(MAIN, 'utf8'))));
  });
});

describe('the strings finance rewords', () => {
  it('read finance’s way in a build with it, and base’s in one without', () => {
    const PALETTE = fs.realpathSync(path.join(SRC, 'locales/commandPalette/en-US.json'));
    const palette = (code: string) => (JSON.parse(code) as { palette: Record<string, string> }).palette;
    const finance = transform(packs(SRC, ['finance']), PALETTE);
    expect(palette(finance!.code).placeholder).toBe('Search threads, files, tickers, settings, or ask anything');
    expect(finance?.watched).toContain(path.join(SRC, 'packs/finance/locales/=commandPalette/en-US.json'));
    expect(transform(packs(SRC, []), PALETTE)).toBeNull();
    expect(palette(fs.readFileSync(PALETTE, 'utf8')).placeholder).toBe('Search threads, files, settings, or ask anything');
  });
});

describe('rewordCatalog', () => {
  const base = () => ({ source: 'base', catalog: { a: { x: '1', y: '2' }, b: '3' } });

  it('words base’s strings the pack’s way, keeping every key in its place', () => {
    const reworded = rewordCatalog(base(), [{ source: 'p', catalog: { a: { y: 'two' } } }, { source: 'q', catalog: { b: 'three' } }]);
    expect(JSON.stringify(reworded)).toBe('{"a":{"x":"1","y":"two"},"b":"three"}');
  });

  it('refuses a string base does not hold, or a group where base holds a string', () => {
    expect(() => rewordCatalog(base(), [{ source: 'p', catalog: { a: { z: 'new' } } }])).toThrow('p rewords "a.z", which is no string of base');
    expect(() => rewordCatalog(base(), [{ source: 'p', catalog: { b: { c: 'x' } } }])).toThrow('p rewords "b", which base holds no group of strings at');
    expect(() => rewordCatalog(base(), [{ source: 'p', catalog: { a: 'flat' } }])).toThrow('p rewords "a", which is no string of base');
  });

  it('refuses a string two packs reword, naming both', () => {
    expect(() => rewordCatalog(base(), [{ source: 'p', catalog: { b: 'P' } }, { source: 'q', catalog: { b: 'Q' } }]))
      .toThrow('the string "b" is reworded by both p and q; give it a slot instead');
  });
});

describe('mergeCatalog', () => {
  it('keeps base’s keys in order and adds each source’s after them', () => {
    const merged = mergeCatalog([
      { source: 'base', catalog: { a: { x: '1', y: '2' }, b: '3' } },
      { source: 'p', catalog: { a: { z: '4' }, c: '5' } },
      { source: 'q', catalog: { a: { w: '6' } } },
    ]);
    expect(JSON.stringify(merged)).toBe('{"a":{"x":"1","y":"2","z":"4","w":"6"},"b":"3","c":"5"}');
  });

  it('refuses a leaf two sources set, naming the key and both', () => {
    expect(() =>
      mergeCatalog([
        { source: 'src/locales/en-US.json', catalog: { sidebar: { chat: 'Chat' } } },
        { source: 'src/packs/p/locales/+translation/en-US.json', catalog: { sidebar: { chat: 'Talk' } } },
      ]),
    ).toThrow('the key "sidebar.chat" is in both src/locales/en-US.json and src/packs/p/locales/+translation/en-US.json');
  });

  it('refuses a leaf where another source has a group', () => {
    expect(() =>
      mergeCatalog([
        { source: 'base', catalog: { sidebar: { chat: 'Chat' } } },
        { source: 'p', catalog: { sidebar: 'Side' } },
      ]),
    ).toThrow('the key "sidebar" is in both base and p');
  });

  it('refuses a key two packs add', () => {
    expect(() =>
      mergeCatalog([
        { source: 'base', catalog: {} },
        { source: 'p', catalog: { a: { b: '1' } } },
        { source: 'q', catalog: { a: { b: '2' } } },
      ]),
    ).toThrow('the key "a.b" is in both p and q');
  });
});

describe('a pack’s locales folder', () => {
  const roots: string[] = [];
  afterAll(() => {
    for (const root of roots) fs.rmSync(root, { recursive: true, force: true });
  });

  function tree(files: Record<string, string>): string {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'packs-locales-'));
    roots.push(root);
    const all = {
      'src/locales/en-US.json': '{"a":"1"}',
      'src/locales/settings/en-US.json': '{"b":"2"}',
      'src/packs/slots/copySites.d.ts': 'declare const __PACK_COPY_X__: readonly string[];\n',
      ...files,
    };
    for (const [file, text] of Object.entries(all)) {
      fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true });
      fs.writeFileSync(path.join(root, file), text);
    }
    return path.join(root, 'src');
  }

  it('may not own a namespace base owns', () => {
    const src = tree({ 'src/packs/p/locales/settings/en-US.json': '{}' });
    expect(() => packs(src, ['p'])).toThrow('the "settings" namespace is claimed by base and by p');
  });

  it('may not own a namespace another selected pack owns', () => {
    const src = tree({ 'src/packs/p/locales/x/en-US.json': '{}', 'src/packs/q/locales/x/en-US.json': '{}' });
    expect(() => packs(src, ['p', 'q'])).toThrow('the "x" namespace is claimed by p and by q');
    expect(() => packs(src, ['q'])).not.toThrow();
  });

  it('rewords only a base namespace, and only the strings base holds', () => {
    expect(() => packs(tree({ 'src/packs/p/locales/=nope/en-US.json': '{}' }), ['p'])).toThrow('rewords "nope", which is no base namespace');
    const src = tree({
      'src/packs/p/locales/=translation/en-US.json': '{"a":"one"}',
      'src/packs/q/locales/=translation/en-US.json': '{"z":"new"}',
      'src/packs/r/locales/+translation/en-US.json': '{"a":"added"}',
    });
    const main = path.join(src, 'locales/en-US.json');
    const merge = (names: string[]) => {
      const locales = packLocales(src, names);
      const fragments = locales.fragments.get(vitePath(fs.realpathSync(main))) ?? [];
      return mergedCatalog(src, main, fs.readFileSync(main, 'utf8'), fragments, locales.rewords);
    };
    expect(merge(['p'])).toBe('{"a":"one"}');
    expect(() => merge(['q'])).toThrow('src/packs/q/locales/=translation/en-US.json rewords "z", which is no string of src/locales/en-US.json');
    expect(() => merge(['p', 'r'])).toThrow('the key "a" is in both src/locales/en-US.json and src/packs/r/locales/+translation/en-US.json');
  });

  it('adds only to a base namespace', () => {
    const src = tree({ 'src/packs/p/locales/+nope/en-US.json': '{}' });
    expect(() => packs(src, ['p'])).toThrow('adds to "nope", which is no base namespace');
  });

  it('passes over a dotfile in locales/ and in its folders', () => {
    const src = tree({
      'src/packs/p/locales/.DS_Store': '',
      'src/packs/p/locales/.hidden/en-US.json': '{}',
      'src/packs/p/locales/x/en-US.json': '{}',
      'src/packs/p/locales/x/.DS_Store': '',
      'src/packs/p/locales/x/.en-US.json.swp': '',
      'src/packs/p/locales/+translation/.DS_Store': '',
    });
    const locales = packLocales(src, ['p']);
    expect([...locales.namespaces.keys()]).toEqual(['x']);
    expect([...(locales.namespaces.get('x')?.keys() ?? [])]).toEqual(['en-US']);
    expect(locales.fragments.size).toBe(0);
  });

  it('spells a Windows path as Vite does', () => {
    expect(vitePath('C:\\web\\src\\locales\\en-US.json')).toBe('C:/web/src/locales/en-US.json');
    expect(vitePath('/web/src/locales/en-US.json')).toBe('/web/src/locales/en-US.json');
  });

  it('puts what a fragment holds in the key Vitest saves its catalog under', () => {
    const src = tree({ 'src/packs/p/locales/+settings/en-US.json': '{"c":"3"}' });
    const fragment = path.join(src, 'packs/p/locales/+settings/en-US.json');
    const catalog = vitePath(fs.realpathSync(path.join(src, 'locales/settings/en-US.json')));
    const keyPart = (id: string) => {
      const configure = packs(src, ['p']).configureVitest as (context: { defineCacheKeyGenerator: (make: KeyPart) => void }) => void;
      type KeyPart = (module: { id: string; sourceCode: string }) => unknown;
      let part: unknown;
      configure({ defineCacheKeyGenerator: (make) => { part = make({ id, sourceCode: '{"b":"2"}' }); } });
      return part;
    };
    const before = keyPart(catalog);
    fs.writeFileSync(fragment, '{"c":"4"}');
    expect([before, keyPart(catalog)]).toEqual(['{"b":"2","c":"3"}', '{"b":"2","c":"4"}']);
    // Any other module keeps the key Vitest gives it.
    expect(keyPart(path.join(src, 'locales/en-US.json'))).toBeUndefined();
  });

  it('keys each fragment by the base file in Vite’s spelling of a path, which a module id uses', () => {
    const src = tree({ 'src/packs/p/locales/+translation/en-US.json': '{"z":"added"}' });
    const locales = packLocales(src, ['p']);
    const main = vitePath(fs.realpathSync(path.join(src, 'locales/en-US.json')));
    expect([...locales.fragments.keys()]).toEqual([main]);
    for (const fragments of locales.fragments.values()) for (const fragment of fragments) expect(fragment).toBe(vitePath(fragment));
    expect(transform(packs(src, ['p']), `${main}?import`)?.code).toBe('{"a":"1","z":"added"}');
  });

  it('lists only its own namespaces at a copy site base declares', () => {
    const own = { 'src/packs/p/locales/x/en-US.json': '{}' };
    expect(() => packs(tree({ ...own, 'src/packs/p/locales/copy.json': '{"__PACK_COPY_Y__":["x"]}' }), ['p']))
      .toThrow('names __PACK_COPY_Y__, which src/packs/slots/copySites.d.ts does not declare');
    expect(() => packs(tree({ ...own, 'src/packs/p/locales/copy.json': '{"__PACK_COPY_X__":["settings"]}' }), ['p']))
      .toThrow("__PACK_COPY_X__ lists namespaces other than p's own");
  });
});
