// @vitest-environment node
import { afterAll, describe, expect, it } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type { Plugin, Rollup } from 'vite';
import { mergeCatalog } from '../../../scripts/vite-plugins/packLocales';
import { packs } from '../../../scripts/vite-plugins/packs';

/**
 * A pack's copy, as the packs plugin hands it to the build: its own namespaces
 * through `virtual:packs/locales`, its keys merged into base's catalogs, and
 * nothing of it in a build that does not select it.
 */

const SRC = path.resolve(__dirname, '../..');
const MAIN = fs.realpathSync(path.join(SRC, 'locales/en-US.json'));
const FINANCE = ['customDashboard', 'dashboard', 'marketView', 'orders'];
const MOVED = ['dashboard', 'marketView', 'orders'];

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
  const out = run.call({ addWatchFile: (f: string) => watched.push(f) }, fs.readFileSync(file, 'utf8'), file);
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

  it('adds finance’s keys after base’s, and watches the fragment', () => {
    const merged = transform(plugin, MAIN);
    expect(merged?.watched).toEqual([path.join(SRC, 'packs/finance/locales/+translation/en-US.json')]);
    const keys = Object.keys(sidebarOf(merged!.code));
    expect(keys.slice(-3)).toEqual(MOVED);
    expect(keys.slice(0, -3)).toEqual(Object.keys(sidebarOf(fs.readFileSync(MAIN, 'utf8'))));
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

  it('adds only to a base namespace', () => {
    const src = tree({ 'src/packs/p/locales/+nope/en-US.json': '{}' });
    expect(() => packs(src, ['p'])).toThrow('adds to "nope", which is no base namespace');
  });

  it('lists only its own namespaces at a copy site base declares', () => {
    const own = { 'src/packs/p/locales/x/en-US.json': '{}' };
    expect(() => packs(tree({ ...own, 'src/packs/p/locales/copy.json': '{"__PACK_COPY_Y__":["x"]}' }), ['p']))
      .toThrow('names __PACK_COPY_Y__, which src/packs/slots/copySites.d.ts does not declare');
    expect(() => packs(tree({ ...own, 'src/packs/p/locales/copy.json': '{"__PACK_COPY_X__":["settings"]}' }), ['p']))
      .toThrow("__PACK_COPY_X__ lists namespaces other than p's own");
  });
});
