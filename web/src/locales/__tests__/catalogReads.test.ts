// @vitest-environment node
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { describe, expect, it } from 'vitest';

// Run in a process of its own: the script imports Vite, whose bundler reads
// browser globals this suite's node environment refuses.
const SCRIPT = pathToFileURL(resolve(import.meta.dirname, '../../../scripts/catalog-reads.mjs')).href;

/**
 * A build's output as the guard reads it: an index.html naming the entry and
 * the catalog, and the chunks, each name ending in a hash `hash` long.
 * Dialog (excepted) and Page (a lazy page) both load `shared`.
 */
function build(chunks: Record<string, string>, hash = 8, topLevel: Record<string, string> = {}): string {
  const h = (name: string) => `${name}-${'H'.repeat(hash)}.js`;
  const out = mkdtempSync(join(tmpdir(), 'catalog-reads-'));
  mkdirSync(join(out, 'assets'));
  const catalog = { ...topLevel, chat: { first: 'F', own: 'O', shared: 'S', lazy: 'L', memo: 'M' } };
  const files: Record<string, string> = {
    [h('en-US')]: `export default ${JSON.stringify(catalog)}`,
    [h('index')]: `t('chat.first');import('./${h('Dialog')}');import('./${h('Page')}')`,
    [h('Page')]: `import{y,m}from'./${h('shared')}';export const P=()=>y()+m`,
    [h('shared')]: [
      "function a(){return t('chat.shared')}",
      "function b(){return t('chat.lazy')}",
      // A lazy page's component, wrapped as React wraps one: a call that runs
      // as the chunk loads, around a body that runs only when Page draws it.
      "const M=memo(()=>t('chat.memo'))",
      'export{a as x,b as y,M as m}',
    ].join(';'),
    [h('Dialog')]: `import{x}from'./${h('shared')}';export const D=()=>t('chat.own')+x()`,
  };
  for (const [name, code] of Object.entries({ ...files, ...chunks })) writeFileSync(join(out, 'assets', name), code);
  writeFileSync(
    join(out, 'index.html'),
    `<script>var u={"en-US":"/assets/${h('en-US')}"}</script><script type="module" src="/assets/${h('index')}"></script>`,
  );
  return out;
}

/** The stray keys with Dialog excepted, its import loading no namespace. */
function stray(out: string, shared: string[] = [], backlog: string[] = []): string[] {
  const exceptions = {
    chunks: { Dialog: 'imported with no namespace list' },
    keys: {},
    shared: { why: 'test', keys: shared },
    backlog: { why: 'test', keys: backlog },
  };
  const run = `const { strayMainKeys } = await import(${JSON.stringify(SCRIPT)});
    const { stray } = await strayMainKeys(process.argv[1], JSON.parse(process.argv[2]));
    console.log(JSON.stringify(stray.map((s) => s.key).sort()));`;
  return JSON.parse(
    execFileSync(process.execPath, ['--input-type=module', '-e', run, out, JSON.stringify(exceptions)], { encoding: 'utf8' }),
  );
}

describe('the main catalog guard', () => {
  it("excuses what an excepted chunk reads itself, and no unlisted read of a chunk it loads", () => {
    // chat.memo is the case reachability over the code got wrong: the memo
    // call runs on load, yet only Page draws what it wraps.
    expect(stray(build({}))).toEqual(['chat.lazy', 'chat.memo', 'chat.shared']);
  });

  it('excuses a listed key a chunk the excepted chunk loads reads', () => {
    expect(stray(build({}), ['chat.shared'], ['chat.lazy', 'chat.memo'])).toEqual([]);
  });

  it('flags a listed key once no excepted chunk loads its reader', () => {
    const out = build({ [`Dialog-${'H'.repeat(8)}.js`]: "export const D=()=>t('chat.own')" });
    expect(stray(out, ['chat.shared'])).toEqual(['chat.lazy', 'chat.memo', 'chat.shared']);
  });

  it('reads a top-level key in a chunk that reads nothing else', () => {
    // The entry loads a chunk that reads only `title`, which names no section.
    const out = build({
      [`index-${'H'.repeat(8)}.js`]: `import'./Title-${'H'.repeat(8)}.js';t('chat.first')`,
      [`Title-${'H'.repeat(8)}.js`]: "export const T=()=>t('title')",
    }, 8, { title: 'T' });
    expect(stray(out, ['chat.shared'], ['chat.lazy', 'chat.memo'])).not.toContain('title');
  });

  it('names chunks by a hash of any length', () => {
    expect(stray(build({}, 10), ['chat.shared'], ['chat.lazy', 'chat.memo'])).toEqual([]);
  });
});
