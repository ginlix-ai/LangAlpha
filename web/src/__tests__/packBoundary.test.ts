// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import path from 'node:path';
import { NOT_PACKS, REPO_PACK_ROOTS } from '../../scripts/vite-plugins/packRoots';

const WEB = path.resolve(__dirname, '../..');
/** The pack roots, relative to web/, each with a trailing slash. */
const ROOTS = REPO_PACK_ROOTS.map((root) => `${root.replace(/\/+$/, '')}/`);

/**
 * A pack is one product area among several the same app can carry, so shared
 * code never imports one and no pack imports another: a build without a pack
 * must not need to cut it out of other files. A pack reaches a shared table
 * through its slots (`<root>/<name>/slots/`) instead.
 *
 * Every folder under a pack root (`src/packs/`, and the others in
 * scripts/vite-plugins/packRoots.ts) is a pack except base's side of the seam
 * (`slots`, `__tests__`) and the loose files there. Finance also owns the
 * folders and files listed below, which predate its pack folder; a finance file
 * found outside them is claimed by adding it to one of the lists, which
 * scripts/check-pack-boundary.mjs reads too.
 */
const FINANCE_DIRS = [
  'chartRender',
  'components/chart',
  'components/orders',
  'components/trading',
  'lib/bars',
  'lib/dashboards',
  'lib/quotes',
  'pages/Dashboard',
  'pages/Detail',
  'pages/MarketView',
  'pages/Orders',
];

/** Single files, without their extension. */
const FINANCE_FILES = [
  'api/tradingPermission',
  'components/SymbolSearch',
  'components/TickerLogo',
  'components/charts/Sparkline',
  'hooks/useConnectedBrokerage',
  'hooks/useOrders',
  'hooks/useOrdersVisible',
  'hooks/useSymbolSearch',
  'hooks/useTradingPermission',
  'hooks/useTradingPermissionChoice',
  'lib/holdingCurrency',
  'lib/indices',
  'lib/marketUtils',
  'lib/priceMove',
  'lib/recentTickers',
  'lib/sparkline',
  'lib/tickerLogo',
  'lib/tradingPermission',
  'pages/Settings/panels/InvestingProfilePanel',
  'pages/Settings/panels/TradingPermissionSection',
];

const SOURCE = /\.(ts|tsx|js|jsx)$/;
const TEST_CODE = /(^|\/)(__tests__|__preview__|test)\/|\.test\.(ts|tsx)$|\.test-d\.ts$/;

/** Every file under `dir`, relative to web/ with forward slashes. */
function filesUnder(dir: string, out: string[] = []): string[] {
  if (!existsSync(dir)) return out;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) filesUnder(full, out);
    else out.push(path.relative(WEB, full).split(path.sep).join('/'));
  }
  return out;
}
/** `src`, and every pack root outside it. */
const FILES = [
  ...filesUnder(path.join(WEB, 'src')),
  ...ROOTS.filter((root) => !root.startsWith('src/')).flatMap((root) => filesUnder(path.join(WEB, root))),
];

const bare = (file: string) => file.replace(/\.(ts|tsx|js|jsx)$/, '').replace(/\/index$/, '');

/** The pack a path relative to web/ belongs to, or null for base's. */
function ownerOf(file: string): string | null {
  for (const root of ROOTS) {
    if (!file.startsWith(root)) continue;
    const pack = /^([^/]+)\//.exec(file.slice(root.length))?.[1];
    if (pack && !NOT_PACKS.has(pack)) return pack;
  }
  if (!file.startsWith('src/')) return null;
  const module = bare(file.slice(4));
  const finance = FINANCE_DIRS.some((dir) => module === dir || module.startsWith(`${dir}/`)) || FINANCE_FILES.includes(module);
  return finance ? 'finance' : null;
}

/** A specifier or pattern as a path relative to web/, or null for a package or URL. */
function resolve(spec: string, fromFile: string): string | null {
  if (spec.startsWith('@/')) return `src/${spec.slice(2)}`;
  if (spec.startsWith('/')) return spec.slice(1);
  if (spec.startsWith('./') || spec.startsWith('../')) {
    const joined = path.posix.join(path.posix.dirname(fromFile), spec);
    return spec.endsWith('/') && !joined.endsWith('/') ? `${joined}/` : joined;
  }
  return null;
}

/** A Vite glob pattern as a test of a path relative to `src`. */
function globTest(pattern: string): RegExp {
  let out = '';
  for (let i = 0; i < pattern.length; i += 1) {
    const c = pattern[i];
    if (pattern.startsWith('**/', i)) {
      out += '(?:.*/)?';
      i += 2;
    } else if (pattern.startsWith('**', i)) {
      out += '.*';
      i += 1;
    } else if (c === '*') out += '[^/]*';
    else if (c === '?') out += '[^/]';
    else if (c === '{') out += '(?:';
    else if (c === '}') out += ')';
    else if (c === ',') out += '|';
    else out += c.replace(/[.+^$()|[\]\\]/g, '\\$&');
  }
  return new RegExp(`^${out}$`);
}

// Static imports and re-exports, side-effect imports, and `import()` of a string.
const SPECIFIER = /\bfrom\s*['"]([^'"]+)['"]|\bimport\s*\(\s*['"]([^'"]+)['"]|^\s*import\s*['"]([^'"]+)['"]/gm;
// `import()` of a template string: what it can load is whatever its static part leads to.
const TEMPLATE = /\bimport\s*\(\s*`([^`]*)`/g;
// `import.meta.glob(pattern)` and `import.meta.glob([patterns])`, generic or not.
const GLOB = /\bimport\.meta\.glob\b[^(]*\(\s*(\[[^\]]*\]|'[^']*'|"[^"]*")/g;

/** The packs `text`, the source of `file`, can load, each with what reaches it. */
function reaches(text: string, file: string): { owner: string; how: string }[] {
  const found: { owner: string; how: string }[] = [];
  const add = (owner: string | null, how: string) => {
    if (owner) found.push({ owner, how });
  };
  for (const match of text.matchAll(SPECIFIER)) {
    const spec = match[1] ?? match[2] ?? match[3];
    const target = resolve(spec, file);
    if (target) add(ownerOf(target), spec);
  }
  for (const [, template] of text.matchAll(TEMPLATE)) {
    const hole = template.indexOf('${');
    const prefix = resolve(hole < 0 ? template : template.slice(0, hole), file);
    if (prefix === null) continue;
    const owners = new Set([ownerOf(prefix), ...FILES.filter((f) => f.startsWith(prefix)).map(ownerOf)]);
    for (const owner of owners) add(owner, `\`${template}\``);
  }
  for (const [, arg] of text.matchAll(GLOB)) {
    for (const [, pattern] of arg.matchAll(/['"]([^'"]+)['"]/g)) {
      if (pattern.startsWith('!')) continue;
      const resolved = resolve(pattern, file);
      if (resolved === null) continue;
      const test = globTest(resolved);
      for (const owner of new Set(FILES.filter((f) => test.test(f)).map(ownerOf))) add(owner, `glob ${pattern}`);
    }
  }
  return found;
}

/** Each import in `text` that crosses into a pack other than the one `file` belongs to. */
function crossings(text: string, file: string): string[] {
  const own = ownerOf(file);
  return reaches(text, file)
    .filter(({ owner }) => owner !== own)
    .map(({ owner, how }) => `${file} (${own ?? 'base'}) reaches ${owner}: ${how}`);
}

describe('what imports a pack', () => {
  it('names finance paths that exist', () => {
    const missingDirs = FINANCE_DIRS.filter((dir) => {
      const full = path.join(WEB, 'src', dir);
      return !existsSync(full) || !statSync(full).isDirectory();
    });
    const missingFiles = FINANCE_FILES.filter((file) => !['.ts', '.tsx'].some((ext) => existsSync(path.join(WEB, 'src', file + ext))));
    expect([...missingDirs, ...missingFiles]).toEqual([]);
  });

  it('is nothing: base imports no pack, and no pack imports another', () => {
    const found = FILES.filter((file) => SOURCE.test(file) && !TEST_CODE.test(file)).flatMap((file) =>
      crossings(readFileSync(path.join(WEB, file), 'utf8'), file),
    );
    expect(found).toEqual([]);
  });

  it('reads every pack root, the sample outside src/ among them', () => {
    expect(FILES.filter((file) => !file.startsWith('src/')).map(ownerOf)).toContain('example');
  });
});

describe('the import scan', () => {
  const at = 'src/lib/someBase.ts';

  it('sees every import form reach a pack', () => {
    const forms = [
      "import { x } from '@/packs/finance/chat/x';",
      "export * from '../packs/finance/wire';",
      "import '@/pages/Dashboard/Dashboard';",
      "const m = import('@/hooks/useOrders');",
      'const m = import(`@/packs/finance/slots/${slot}`);',
      'const m = import(`../pages/${page}/index.tsx`);',
      "const all = import.meta.glob('/src/packs/*/locales/*/en-US.json');",
      "const all = import.meta.glob<{ default: unknown }>(['./nothing/*.ts', '../packs/finance/**/*.ts']);",
    ];
    for (const form of forms) expect(crossings(form, at), form).toHaveLength(1);
  });

  it('lets base reach base, and a pack reach base and itself', () => {
    expect(crossings("import { x } from '@/packs/merge'; import('@/packs/slots/chat');", at)).toEqual([]);
    expect(crossings("const all = import.meta.glob('../locales/*/*.json');", at)).toEqual([]);
    const own = "import { x } from '@/lib/utils'; import { y } from '@/pages/Dashboard/Dashboard'; import('@/packs/finance/wire');";
    expect(crossings(own, 'src/packs/finance/chat/x.ts')).toEqual([]);
  });

  it('refuses one pack importing another, in whichever root either sits', () => {
    expect(crossings("import { x } from '@/packs/finance/wire';", 'src/packs/other/slots/chat.ts')).toHaveLength(1);
    expect(crossings("import { x } from '@/packs/finance/wire';", 'examples/packs/example/slots/shell.tsx')).toHaveLength(1);
    expect(crossings("import { x } from '@/pages/Dashboard/Dashboard';", 'examples/packs/example/ReadingList.tsx')).toHaveLength(1);
    expect(crossings("import { x } from '../../../../examples/packs/example/api';", 'src/packs/finance/chat/x.ts')).toHaveLength(1);
    expect(crossings("import { x } from '@/lib/utils'; import { y } from '../api';", 'examples/packs/example/slots/shell.tsx')).toEqual([]);
  });
});
