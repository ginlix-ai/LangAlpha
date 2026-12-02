// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';

const SRC = path.resolve(__dirname, '..');

/**
 * A variant built on this app has its own name, so the name is written once:
 * copy says `{{brand}}`, which i18n fills in, and code reads `BRAND_NAME` from
 * `config/brand.ts`. Every `LangAlpha` left under `src` outside test code is
 * listed below by file with its exact count, compared both ways, so a new one
 * fails and one taken out has to come off its row.
 */

/** Spellings that never follow the name, each with why. */
const KEEPS: Record<string, [count: number, why: string]> = {
  'config/brand.ts': [1, 'the default name itself'],
  'lib/providerLabels.ts': [2, '"LangAlpha Data", a data source\'s own name'],
  'packs/finance/locales/marketView/en-US.json': [1, '"LangAlpha Data", a data source\'s own name'],
  'packs/finance/locales/marketView/zh-CN.json': [1, '"LangAlpha Data", a data source\'s own name'],
  'locales/setup/en-US.json': [2, '"LangAlpha.ai", the hosted service by its address'],
  'locales/setup/zh-CN.json': [2, '"LangAlpha.ai", the hosted service by its address'],
};

/**
 * Source literals not yet read from `config/brand.ts`. Empty: a new one is a
 * `{{brand}}` in copy or a `BRAND_NAME` in code, not a row here.
 */
const WAITING: Record<string, number> = {};

const TEXT = /\.(ts|tsx|js|jsx|mjs|json|css|html|md|svg)$/;
const TEST_CODE = /(^|\/)(__tests__|__preview__|test)\/|\.test\.(ts|tsx|js|jsx)$|\.d\.ts$/;
// The name as a word: `LangAlphaMark` and the key `goToLangAlpha` are identifiers.
const NAME = /(?<![A-Za-z0-9_])LangAlpha(?![A-Za-z0-9_])/g;

function textFiles(dir: string, out: string[] = []): string[] {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === 'node_modules') continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) textFiles(full, out);
    else if (TEXT.test(entry.name)) out.push(path.relative(SRC, full).split(path.sep).join('/'));
  }
  return out;
}

describe('the product name in source', () => {
  it('keeps no catalog literal but the names that never follow it', () => {
    expect(Object.keys(WAITING).filter((file) => file.endsWith('.json'))).toEqual([]);
  });

  it('is only the literals already listed, at the counts listed', () => {
    const found: Record<string, number> = {};
    for (const file of textFiles(SRC)) {
      if (TEST_CODE.test(file)) continue;
      const count = readFileSync(path.join(SRC, file), 'utf8').match(NAME)?.length ?? 0;
      if (count) found[file] = count;
    }
    const listed = (file: string) => KEEPS[file]?.[0] ?? WAITING[file] ?? 0;
    const all = new Set([...Object.keys(found), ...Object.keys(KEEPS), ...Object.keys(WAITING)]);

    const added = [...all]
      .filter((file) => (found[file] ?? 0) > listed(file))
      .map((file) => `${file}: ${found[file]} (listed ${listed(file)})`);
    const removed = [...all]
      .filter((file) => (found[file] ?? 0) < listed(file))
      .map((file) => `${file}: ${found[file] ?? 0} (listed ${listed(file)})`);

    expect(added, 'new LangAlpha literals: copy says {{brand}}, code reads BRAND_NAME from config/brand.ts').toEqual([]);
    expect(removed, 'rows to lower or delete').toEqual([]);
  });
});
