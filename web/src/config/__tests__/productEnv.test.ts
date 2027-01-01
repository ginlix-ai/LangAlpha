// @vitest-environment node
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { describe, expect, it } from 'vitest';

const SCRIPT = resolve(import.meta.dirname, '../../../scripts/product-env.mjs');

/** What the script prints for a config file's text, with no overlay. */
function printed(config: string): string {
  const file = join(mkdtempSync(join(tmpdir(), 'product-env-')), 'config.yaml');
  writeFileSync(file, config);
  return execFileSync(process.execPath, [SCRIPT, file], { encoding: 'utf8' });
}

/** What the script says refusing a config file's text. */
function refused(config: string): string {
  const file = join(mkdtempSync(join(tmpdir(), 'product-env-')), 'config.yaml');
  writeFileSync(file, config);
  const run = spawnSync(process.execPath, [SCRIPT, file], { encoding: 'utf8' });
  expect(run.status).toBe(1);
  return run.stderr.trim();
}

/** The printed lines as a map, for a test about some of them. */
function lines(config: string): Record<string, string> {
  return Object.fromEntries(printed(config).trim().split('\n').map((line) => line.split(/=(.*)/s).slice(0, 2)));
}

describe('product-env.mjs', () => {
  it('prints the same run through a symlinked folder', () => {
    const dir = mkdtempSync(join(tmpdir(), 'product-env-'));
    writeFileSync(join(dir, 'config.yaml'), 'packs: []\n');
    symlinkSync(dirname(SCRIPT), join(dir, 'scripts'));
    const run = execFileSync(process.execPath, [join(dir, 'scripts/product-env.mjs'), join(dir, 'config.yaml')], { encoding: 'utf8' });
    expect(run).toBe(printed('packs: []\n'));
    expect(run).toContain('VITE_BRAND_NAME=');
  });

  // config.yaml's own keys as committed: finance listed, the product block
  // only in comments. The web reads no file outside web/, so they are copied.
  it('prints LangAlpha with finance for the committed config.yaml', () => {
    const committed = [
      'allowed_origins:',
      '  - "*"',
      '',
      '# Packs: the product areas this deployment runs.',
      'packs:',
      '  - finance',
      '',
      '# product:',
      '#   name: LangAlpha',
      '#   links:                  # null for a page the product does not have',
      '#     docs: https://docs.langalpha.ai',
      '',
      'background_execution:',
      '  max_concurrent_workflows: 100  # a comment',
    ].join('\n');
    expect(printed(committed)).toBe(
      [
        'VITE_BRAND_NAME=LangAlpha',
        'VITE_DOCS_URL=https://docs.langalpha.ai',
        'VITE_DOWNLOAD_URL=https://langalpha.ai/download',
        'VITE_PACKS=finance',
        'VITE_PACK_ROOTS=src/packs',
        'VITE_OPENING=',
        '',
      ].join('\n'),
    );
  });

  it('prints a product block and no packs', () => {
    const config = [
      'packs: []',
      'product:',
      '  name: Sample Desk',
      '  identity: "You are Sample Desk."',
      '  links:',
      '    docs: https://example.com/docs  # its own site',
      '  opening: /chat',
    ].join('\n');
    expect(printed(config)).toBe(
      [
        'VITE_BRAND_NAME="Sample Desk"',
        'VITE_DOCS_URL=https://example.com/docs',
        // Another product has only the pages its links list.
        'VITE_DOWNLOAD_URL=',
        'VITE_PACKS=',
        'VITE_PACK_ROOTS=src/packs',
        'VITE_OPENING=/chat',
        '',
      ].join('\n'),
    );
  });

  it("keeps LangAlpha's pages for a block that names no product, and prints empty for one set null", () => {
    expect(lines('product:\n  opening: /chat\n')).toMatchObject({
      VITE_BRAND_NAME: 'LangAlpha',
      VITE_DOCS_URL: 'https://docs.langalpha.ai',
      VITE_DOWNLOAD_URL: 'https://langalpha.ai/download',
    });
    expect(lines('product:\n  links:\n    docs: null\n')).toMatchObject({
      VITE_DOCS_URL: '',
      VITE_DOWNLOAD_URL: 'https://langalpha.ai/download',
    });
    expect(lines('product:\n  links:\n')).toMatchObject({ VITE_DOCS_URL: '', VITE_DOWNLOAD_URL: '' });
  });

  it('gives another product no page it leaves out', () => {
    expect(lines('product:\n  name: Acme\n  identity: You are Acme.\n')).toMatchObject({
      VITE_BRAND_NAME: 'Acme',
      VITE_DOCS_URL: '',
      VITE_DOWNLOAD_URL: '',
    });
  });

  it('refuses what the server refuses', () => {
    expect(refused('product:\n  name: Acme\n')).toBe(
      "product-env: config.yaml's product.identity is required with a name other than LangAlpha, or the agent introduces itself as LangAlpha",
    );
    expect(refused('product:\n  name: "Ac{me}"\n  identity: x\n')).toBe(`product-env: config.yaml's product.name may not hold "{"`);
    expect(refused('product:\n  links:\n    docs: "javascript:void(0)"\n')).toBe(
      "product-env: config.yaml's product.links.docs is an http or https URL or null, not javascript:void(0)",
    );
    expect(refused('product:\n  opening: //example.com\n')).toBe(
      "product-env: config.yaml's product.opening is a path starting with one /, not //example.com",
    );
  });

  it('reads past a folded identity, which it never prints', () => {
    const config = 'product:\n  name: Acme\n  identity: >\n    You are Acme,\n    a research desk.\n  opening: /chat\n';
    expect(lines(config)).toMatchObject({ VITE_BRAND_NAME: 'Acme', VITE_OPENING: '/chat' });
    expect(refused('product:\n  name: |\n    Acme\n')).toBe(
      "product-env: config.yaml's product.name is a folded or literal block, which this script does not print: write it on one line",
    );
  });

  it('prints the pack roots that also sit under web/, src/packs first', () => {
    const config = 'pack_roots:\n  - examples/packs\n  - ./examples/packs/\n  - nowhere/packs\n';
    expect(lines(config).VITE_PACK_ROOTS).toBe('src/packs,examples/packs');
  });
});
