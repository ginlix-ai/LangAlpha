// @vitest-environment node
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { describe, expect, it } from 'vitest';

const SCRIPT = resolve(import.meta.dirname, '../../../scripts/product-env.mjs');

/** What the script prints for a config file's text, with no overlay. */
function printed(config: string): string {
  const file = join(mkdtempSync(join(tmpdir(), 'product-env-')), 'config.yaml');
  writeFileSync(file, config);
  return execFileSync(process.execPath, [SCRIPT, file], { encoding: 'utf8' });
}

describe('product-env.mjs', () => {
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
        'VITE_DOWNLOAD_URL=https://langalpha.ai/download',
        'VITE_PACKS=',
        'VITE_OPENING=/chat',
        '',
      ].join('\n'),
    );
  });
});
