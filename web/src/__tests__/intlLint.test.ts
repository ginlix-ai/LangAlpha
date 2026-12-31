import { resolve } from 'node:path';
import { Linter } from 'eslint';
import { beforeAll, describe, expect, it } from 'vitest';

/**
 * The formatter rule is a `no-restricted-syntax` selector in eslint.config.js,
 * and flat config replaces a rule's options rather than adding to them, so a
 * later block can drop it for its files without a word. This runs the shipped
 * config over fixtures. Under jsdom for the reason in motionLint.test.ts.
 */

const WEB = resolve(__dirname, '../..');

let linter: Linter;
let config: Linter.Config[];

beforeAll(async () => {
  // A computed specifier, so tsc does not look for a declaration of the .js.
  const configPath = resolve(WEB, 'eslint.config.js');
  config = (await import(/* @vite-ignore */ configPath)).default;
  linter = new Linter({ cwd: WEB });
});

function flagged(code: string, filename = 'src/pages/Probe.tsx'): boolean {
  const messages = linter.verify(code, config, { filename });
  const broken = messages.find((m) => m.fatal);
  if (broken) throw new Error(`fixture does not parse: ${broken.message}\n${code}`);
  return messages.some((m) => m.ruleId === 'no-restricted-syntax' && m.message.includes('lib/format.ts'));
}

describe('formatter lint', () => {
  it.each([
    'const f = new Intl.NumberFormat(locale, opts);',
    'const f = new Intl.DateTimeFormat(i18n.language, { month: "short" });',
    'const f = new Intl.NumberFormat(undefined, opts);',
    'const f = Intl.NumberFormat(locale);',
  ])('flags %s', (code) => {
    expect(flagged(code)).toBe(true);
    expect(flagged(code, 'src/components/ui/probe.tsx')).toBe(true);
  });

  it.each([
    ['a fixed format', "const f = new Intl.NumberFormat('en-US', opts);"],
    ["the device's zone", 'const tz = Intl.DateTimeFormat().resolvedOptions().timeZone;'],
    ['a helper', 'const text = compactNumber(n, locale);'],
  ])('passes %s', (_, code) => {
    expect(flagged(code)).toBe(false);
  });

  it('leaves lib/format.ts and test files alone', () => {
    const code = 'const f = new Intl.NumberFormat(locale, opts);';
    expect(flagged(code, 'src/lib/format.ts')).toBe(false);
    expect(flagged(code, 'src/lib/__tests__/format.test.ts')).toBe(false);
  });
});
