// @vitest-environment node
import { describe, it, expect } from 'vitest';
import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';

const SRC = path.resolve(__dirname, '..');

/**
 * An object URL belongs to the app's origin, and opened as a page it runs
 * whatever its blob's type lets it run there. Bytes from a workspace, a share,
 * the Drive or an upload get their URL from `lib/inertUrl.ts`; the files below
 * mint one directly, each for bytes the app wrote itself.
 */
const DIRECT: Record<string, string> = {
  'lib/inertUrl.ts': 'the one place an untrusted blob becomes a URL',
  'pages/MarketView/MarketView.tsx': 'a PNG the chart drew',
  'packs/finance/welcome/screenshots.ts': 'decoded into an Image no page shows, never put in the DOM',
  'pages/ChatAgent/components/viewers/html/useHtmlActions.ts': 'the widget shell the app writes, the widget inside it sandboxed',
  'pages/ChatAgent/components/viewers/html/frameScripts/early.js': 'runs inside the widget frame, whose origin is opaque, not the app\'s',
  'pages/ChatAgent/components/viewers/html/frameScripts/opaque.js': 'runs inside a widget\'s or a connector page\'s frame, whose origin is opaque, not the app\'s',
};

const TEST_CODE = /(^|\/)(__tests__|test)\/|\.test\.(ts|tsx)$|\.d\.ts$/;

function sources(dir: string, out: string[] = []): string[] {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) sources(full, out);
    else if (/\.(ts|tsx|js|jsx)$/.test(entry.name)) out.push(full);
  }
  return out;
}

describe('object URLs', () => {
  it('are minted directly only where the bytes are the app\'s own', () => {
    const minting = sources(SRC)
      .map((file) => path.relative(SRC, file).split(path.sep).join('/'))
      .filter((rel) => !TEST_CODE.test(rel))
      .filter((rel) => readFileSync(path.join(SRC, rel), 'utf8').includes('URL.createObjectURL('));
    expect(minting.sort()).toEqual(Object.keys(DIRECT).sort());
  });
});
