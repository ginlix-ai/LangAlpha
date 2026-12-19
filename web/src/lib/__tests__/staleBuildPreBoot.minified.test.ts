import { vi } from 'vitest';

// The whole pre-boot recovery suite again, on the script as the build ships it:
// minified to ES5 by scripts/vite-plugins/minifyIndexHtml.ts. The suite reads
// index.html itself, so this hands it the minified text in place of the source
// and imports it; every case it holds runs against the shipped bytes.

const minified = vi.hoisted(async () => {
  const { execFileSync } = await import('node:child_process');
  const path = await import('node:path');
  const root = path.resolve(__dirname, '../../..');
  // In a child: jsdom's forks environment swaps the global Uint8Array, and
  // esbuild refuses to load beside it.
  const html = execFileSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      "import { readFileSync } from 'node:fs';" +
        "import { minifyHtml } from './scripts/vite-plugins/minifyIndexHtml.ts';" +
        "process.stdout.write(minifyHtml(readFileSync('index.html', 'utf8')));",
    ],
    { cwd: root, encoding: 'utf8' },
  );
  return { file: path.join(root, 'index.html'), html };
});

vi.mock('node:fs', async (importOriginal) => {
  const fs = await importOriginal<typeof import('node:fs')>();
  const { file, html } = await minified;
  const readFileSync = ((path: Parameters<typeof fs.readFileSync>[0], ...rest: unknown[]) =>
    path === file ? html : (fs.readFileSync as (...args: unknown[]) => unknown)(path, ...rest)) as typeof fs.readFileSync;
  return { ...fs, default: { ...fs, readFileSync }, readFileSync };
});

it('runs against the minified script', async () => {
  const { html } = await minified;
  expect(html).toContain('__LA_BOOTED__');
  expect(html).not.toContain('var KEY');
});

await import('./staleBuildPreBoot.test');
