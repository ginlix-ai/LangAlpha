// @vitest-environment node
import { readdirSync, readFileSync } from 'node:fs';
import { join, resolve, sep } from 'node:path';
import { expect, it } from 'vitest';

const SRC = resolve(__dirname, '../..');

// Catch CSS, inline React styles and Tailwind arbitrary properties. Layout
// (overflow, scrollbar-gutter) and the shared scrollbar-none remain local.
const override = /::-webkit-scrollbar|\bscrollbar-(?:width|color)\b|\bscrollbar(?:Width|Color)\b|--scrollbar-(?:size|thumb)['"]?\s*:|\bscrollbar-(?:thin|auto)\b/;

it('distinguishes local painting from layout and the shared opt-out', () => {
  for (const rule of ['::-webkit-scrollbar-thumb', 'scrollbar-width: thin', 'scrollbarColor:', '[scrollbar-color:red]', '--scrollbar-size: 8px']) {
    expect(rule).toMatch(override);
  }
  expect('scrollbar-gutter: stable; width: var(--scrollbar-size); @apply scrollbar-none;').not.toMatch(override);
});

it('keeps scrollbar styling in tokens.css', () => {
  const offenders: string[] = [];
  for (const path of readdirSync(SRC, { recursive: true, encoding: 'utf8' })) {
    const file = path.split(sep).join('/');
    if (!/\.(css|[jt]sx?)$/.test(file) || file.includes('__tests__')) continue;
    // A widget is a separate document and can be opened outside the app.
    if (file === 'styles/tokens.css' || file === 'pages/ChatAgent/components/viewers/html/frameStyles.ts') continue;
    const source = readFileSync(join(SRC, file), 'utf8');
    if (!/scrollbar/i.test(source)) continue;
    const code = source.replace(/\/\*[\s\S]*?\*\//g, m => m.replace(/[^\n]/g, ' '));
    code.split('\n').forEach((line, i) => {
      if (override.test(line)) offenders.push(`${file}:${i + 1} ${line.trim()}`);
    });
  }
  expect(offenders).toEqual([]);
});

// A `::highlight()` rule that reads a custom property (search and quote marks
// do) makes Chromium restyle everything under an element whose custom
// properties change, registered as local or not. A rule for whatever the
// pointer is over changes every box it enters and leaves, so it sets none.
it('sets no custom property on whatever is hovered', () => {
  const tokens = readFileSync(join(SRC, 'styles/tokens.css'), 'utf8').replace(/\/\*[\s\S]*?\*\//g, '');
  // Read only by a browser without the styled bar, which is not Chromium.
  const drawn = tokens.split('@supports not selector(::-webkit-scrollbar)')[0];
  const onAnything = /(?:^|[{};,])\s*(?::hover|:focus-visible|\[data-scroll-active\])\s*(?:,[^{}]*)?\{[^}]*?--[\w-]+\s*:/;
  expect(':hover { --a: red; }').toMatch(onAnything);
  expect('[data-scroll-active], :focus-visible { --a: red }').toMatch(onAnything);
  expect(':hover { flood-color: var(--a); }').not.toMatch(onAnything);
  expect(drawn).not.toMatch(onAnything);
});
