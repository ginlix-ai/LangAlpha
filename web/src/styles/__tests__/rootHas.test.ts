// @vitest-environment node
import { readdirSync, readFileSync } from 'node:fs';
import { join, resolve, sep } from 'node:path';
import { expect, it } from 'vitest';

const WEB = resolve(__dirname, '../../..');

// `:has()` on the root or the body. Chromium restyles every element under it
// after any change to the page's nodes, so each measured label costs a pass
// over the whole page. Set an attribute on the element the rule is for instead.
const rootHas = /(?<![\w.#-])(?:html|body|:root)(?:[.#[:][^\s,>+~{]*)?:has\(/;

const EXEMPT = new Set([
  // Print rules, which the screen never matches.
  'src/styles/printExport.css',
  // The menu bar panel: a window of its own with a page of a few hundred nodes.
  'src/pages/DesktopMenubar/MenubarPage.css',
]);

it('tells a :has() on the root from one further in', () => {
  for (const rule of ['html:has(.a) b', 'html.desktop-mac:has(.a) #b', 'body:not(.x):has(> a)', ":root[data-x='y']:has(.a)"]) {
    expect(rule).toMatch(rootHas);
  }
  for (const rule of ['html.desktop-mac .a:has(.b)', ":root[data-x='y'] .a:has(b)", 'tbody:has(tr)', '.body:has(a)']) {
    expect(rule).not.toMatch(rootHas);
  }
});

it('puts no :has() on the root of the app page', () => {
  const styles = readdirSync(join(WEB, 'src'), { recursive: true, encoding: 'utf8' })
    .filter((path) => path.endsWith('.css'))
    .map((path) => `src/${path.split(sep).join('/')}`);
  const offenders = ['index.html', ...styles]
    .filter((file) => !EXEMPT.has(file))
    .filter((file) => rootHas.test(readFileSync(join(WEB, file), 'utf8').replace(/\/\*[\s\S]*?\*\//g, '')));
  expect(offenders).toEqual([]);
});
