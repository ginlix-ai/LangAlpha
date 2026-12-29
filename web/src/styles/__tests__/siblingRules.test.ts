// @vitest-environment node
import { readdirSync, readFileSync } from 'node:fs';
import { join, resolve, sep } from 'node:path';
import { expect, it } from 'vitest';

/**
 * `.list > * + *` names nothing on either side of its `+`, so the browser
 * cannot tell which insert it answers. It then restyles everything under the
 * parent of any element that arrives or leaves: the whole app each time a menu
 * or dialog puts its focus guards on the body. `:not(:first-child)` says the
 * same of the element alone and costs nothing elsewhere.
 */
const SRC = resolve(__dirname, '../..');

// A `+` or `~` between two parts that name no element, class, id or attribute:
// `*`, or a pseudo-class alone. `_` is a space in a Tailwind variant.
const unnamed = /(?:^|[\s>_[(,&])(?:\*|:not\([^()]*\))[\s_]*[+~][\s_]*(?:\*|:not\()/;

it('tells an unnamed sibling rule from one that names its element', () => {
  for (const rule of ['.a > * + *', '.a > * ~ *::before', '& > :not([hidden]) ~ :not([hidden])', '[&>*+*]:mt-1', '[&>*_+_*]:mt-1']) {
    expect(rule).toMatch(unnamed);
  }
  for (const rule of ['.a > .b + *', 'li + li', '.a > :where(:not(:first-child))', '.a:focus ~ *', 'calc(1px * 2 + var(--x))']) {
    expect(rule).not.toMatch(unnamed);
  }
});

it('has no unnamed sibling rule', () => {
  const offenders: string[] = [];
  for (const path of readdirSync(SRC, { recursive: true, encoding: 'utf8' })) {
    const file = path.split(sep).join('/');
    if (!/\.(css|tsx)$/.test(file) || file.includes('__tests__')) continue;
    const code = readFileSync(join(SRC, file), 'utf8').replace(/\/\*[\s\S]*?\*\/|\/\/.*/g, (m) => m.replace(/[^\n]/g, ' '));
    code.split('\n').forEach((line, i) => {
      if (unnamed.test(line)) offenders.push(`${file}:${i + 1} ${line.trim()}`);
    });
  }
  expect(offenders).toEqual([]);
});
