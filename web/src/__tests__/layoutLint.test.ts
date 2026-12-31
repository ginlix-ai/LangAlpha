import { resolve } from 'node:path';
import { Linter } from 'eslint';
import { beforeAll, describe, expect, it } from 'vitest';

/**
 * The arrow and button rules (DESIGN.md § Arrows, § Buttons) are
 * `no-restricted-syntax` selectors in eslint.config.js, and a selector that
 * matches nothing passes every file, so this runs the shipped config over what
 * each must flag and must leave alone. It runs under jsdom for the reason
 * motionLint.test.ts gives.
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

function flagged(jsx: string, filename = 'src/pages/Probe.tsx'): string[] {
  const messages = linter.verify(`export const Probe = ({ open }) => ${jsx};`, config, { filename });
  const broken = messages.find((m) => m.fatal);
  if (broken) throw new Error(`fixture does not parse: ${broken.message}\n${jsx}`);
  return messages
    .filter((m) => m.ruleId === 'no-restricted-syntax')
    .map((m) => (/^An arrow/.test(m.message) ? 'arrow' : /^A height/.test(m.message) ? 'height' : m.message));
}

describe('arrows', () => {
  it.each([
    ['a class', "<ChevronDown className={open ? 'rotate-180' : ''} />"],
    ['a class through cn', "<ChevronRight className={cn('size-3', open && 'rotate-90')} />"],
    ['a variant', '<ChevronDown className="group-open:rotate-180" />'],
    ['a template', '<ChevronDown className={`size-3 rotate-${open ? 180 : 0}`} />'],
    ['a style', "<ChevronDown style={{ transform: open ? 'rotate(180deg)' : 'none' }} />"],
    ['two arrows swapped', '(open ? <ChevronDown /> : <ChevronRight />)'],
    ['two arrow components swapped', '<Mark as={open ? ChevronUp : ChevronDown} />'],
  ])('flags one turned by %s', (_, jsx) => {
    expect(flagged(jsx)).toEqual(['arrow']);
    expect(flagged(jsx, 'src/components/ui/probe.tsx')).toEqual(['arrow']);
  });

  it.each([
    ['a still arrow', '<ChevronDown className="size-3 shrink-0" />'],
    ['FoldArrow', '<FoldArrow open={open} />'],
    ['a door that leaves the app', '<Mark as={open ? ArrowUpRight : ChevronRight} />'],
    ['another icon turned', '<Columns2 className="rotate-90" />'],
  ])('passes %s', (_, jsx) => {
    expect(flagged(jsx)).toEqual([]);
  });
});

describe('button heights', () => {
  it.each([
    ['h-8', '<Button className="h-8 px-3" />'],
    ['an arbitrary height', '<Button className="h-[30px]" />'],
    ['size-7', "<Button className={cn('size-7', open && 'opacity-50')} />"],
    ['vertical padding', '<HeaderButton className="py-1" />'],
    ['a breakpoint', '<Button className="md:h-9" />'],
    ['a link drawn as one', "<a className={buttonClass({ size: 'sm', className: 'h-[30px] gap-1.5' })} />"],
  ])('flags %s', (_, jsx) => {
    expect(flagged(jsx)).toEqual(['height']);
  });

  it.each([
    ['a size', '<Button size="compact" className="w-full gap-2" />'],
    ['a link in a sentence', '<Button variant="link" className="h-auto p-0" />'],
    ['an icon inside one', '<Button size="compact"><Plus className="size-3.5" /></Button>'],
    ["a library's own button", '<AriaButton className="h-9" />'],
  ])('passes %s', (_, jsx) => {
    expect(flagged(jsx)).toEqual([]);
  });
});
