import { describe, expect, it } from 'vitest';
import { render } from '@testing-library/react';
import { BotCharacter } from '../BotCharacter';
import { BOT_ACCESSORIES, BOT_CHARACTER_STATES, BOT_EYES, BOT_SHAPES, type CharacterLook } from '../look';
import { paintedBounds } from './svgBounds';

const base: CharacterLook = { kind: 'character', shape: 'pebble', hue: 'teal', eyes: 'dots', accessory: 'none', face: true, kit: 'standard' };

const draw = (look: Partial<CharacterLook>, size = 64, state: (typeof BOT_CHARACTER_STATES)[number] = 'idle') =>
  render(<BotCharacter look={{ ...base, ...look }} size={size} state={state} />).container.querySelector('svg')!;
const part = (svg: SVGElement, name: string) => svg.querySelector(`[data-part="${name}"]`);

describe('BotCharacter', () => {
  it('keeps the Santa hat on and saves the snowfall for delight', () => {
    const look = { ...base, accessory: 'santa' } as const;
    const { container, rerender } = render(<BotCharacter look={look} size={64} reaction="smile" />);
    expect(container.querySelector('.bc-pom')).not.toBeNull();
    expect(container.querySelector('.bc-flurry')).toBeNull();
    rerender(<BotCharacter look={look} size={64} reaction="delight" />);
    expect(container.querySelector('.bc-flurry')).not.toBeNull();
  });

  it('draws every body with every accessory, the accessory on it', () => {
    for (const shape of BOT_SHAPES) {
      for (const accessory of BOT_ACCESSORIES) {
        const kit = accessory === 'bamboo' ? 'panda' : 'standard';
        const svg = draw({ shape, accessory, kit });
        expect(part(svg, 'body')?.getAttribute('d'), shape).toBeTruthy();
        const drawn = part(svg, 'accessory');
        if (accessory === 'none') expect(drawn, shape).toBeNull();
        else expect(drawn?.children.length, `${shape} ${accessory}`).toBeGreaterThan(0);
        expect(svg.innerHTML, `${shape} ${accessory}`).not.toMatch(/NaN|undefined/);
      }
    }
  });

  it('fills from the character tokens only', () => {
    const svg = draw({ accessory: 'beanie' });
    const colours = [...svg.querySelectorAll<SVGElement>('[style]')].flatMap((el) => [el.style.fill, el.style.stroke, el.style.stopColor]).filter((c) => c && c !== 'none' && !c.startsWith('url('));
    expect(colours.length).toBeGreaterThan(3);
    for (const colour of colours) expect(colour).toMatch(/^var\(--color-(bot-|text-)/);
  });

  it('is compact at 24px and under: what it wears, but no shadow, no glint, no orb', () => {
    const big = draw({ accessory: 'headphones' }, 25, 'working');
    expect(part(big, 'accessory')).not.toBeNull();
    expect(part(big, 'ground')).not.toBeNull();
    expect(big.querySelector('.bc-orb')).not.toBeNull();
    const small = draw({ accessory: 'headphones' }, 24, 'working');
    expect(small.classList.contains('bc-cp')).toBe(true);
    expect(part(small, 'accessory')).not.toBeNull();
    // Framed close: bare, the body fills the box; a hat widens the frame.
    expect(draw({}, 24).getAttribute('viewBox')).toBe('9 9 82 82');
    const hatted = draw({ accessory: 'beanie' }, 24).getAttribute('viewBox')!.split(' ').map(Number);
    expect(hatted[1]).toBeLessThan(9);
    expect(hatted[2]).toBeGreaterThan(82);
    expect(part(small, 'ground')).toBeNull();
    expect(small.querySelector('.bc-orb')).toBeNull();
    expect(small.querySelector('defs')).toBeNull();
    // A glint is a second shape in each eye.
    expect(draw({}, 48).querySelectorAll('.bc-ex circle')).toHaveLength(4);
    expect(draw({}, 20).querySelectorAll('.bc-ex circle')).toHaveLength(2);
  });

  it('draws the panda parts only with the panda kit', () => {
    const plain = draw({});
    expect(part(plain, 'ears')).toBeNull();
    expect(part(plain, 'patches')).toBeNull();
    const panda = draw({ kit: 'panda', hue: 'snow' });
    expect(part(panda, 'ears')?.querySelectorAll('circle')).toHaveLength(2);
    expect(part(panda, 'patches')?.querySelectorAll('ellipse')).toHaveLength(2);
    // Light eyes on dark patches, and the other way round in ink.
    expect(panda.querySelector<SVGElement>('.bc-ex circle')?.style.fill).toBe('var(--color-bot-eye-light)');
    const ink = draw({ kit: 'panda', hue: 'ink' });
    expect(part(ink, 'patches')?.querySelector<SVGElement>('ellipse')?.style.fill).toBe('var(--color-bot-snow)');
    // The ears stay with the face off; the patches go with it.
    const faceless = draw({ kit: 'panda', face: false });
    expect(part(faceless, 'ears')).not.toBeNull();
    expect(part(faceless, 'patches')).toBeNull();
    expect(part(faceless, 'eyes')).toBeNull();
  });

  it('draws each kind of eye on the panda, inside its patches', () => {
    const eyes = (look: Partial<CharacterLook>) => part(draw(look), 'eyes')!.innerHTML;
    for (const kit of ['standard', 'panda'] as const) {
      const drawn = BOT_EYES.map((kind) => eyes({ kit, hue: 'teal', eyes: kind }));
      expect(new Set(drawn).size, kit).toBe(BOT_EYES.length);
    }
    // Each sits inside its patch: the patch's narrow half is 7.4 from its
    // middle, a unit below the eye's, and the eye keeps clear of its edge.
    for (const kind of BOT_EYES) {
      const svg = draw({ kit: 'panda', hue: 'snow', eyes: kind });
      const eye = paintedBounds(svg.querySelector('.bc-ex')!);
      expect(Math.max(-eye.left, eye.right), kind).toBeLessThanOrEqual(4.8);
      expect(Math.max(-eye.top, eye.bottom), kind).toBeLessThanOrEqual(5.3);
    }
  });

  it('frames what the bot wears, close, in the compact drawing', () => {
    for (const shape of BOT_SHAPES) {
      for (const accessory of BOT_ACCESSORIES) {
        if (accessory === 'none' || accessory === 'glasses') continue;
        const look = { shape, accessory, kit: accessory === 'bamboo' ? 'panda' as const : 'standard' as const };
        const paint = paintedBounds(part(draw(look), 'accessory')!);
        const [x, y, side] = draw(look, 24).getAttribute('viewBox')!.split(' ').map(Number);
        const at = `${shape} ${accessory}`;
        expect(paint.top, at).toBeGreaterThanOrEqual(y - 0.01);
        expect(paint.bottom, at).toBeLessThanOrEqual(y + side + 0.01);
        expect(paint.left, at).toBeGreaterThanOrEqual(x - 0.01);
        expect(paint.right, at).toBeLessThanOrEqual(x + side + 0.01);
        // Close: no bigger than the body (9..91, 41 either side) and the
        // paint past it need.
        const tall = Math.max(91, paint.bottom) - Math.min(9, paint.top);
        const wide = 2 * Math.max(41, 50 - paint.left, paint.right - 50);
        expect(side - Math.max(tall, wide), at).toBeLessThan(0.3);
      }
    }
  });

  it('names its state on the drawing and draws each one', () => {
    for (const state of BOT_CHARACTER_STATES) {
      const svg = draw({}, 64, state);
      expect(svg.classList.contains(`bc-st-${state}`)).toBe(true);
      expect(part(svg, 'eyes')?.children).toHaveLength(2);
    }
    expect(draw({}, 64, 'sleeping').querySelector('.bc-zz')).not.toBeNull();
    expect(draw({}, 64, 'idle').querySelector('.bc-zz')).toBeNull();
  });

  it('gives every drawing its own shadow gradient', () => {
    const { container } = render(<><BotCharacter look={base} size={64} /><BotCharacter look={base} size={64} /></>);
    const ids = [...container.querySelectorAll('radialGradient')].map((g) => g.id);
    expect(new Set(ids).size).toBe(2);
    for (const id of ids) {
      expect(id).toMatch(/^[\w-]+$/);
      const users = [...container.querySelectorAll<SVGElement>('ellipse')].filter((el) => el.style.fill.includes(`#${id}`));
      expect(users).toHaveLength(1);
    }
  });
});
