// @vitest-environment node
import { describe, expect, it } from 'vitest';
import {
  BOT_PANDA_HUES, BOT_STANDARD_ACCESSORIES, BOT_STANDARD_HUES, readLook, seededLook, shuffledLook, withKit,
  type CharacterLook,
} from '../look';
import { lookFromWords } from '../lookFromWords';

const base: CharacterLook = { kind: 'character', shape: 'pebble', hue: 'teal', eyes: 'dots', accessory: 'none', face: true, kit: 'standard' };

describe('seededLook', () => {
  it('draws one name the same way every time, whatever its case', () => {
    expect(seededLook('Iris')).toEqual(seededLook('Iris'));
    expect(seededLook('iris')).toEqual(seededLook('IRIS'));
  });

  it('keeps existing name picks when the accessory picker gains a seasonal hat', () => {
    expect(seededLook('Iris').accessory).toBe('glasses');
    expect(seededLook('Quant').accessory).toBe('spark');
  });

  it('keeps to the standard kit', () => {
    for (const name of ['Iris', 'Quant', 'Juniper', 'Atlas', 'Pip', 'Wren', 'Ledger', 'Mochi', 'Sol']) {
      const look = seededLook(name);
      expect(look.kit).toBe('standard');
      expect(BOT_STANDARD_HUES).toContain(look.hue);
      expect(BOT_STANDARD_ACCESSORIES).toContain(look.accessory);
      expect(look.face).toBe(true);
    }
  });

  it('takes a colour the other bots use least', () => {
    const allButMoss = BOT_STANDARD_HUES.filter((h) => h !== 'moss');
    expect(seededLook('Iris', allButMoss).hue).toBe('moss');
    // Every colour once, teal twice: anything but teal.
    expect(seededLook('Iris', [...BOT_STANDARD_HUES, 'teal']).hue).not.toBe('teal');
    // The rest of the look stays the name's.
    const { hue: _a, ...rest } = seededLook('Iris', allButMoss);
    const { hue: _b, ...free } = seededLook('Iris');
    expect(rest).toEqual(free);
  });

  it('spreads a roster over every colour before repeating one', () => {
    const taken: string[] = [];
    for (const name of ['Iris', 'Quant', 'Juniper', 'Atlas', 'Pip', 'Wren', 'Ledger', 'Mochi']) taken.push(seededLook(name, taken).hue);
    expect(new Set(taken).size).toBe(BOT_STANDARD_HUES.length);
  });
});

describe('readLook', () => {
  it('reads none, a photo, and a character', () => {
    expect(readLook(null, 'Iris')).toBeNull();
    expect(readLook({ kind: 'photo', url: 'https://x/y.png' }, 'Iris')).toEqual({ kind: 'photo', url: 'https://x/y.png' });
    expect(readLook(base, 'Iris')).toEqual(base);
  });

  it("falls back to the name's own part for each it does not know, or its kit does not offer", () => {
    const seed = seededLook('Iris');
    // Unknown parts, and the panda kit's own parts on the standard kit.
    expect(readLook({ kind: 'character', shape: 'star', hue: 'snow', eyes: 'x', accessory: 'bamboo', kit: 'standard' }, 'Iris')).toEqual(seed);
    expect(readLook({ kind: 'character', shape: 4, face: 'yes', kit: 'robot' }, 'Iris')).toEqual(seed);
    expect(readLook({ ...base, accessory: 'monocle' }, 'Iris')).toEqual({ ...base, accessory: seed.accessory });
    // The panda kit keeps its own parts, and a fallback is one it offers.
    expect(readLook({ ...base, kit: 'panda', hue: 'ink', accessory: 'bamboo' }, 'Iris')).toMatchObject({ hue: 'ink', accessory: 'bamboo' });
    expect(readLook({ ...base, kit: 'panda', hue: 'mauve', accessory: 'monocle' }, 'Iris'))
      .toEqual({ ...base, kit: 'panda', hue: seed.hue, accessory: seed.accessory });
  });
});

describe('withKit and shuffledLook', () => {
  it('starts the panda kit in snow, and leaving it drops its own parts', () => {
    expect(withKit(base, 'panda')).toMatchObject({ kit: 'panda', hue: 'snow' });
    expect(withKit({ ...base, kit: 'panda', hue: 'ink', accessory: 'bamboo' }, 'standard'))
      .toMatchObject({ kit: 'standard', hue: 'teal', accessory: 'none' });
    expect(withKit({ ...base, kit: 'panda', hue: 'rose' }, 'standard').hue).toBe('rose');
  });

  it('shuffles within the kit and keeps the face setting', () => {
    // The last of each list: bamboo and ink are the panda kit's last.
    const shuffled = shuffledLook({ ...base, face: false }, () => 0.999);
    expect(shuffled.face).toBe(false);
    expect(BOT_PANDA_HUES as readonly string[]).not.toContain(shuffled.hue);
    expect(shuffled.accessory).not.toBe('bamboo');
    expect(shuffledLook({ ...base, kit: 'panda' }, () => 0.999)).toMatchObject({ hue: 'ink', accessory: 'bamboo' });
  });
});

describe('lookFromWords', () => {
  it('recognizes the Santa hat as one part and keeps later choices', () => {
    for (const words of ['Santa hat', 'Christmas hat', '圣诞帽']) {
      expect(lookFromWords(words, base)).toEqual({ ...base, accessory: 'santa' });
    }
    expect(lookFromWords('Santa hat, then a beanie', base).accessory).toBe('beanie');
  });

  it('sets the parts its words name and nothing else', () => {
    expect(lookFromWords('a calm blue bean with glasses', base)).toEqual({ ...base, eyes: 'calm', hue: 'blue', shape: 'bean', accessory: 'glasses' });
    expect(lookFromWords('something lovely', base)).toEqual(base);
  });

  it('lets a later word win', () => {
    expect(lookFromWords('red, no, green', base).hue).toBe('moss');
  });

  it('reads a word that is also an object key as no part', () => {
    for (const word of ['constructor', 'toString', '__proto__', 'hasOwnProperty', 'valueOf']) {
      expect(lookFromWords(word, base), word).toEqual(base);
      expect(lookFromWords(`a ${word} with glasses`, base), word).toEqual({ ...base, accessory: 'glasses' });
    }
  });

  it('turns the face off for faceless', () => {
    expect(lookFromWords('faceless gem', base)).toMatchObject({ face: false, shape: 'gem' });
  });

  it('brings the panda kit, in snow unless a colour is named', () => {
    expect(lookFromWords('panda', base)).toMatchObject({ kit: 'panda', hue: 'snow' });
    expect(lookFromWords('a teal panda', base)).toMatchObject({ kit: 'panda', hue: 'teal' });
    expect(lookFromWords('panda in ink', base)).toMatchObject({ kit: 'panda', hue: 'ink' });
    expect(lookFromWords('bamboo', base)).toMatchObject({ kit: 'panda', accessory: 'bamboo', hue: 'teal' });
    expect(lookFromWords('black', base)).toMatchObject({ kit: 'panda', hue: 'ink' });
  });

  it('reads Chinese by the longest name at each place', () => {
    expect(lookFromWords('戴眼镜的蓝色豆子，眼神平静', base)).toEqual({ ...base, accessory: 'glasses', hue: 'blue', shape: 'bean', eyes: 'calm' });
    // 圆点 (dots) is read whole, not as 圆 (round) and a dot.
    expect(lookFromWords('圆点眼睛', { ...base, shape: 'bean', eyes: 'calm' })).toMatchObject({ eyes: 'dots', shape: 'bean' });
    expect(lookFromWords('熊猫', base)).toMatchObject({ kit: 'panda', hue: 'snow' });
  });
});

describe('withKit', () => {
  it('leaves a look alone when it is already that kit', () => {
    const panda: CharacterLook = { ...base, kit: 'panda', hue: 'ink' };
    expect(withKit(panda, 'panda')).toBe(panda);
    expect(withKit(base, 'standard')).toBe(base);
  });

  it('starts a switch to the panda kit at snow', () => {
    expect(withKit(base, 'panda').hue).toBe('snow');
  });
});
