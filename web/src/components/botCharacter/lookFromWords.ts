/**
 * "Describe it": the studio's words to parts. A word that names a part sets
 * it, later words over earlier ones, and nothing else changes, so a look
 * never drifts from one description to the next. English is read word by
 * word; Chinese, which has no spaces, by the longest name found at each place.
 * The names are Maps, so a word such as "constructor" names nothing.
 */
import {
  isPandaAccessory, isPandaHue,
  type BotAccessory, type BotEyes, type BotHue, type BotShape, type CharacterLook,
} from './look';

type Part =
  | { shape: BotShape }
  | { hue: BotHue }
  | { eyes: BotEyes }
  | { accessory: BotAccessory }
  | { face: false }
  | { kit: 'panda' };

const SHAPE = new Map<string, BotShape>(Object.entries({
  pebble: 'pebble', round: 'pebble', bean: 'bean', drop: 'drop', tall: 'capsule', capsule: 'capsule',
  square: 'block', block: 'block', box: 'block', cloud: 'cloud', fluffy: 'cloud', gem: 'gem',
  crystal: 'gem', hex: 'gem', triangle: 'tri', pointy: 'tri',
} satisfies Record<string, BotShape>));
const HUE = new Map<string, BotHue>(Object.entries({
  snow: 'snow', white: 'snow', black: 'ink', ink: 'ink', teal: 'teal', blue: 'blue', navy: 'blue',
  purple: 'violet', violet: 'violet', pink: 'rose', rose: 'rose', red: 'rose', orange: 'clay',
  clay: 'clay', yellow: 'ochre', gold: 'ochre', ochre: 'ochre', green: 'moss', moss: 'moss',
  grey: 'graphite', gray: 'graphite', graphite: 'graphite',
} satisfies Record<string, BotHue>));
const EYES = new Map<string, BotEyes>(Object.entries({
  dot: 'dots', dots: 'dots', stroke: 'strokes', strokes: 'strokes', line: 'strokes', big: 'ovals',
  wide: 'ovals', sleepy: 'calm', calm: 'calm',
} satisfies Record<string, BotEyes>));
const ACCESSORY = new Map<string, BotAccessory>(Object.entries({
  cap: 'cap', bow: 'bowtie', bowtie: 'bowtie', tie: 'bowtie', glasses: 'glasses', specs: 'glasses',
  headphones: 'headphones', music: 'headphones', antenna: 'antenna', robot: 'antenna',
  sprout: 'sprout', plant: 'sprout', leaf: 'sprout', bamboo: 'bamboo', beanie: 'beanie',
  hat: 'beanie', spark: 'spark', star: 'spark', plain: 'none',
  christmas: 'santa', santa: 'santa', xmas: 'santa',
} satisfies Record<string, BotAccessory>));

function englishPart(word: string): Part[] {
  const parts: Part[] = [];
  const shape = SHAPE.get(word);
  const hue = HUE.get(word);
  const eyes = EYES.get(word);
  const accessory = ACCESSORY.get(word);
  if (shape) parts.push({ shape });
  if (hue) parts.push({ hue });
  if (eyes) parts.push({ eyes });
  if (accessory) parts.push({ accessory });
  if (word === 'faceless') parts.push({ face: false });
  if (word === 'panda') parts.push({ kit: 'panda' });
  return parts;
}

const CHINESE = new Map<string, Part>(Object.entries({
  熊猫: { kit: 'panda' },
  无脸: { face: false }, 没有脸: { face: false },
  鹅卵石: { shape: 'pebble' }, 圆: { shape: 'pebble' }, 豆: { shape: 'bean' }, 水滴: { shape: 'drop' },
  胶囊: { shape: 'capsule' }, 高个: { shape: 'capsule' }, 方形: { shape: 'block' }, 方块: { shape: 'block' },
  盒子: { shape: 'block' },
  云: { shape: 'cloud' }, 宝石: { shape: 'gem' }, 水晶: { shape: 'gem' }, 三角: { shape: 'tri' },
  白: { hue: 'snow' }, 雪: { hue: 'snow' }, 黑: { hue: 'ink' }, 墨: { hue: 'ink' },
  青: { hue: 'teal' }, 蓝绿: { hue: 'teal' }, 蓝: { hue: 'blue' }, 紫: { hue: 'violet' },
  粉: { hue: 'rose' }, 红: { hue: 'rose' }, 玫瑰: { hue: 'rose' }, 橙: { hue: 'clay' },
  陶土: { hue: 'clay' }, 黄: { hue: 'ochre' }, 金: { hue: 'ochre' }, 绿: { hue: 'moss' },
  灰: { hue: 'graphite' },
  圆点: { eyes: 'dots' }, 点眼: { eyes: 'dots' }, 竖线: { eyes: 'strokes' }, 大眼: { eyes: 'ovals' },
  平静: { eyes: 'calm' }, 困: { eyes: 'calm' }, 眯眼: { eyes: 'calm' },
  眼镜: { accessory: 'glasses' }, 耳机: { accessory: 'headphones' }, 天线: { accessory: 'antenna' },
  机器人: { accessory: 'antenna' }, 嫩芽: { accessory: 'sprout' }, 芽: { accessory: 'sprout' },
  叶: { accessory: 'sprout' }, 毛线帽: { accessory: 'beanie' }, 帽子: { accessory: 'beanie' },
  鸭舌帽: { accessory: 'cap' }, 棒球帽: { accessory: 'cap' }, 领结: { accessory: 'bowtie' },
  星: { accessory: 'spark' }, 闪光: { accessory: 'spark' }, 竹: { accessory: 'bamboo' },
  圣诞帽: { accessory: 'santa' }, 圣诞: { accessory: 'santa' },
  朴素: { accessory: 'none' },
} satisfies Record<string, Part>));
const CHINESE_KEYS = [...CHINESE.keys()].sort((a, b) => b.length - a.length);

/** Every part the text names, in the order it names them. */
function partsOf(text: string): Part[] {
  const parts: Part[] = [];
  const lower = text.toLowerCase().replace(/\b(santa|christmas|xmas)\s+(?:hat|cap)\b/g, '$1');
  let i = 0;
  while (i < lower.length) {
    const word = /^[a-z]+/.exec(lower.slice(i))?.[0];
    if (word) {
      parts.push(...englishPart(word));
      i += word.length;
      continue;
    }
    const key = CHINESE_KEYS.find((k) => lower.startsWith(k, i));
    const part = key && CHINESE.get(key);
    if (key && part) {
      parts.push(part);
      i += key.length;
      continue;
    }
    i += 1;
  }
  return parts;
}

/** Whether any word of the text names a part, whatever the current look is. */
export const namesAnyPart = (text: string): boolean => partsOf(text).length > 0;

/**
 * The look `current` becomes from the words in `text`. Naming the panda
 * without a colour makes it snow; naming a panda-only part (snow, ink,
 * bamboo) brings the panda kit with it.
 */
export function lookFromWords(text: string, current: CharacterLook): CharacterLook {
  const parts = partsOf(text);
  const namesHue = parts.some((p) => 'hue' in p);
  const next: CharacterLook = { ...current };
  for (const part of parts) {
    Object.assign(next, part);
    if ('kit' in part && !namesHue && !isPandaHue(next.hue)) next.hue = 'snow';
  }
  if ((isPandaHue(next.hue) || isPandaAccessory(next.accessory)) && next.kit !== 'panda') next.kit = 'panda';
  return next;
}
