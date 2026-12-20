/**
 * What a bot looks like, as `bot.settings.avatar` stores it: a character put
 * together from parts, or the person's own photo. The parts are closed lists
 * the server validates too (`src/server/models/bot.py`), and the panda kit's
 * own parts (snow and ink, bamboo) are only valid with that kit.
 */

export const BOT_SHAPES = ['pebble', 'bean', 'drop', 'capsule', 'block', 'cloud', 'gem', 'tri'] as const;
/** Every kit's colours. */
export const BOT_STANDARD_HUES = ['teal', 'blue', 'violet', 'rose', 'clay', 'ochre', 'moss', 'graphite'] as const;
/** The panda kit adds these two. */
export const BOT_PANDA_HUES = ['snow', 'ink'] as const;
export const BOT_HUES = [...BOT_STANDARD_HUES, ...BOT_PANDA_HUES] as const;
export const BOT_EYES = ['dots', 'strokes', 'ovals', 'calm'] as const;
/** Keep the name hash stable when adding seasonal accessories. */
export const BOT_SEEDED_ACCESSORIES = [
  'none', 'glasses', 'headphones', 'antenna', 'sprout', 'beanie', 'cap', 'bowtie', 'spark',
] as const;
export const BOT_STANDARD_ACCESSORIES = [...BOT_SEEDED_ACCESSORIES, 'santa'] as const;
/** The panda kit adds this one. */
export const BOT_PANDA_ACCESSORIES = ['bamboo'] as const;
export const BOT_ACCESSORIES = [...BOT_STANDARD_ACCESSORIES, ...BOT_PANDA_ACCESSORIES] as const;
export const BOT_KITS = ['standard', 'panda'] as const;

export type BotShape = (typeof BOT_SHAPES)[number];
export type BotHue = (typeof BOT_HUES)[number];
export type BotEyes = (typeof BOT_EYES)[number];
export type BotAccessory = (typeof BOT_ACCESSORIES)[number];
export type BotKit = (typeof BOT_KITS)[number];

export interface CharacterLook {
  kind: 'character';
  shape: BotShape;
  hue: BotHue;
  eyes: BotEyes;
  accessory: BotAccessory;
  /** Off draws the body alone, like a coloured dot. */
  face: boolean;
  kit: BotKit;
}

export interface PhotoLook {
  kind: 'photo';
  url: string;
}

export type BotLook = CharacterLook | PhotoLook;

/**
 * What the character is doing. The first nine are what a bot shows (the
 * studio's state strip); `still` is a bot at rest outside its own chat, and
 * `hello` the one hop it gives as the pointer reaches it.
 */
export const BOT_SHOWN_STATES = [
  'idle', 'thinking', 'working', 'waiting', 'done', 'listening', 'speaking', 'sleeping', 'blocked',
] as const;
export const BOT_CHARACTER_STATES = [...BOT_SHOWN_STATES, 'still', 'hello', 'searching', 'reading', 'coding'] as const;
export type BotCharacterState = (typeof BOT_CHARACTER_STATES)[number];

const isIn = <T extends string>(list: readonly T[], value: unknown): value is T =>
  typeof value === 'string' && (list as readonly string[]).includes(value);

export const isPandaHue = (hue: BotHue) => isIn(BOT_PANDA_HUES, hue);
export const isPandaAccessory = (accessory: BotAccessory) => isIn(BOT_PANDA_ACCESSORIES, accessory);

/** The colours and accessories a kit offers, in the order the studio lists them. */
export function huesFor(kit: BotKit): readonly BotHue[] {
  return kit === 'panda' ? BOT_HUES : BOT_STANDARD_HUES;
}
export function accessoriesFor(kit: BotKit): readonly BotAccessory[] {
  return kit === 'panda' ? BOT_ACCESSORIES : BOT_STANDARD_ACCESSORIES;
}

/** A look switched to another kit: leaving the panda kit drops its own parts. */
export function withKit(look: CharacterLook, kit: BotKit): CharacterLook {
  if (look.kit === kit) return look;
  if (kit === 'panda') return { ...look, kit, hue: 'snow' };
  return {
    ...look,
    kit,
    hue: isPandaHue(look.hue) ? 'teal' : look.hue,
    accessory: isPandaAccessory(look.accessory) ? 'none' : look.accessory,
  };
}

/** FNV-1a over the string, the hash every seeded pick is made from. */
export function lookHash(text: string): number {
  let h = 2166136261;
  for (const ch of text) h = Math.imul(h ^ ch.charCodeAt(0), 16777619);
  return h >>> 0;
}

const pick = <T>(name: string, key: string, list: readonly T[]): T =>
  list[lookHash(`${name.toLowerCase()}|${key}`) % list.length];

/**
 * The look a name gets before anyone chooses one. Each part is hashed from the
 * name on its own, so a name always draws the same bot; the colour comes from
 * those the person's other bots use least (`takenHues`), so a new bot stands
 * apart from the ones beside it in the sidebar.
 */
export function seededLook(name: string, takenHues: readonly string[] = []): CharacterLook {
  const uses = (hue: string) => takenHues.filter((taken) => taken === hue).length;
  const least = Math.min(...BOT_STANDARD_HUES.map(uses));
  const free = BOT_STANDARD_HUES.filter((hue) => uses(hue) === least);
  return {
    kind: 'character',
    shape: pick(name, 'shape', BOT_SHAPES),
    hue: pick(name, 'hue', free),
    eyes: pick(name, 'eyes', BOT_EYES),
    accessory: pick(name, 'acc', BOT_SEEDED_ACCESSORIES),
    face: true,
    kit: 'standard',
  };
}

/**
 * A stored look as the app can draw it, or null for none: the one gate
 * between stored data and the drawing, which takes only a valid look. Stored
 * data may be older or newer than this build, so each part it does not know,
 * or that its kit does not offer, falls back to that part of the name's own
 * look (`seededLook`) rather than failing the row. The name's look keeps to
 * the parts every kit offers, so a fallback is valid whatever the kit.
 */
export function readLook(raw: unknown, name: string): BotLook | null {
  if (!raw || typeof raw !== 'object') return null;
  const value = raw as Record<string, unknown>;
  if (value.kind === 'photo') return typeof value.url === 'string' && value.url ? { kind: 'photo', url: value.url } : null;
  const seed = seededLook(name);
  const part = <T extends string>(list: readonly T[], stored: unknown, seeded: T): T => (isIn(list, stored) ? stored : seeded);
  const kit = part(BOT_KITS, value.kit, seed.kit);
  return {
    kind: 'character',
    shape: part(BOT_SHAPES, value.shape, seed.shape),
    hue: part(huesFor(kit), value.hue, seed.hue),
    eyes: part(BOT_EYES, value.eyes, seed.eyes),
    accessory: part(accessoriesFor(kit), value.accessory, seed.accessory),
    face: typeof value.face === 'boolean' ? value.face : seed.face,
    kit,
  };
}

/** A random look in the same kit, with the same face setting: the studio's Shuffle. */
export function shuffledLook(current: CharacterLook, random: () => number = Math.random): CharacterLook {
  const any = <T>(list: readonly T[]): T => list[Math.floor(random() * list.length)];
  return {
    ...current,
    shape: any(BOT_SHAPES),
    hue: any(huesFor(current.kit)),
    eyes: any(BOT_EYES),
    accessory: any(accessoriesFor(current.kit)),
  };
}
