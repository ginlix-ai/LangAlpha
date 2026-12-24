/**
 * The character's colours, as references to their tokens in
 * `styles/tokens.css` (`--color-bot-*`). Written out in full rather than built
 * from the hue's name, so every reference is one the token check can read.
 */
import type { BotHue } from './look';

export interface HueFill {
  /** The body. */
  base: string;
  /** Its edge (snow), the orb's ring, the beanie. */
  shade: string;
  /** Highlights: the antenna's bulb, a beanie's band, the spark. */
  light: string;
}

export const HUE_FILL: Record<BotHue, HueFill> = {
  teal: { base: 'var(--color-bot-teal)', shade: 'var(--color-bot-teal-shade)', light: 'var(--color-bot-teal-light)' },
  blue: { base: 'var(--color-bot-blue)', shade: 'var(--color-bot-blue-shade)', light: 'var(--color-bot-blue-light)' },
  violet: { base: 'var(--color-bot-violet)', shade: 'var(--color-bot-violet-shade)', light: 'var(--color-bot-violet-light)' },
  rose: { base: 'var(--color-bot-rose)', shade: 'var(--color-bot-rose-shade)', light: 'var(--color-bot-rose-light)' },
  clay: { base: 'var(--color-bot-clay)', shade: 'var(--color-bot-clay-shade)', light: 'var(--color-bot-clay-light)' },
  ochre: { base: 'var(--color-bot-ochre)', shade: 'var(--color-bot-ochre-shade)', light: 'var(--color-bot-ochre-light)' },
  moss: { base: 'var(--color-bot-moss)', shade: 'var(--color-bot-moss-shade)', light: 'var(--color-bot-moss-light)' },
  graphite: { base: 'var(--color-bot-graphite)', shade: 'var(--color-bot-graphite-shade)', light: 'var(--color-bot-graphite-light)' },
  snow: { base: 'var(--color-bot-snow)', shade: 'var(--color-bot-snow-shade)', light: 'var(--color-bot-snow-light)' },
  ink: { base: 'var(--color-bot-ink)', shade: 'var(--color-bot-ink-shade)', light: 'var(--color-bot-ink-light)' },
};

export const INK = {
  eye: 'var(--color-bot-eye)',
  eyeLight: 'var(--color-bot-eye-light)',
  glint: 'var(--color-bot-glint)',
  gear: 'var(--color-bot-gear)',
  patch: 'var(--color-bot-patch)',
  patchEdge: 'var(--color-bot-patch-edge)',
  snow: 'var(--color-bot-snow)',
  snowEdge: 'var(--color-bot-snow-edge)',
  holly: 'var(--color-bot-holly)',
  hollyShade: 'var(--color-bot-holly-shade)',
  leaf: 'var(--color-bot-leaf)',
  leafLight: 'var(--color-bot-leaf-light)',
  leafStem: 'var(--color-bot-leaf-stem)',
  bamboo: 'var(--color-bot-bamboo)',
  bambooNode: 'var(--color-bot-bamboo-node)',
  ground: 'var(--color-bot-ground)',
  zz: 'var(--color-text-tertiary)',
} as const;
