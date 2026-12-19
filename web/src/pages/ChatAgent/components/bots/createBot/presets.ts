/**
 * The New bot dialog's presets: a few starting points above the description,
 * the base's own and one for each other profile the server offers. A preset
 * only fills fields (the description, profile, tone, tools and a hint for
 * the look); nothing stores which one was picked.
 */
import type { TFunction } from 'i18next';
import type { BotAccessory } from '@/components/botCharacter/look';
import type { BotOptions, BotTone } from '@/types/bots';
import { GENERAL_PROFILE, profileLabel, profileValue } from '@/pages/Bots/botBrief';
import type { BotSetup } from './draft';

export interface BotPreset {
  id: string;
  label: string;
  /** The description it starts the box with. */
  starter: string;
  /** The profile it builds the bot from, by name. */
  profile: string;
  tone: BotTone | null;
  /** The profile's tool words it keeps on, when not all of them. */
  keepWords?: readonly string[];
  /** The accessory the bot's look starts with; none keeps the name's. */
  accessory?: BotAccessory;
}

/** What a preset asks of its profile and tools, read against the options. */
export type PresetIntent = Pick<BotPreset, 'profile' | 'keepWords'>;

/** What a preset fills in once the server's options say what its profile
 *  is here: the profile to save (null for the default) and what is off. */
export type PresetSetup = Pick<BotSetup, 'profile' | 'tools'>;

const BASE_PRESETS: readonly Omit<BotPreset, 'label' | 'starter'>[] = [
  { id: 'general', profile: GENERAL_PROFILE, tone: 'brief', accessory: 'headphones' },
  { id: 'writer', profile: GENERAL_PROFILE, tone: 'warm', keepWords: ['web'], accessory: 'sprout' },
  { id: 'researcher', profile: GENERAL_PROFILE, tone: 'formal', accessory: 'glasses' },
];

/**
 * The presets: the base's own, which need no options to show, then one per
 * other profile the server offers. What a preset's profile and
 * tools come to is read against the options (`presetSetup`), so one picked
 * before they arrive waits for them rather than guessing the default.
 */
export function botPresets(options: BotOptions | undefined, t: TFunction): BotPreset[] {
  const base = BASE_PRESETS.map((p): BotPreset => ({
    ...p,
    label: t(`bots:create.presets.${p.id}.label`),
    starter: t(`bots:create.presets.${p.id}.starter`),
  }));
  const others = (options?.profiles ?? [])
    .filter((p) => p.name !== GENERAL_PROFILE)
    .map((p): BotPreset => ({
      id: `profile-${p.name}`,
      label: t(`bots:profiles.${p.name}.preset`, { defaultValue: profileLabel(p.name, t) }),
      starter: t(`bots:profiles.${p.name}.starter`, { defaultValue: '' }),
      profile: p.name,
      tone: null,
    }));
  return [...base, ...others];
}

/** The profile and tools `preset` comes to on this server. */
export function presetSetup(preset: PresetIntent, options: BotOptions): PresetSetup {
  const profile = options.profiles.find((p) => p.name === preset.profile);
  const keep = preset.keepWords;
  const wordsOff = profile && keep ? profile.tool_words.filter((w) => !keep.includes(w)) : [];
  return {
    profile: profile ? profileValue(options, profile.name) : null,
    tools: wordsOff.length ? { words_off: wordsOff } : null,
  };
}
