/**
 * A bot's profile, tone and tool switches as the settings page and the New
 * bot dialog read them. Profile and tool word names come from the server
 * (`GET /bots/options`), and their words from copy keyed by the name, so a
 * pack's profile and words are labelled by the pack's own copy.
 */
import type { TFunction } from 'i18next';
import { BOT_TONES, type BotOptions, type BotProfileOption, type BotSettings, type BotTone, type BotTools, type BotToolSwitch } from '@/types/bots';

/** The base's own profile: the agent with no pack's parts. */
export const GENERAL_PROFILE = 'general';

export { BOT_TONES };

/** `market_data` reads as `Market data`: what shows where copy has no words. */
export function titleCased(name: string): string {
  const words = name.replace(/[_-]+/g, ' ').trim();
  return words ? words[0].toLocaleUpperCase() + words.slice(1) : name;
}

export function profileLabel(name: string, t: TFunction): string {
  return t(`bots:profiles.${name}.label`, { defaultValue: titleCased(name) });
}

export function profileDesc(name: string, t: TFunction): string {
  return t(`bots:profiles.${name}.desc`, { defaultValue: '' });
}

export function toolWordLabel(word: string, t: TFunction): string {
  return t(`bots:tools.words.${word}.label`, { defaultValue: titleCased(word) });
}

export function toolWordDesc(word: string, t: TFunction): string {
  return t(`bots:tools.words.${word}.desc`, { defaultValue: '' });
}

export function toolSwitchLabel(name: BotToolSwitch, t: TFunction): string {
  return t(`bots:tools.switches.${name}.label`, { defaultValue: titleCased(name) });
}

export function toolSwitchDesc(name: BotToolSwitch, t: TFunction): string {
  return t(`bots:tools.switches.${name}.desc`, { defaultValue: '' });
}

/** The profile a bot with `profile` set (or not) runs under here, as the
 *  server picks it: the saved one, else (none saved) the default. A saved
 *  one this server no longer runs runs as General, and the server reports it
 *  so. Null only until the options are read. */
export function effectiveProfile(options: BotOptions | undefined, profile: string | null | undefined): BotProfileOption | null {
  if (!options) return null;
  return options.profiles.find((p) => p.name === profile)
    ?? options.profiles.find((p) => p.name === options.default_profile)
    ?? null;
}

/** What to save for a profile pick: none for the deployment's default. */
export function profileValue(options: BotOptions | undefined, name: string): string | null {
  return name === options?.default_profile ? null : name;
}

/** The switches the Tools section shows for a profile, each on or off. */
export interface ToolSwitches {
  words: { word: string; on: boolean }[];
  switches: { name: BotToolSwitch; on: boolean }[];
}

/** The section's switches for `profile` from what is saved: each on unless
 *  saved off. */
export function toolSwitches(profile: BotProfileOption, tools: BotTools | null | undefined): ToolSwitches {
  const wordsOff = tools?.words_off ?? [];
  const switchesOff = tools?.switches_off ?? [];
  return {
    words: profile.tool_words.map((word) => ({ word, on: !wordsOff.includes(word) })),
    switches: profile.switches.map((name) => ({ name, on: !switchesOff.includes(name) })),
  };
}

/** A switch turned on or off. */
export type ToolChange = { word: string; on: boolean } | { switch: BotToolSwitch; on: boolean };

function turned(off: readonly string[] | null | undefined, name: string, on: boolean): string[] {
  const rest = (off ?? []).filter((n) => n !== name);
  return on ? rest : [...rest, name];
}

/**
 * The `tools` value to save once `change` is made: only what is off, null
 * with nothing off. A name off that the bot's profile does not have stays
 * off, so it holds again when the bot goes back to a profile with it.
 */
export function nextTools(tools: BotTools | null | undefined, change: ToolChange): BotTools | null {
  const words_off = 'word' in change ? turned(tools?.words_off, change.word, change.on) : [...(tools?.words_off ?? [])];
  const switches_off = 'switch' in change ? turned(tools?.switches_off, change.switch, change.on) : [...(tools?.switches_off ?? [])];
  const next: BotTools = {};
  if (words_off.length) next.words_off = words_off;
  if (switches_off.length) next.switches_off = switches_off;
  return Object.keys(next).length > 0 ? next : null;
}

/** The saved tone, or null for none. */
export function botTone(settings: BotSettings): BotTone | null {
  return settings.tone && BOT_TONES.includes(settings.tone) ? settings.tone : null;
}
