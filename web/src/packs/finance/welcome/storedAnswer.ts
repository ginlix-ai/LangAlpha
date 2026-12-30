/**
 * The saved answers as Settings lists them. Apart from `profile.ts`, which the
 * chat loads too: only Settings has the `settings` copy these names are in.
 */
import type { TFunction } from 'i18next';
import { PROFILE_FIELDS, PROFILE_KEYS, answerLabels, type ProfileKey, type ProfileSection } from './profile';

/** The stored keys no question asks, each with the answer whose words its
 *  values share: what the user has traded is on the instruments' list, and the
 *  rest are free text the old interview saved. */
const UNASKED_KEYS = new Map<string, ProfileKey | null>([
  ['risk_preference.risk_tolerance', null],
  ['investment_preference.familiar_instruments', 'instruments'],
  ['investment_preference.holding_period', null],
  ['investment_preference.company_interest', null],
  ['investment_preference.analysis_focus', null],
]);

/**
 * One key of a stored section as the user reads it: its name, and its values
 * in the words their cards print. A row also holds what no card can word (a
 * value from before the key had a list, a key the agent added), and that
 * shows as it was written rather than not at all.
 */
export function storedAnswer(
  t: TFunction,
  section: ProfileSection,
  storedKey: string,
  value: unknown,
): { label: string; values: string[] } {
  const path = `${section}.${storedKey}`;
  const asked = PROFILE_KEYS.find((key) => `${PROFILE_FIELDS[key].section}.${PROFILE_FIELDS[key].key}` === path);
  const known = asked !== undefined || UNASKED_KEYS.has(path);
  const wordedAs = asked ?? UNASKED_KEYS.get(path);
  const items: unknown[] = Array.isArray(value) ? value : [value];
  return {
    label: known
      ? t(`settings:investingFields.${storedKey}`)
      : storedKey.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase()),
    values: items.flatMap((item) => {
      if (item == null) return [];
      const words = wordedAs ? itemLabels(t, wordedAs, item) : [];
      if (words.length > 0) return words;
      const written = typeof item === 'object' ? JSON.stringify(item) : String(item).trim();
      return written ? [written] : [];
    }),
  };
}

/** One stored value in its card's words, none when no card offers it: read as
 *  the whole answer, then as one pick of a list. */
function itemLabels<K extends ProfileKey>(t: TFunction, key: K, item: unknown): string[] {
  const { read } = PROFILE_FIELDS[key];
  const whole = answerLabels(t, key, read.parse(item));
  return whole.length > 0 ? whole : answerLabels(t, key, read.parse([item]));
}
