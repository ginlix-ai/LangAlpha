import type { UserPreferences } from '../types/api';
import { otherPreferencePatch, readOtherPreference } from './otherPreference';

/** The profiles for how long the user's hosted computers stay up unused,
 *  shortest first. The server's idle stop reads the same key. */
export const READINESS = ['saver', 'balanced', 'ready'] as const;
export type Readiness = (typeof READINESS)[number];

const READINESS_KEY = 'computer_readiness';

/** `other_preference.computer_readiness`; anything else reads as 'balanced'. */
export function readReadiness(prefs: UserPreferences | null | undefined): Readiness {
  const value = readOtherPreference(prefs, READINESS_KEY);
  return value === 'saver' || value === 'ready' ? value : 'balanced';
}

/** The default is stored as no key at all. */
export function readinessPatch(next: Readiness): Partial<UserPreferences> {
  return otherPreferencePatch(READINESS_KEY, next === 'balanced' ? null : next);
}
