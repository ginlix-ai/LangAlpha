import type { UserPreferences } from '../types/api';
import { otherPreferencePatch, readOtherPreference } from './otherPreference';

/** `other_preference.claude_sign_in_retired`: set by the migration that
 *  removed the Claude sign-in, for each user who had one stored. */
const RETIRED_KEY = 'claude_sign_in_retired';

export function readClaudeSignInRetired(prefs: UserPreferences | null | undefined): boolean {
  return readOtherPreference(prefs, RETIRED_KEY) === true;
}

/** Null deletes the key on the server, so the notice shows once. */
export function claudeSignInRetiredSeenPatch(): Partial<UserPreferences> {
  return otherPreferencePatch(RETIRED_KEY, null);
}
