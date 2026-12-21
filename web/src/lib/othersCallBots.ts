import type { AccountPolicy, RuleSetter, UserPreferences } from '../types/api';
import { otherPreferencePatch, readOtherPreference } from './otherPreference';

const OTHERS_CALL_KEY = 'others_may_call_my_bots';
/** The rule that lets an organization or the deployment keep everyone's bots
 *  to their owners. The server leaves it out of the policy's body and names
 *  it in `set_by` only while it restricts. */
export const OTHERS_MAY_CALL_RULE = 'bots.others_may_call';

/** `other_preference.others_may_call_my_bots`: whether others in a group chat
 *  may call the user's bots there, on the user's credits. Absent means off,
 *  as the server reads it, so only an explicit true is on. */
export function readOthersCallBots(prefs: UserPreferences | null | undefined): boolean {
  return readOtherPreference(prefs, OTHERS_CALL_KEY) === true;
}

/** Off deletes the key (null), since absent already means off. */
export function othersCallBotsPatch(next: boolean): Partial<UserPreferences> {
  return otherPreferencePatch(OTHERS_CALL_KEY, next ? true : null);
}

/** Who keeps others from calling the user's bots, or null while nothing
 *  does (a server that sends no rules included). */
export function othersCallBotsDeniedBy(policy: AccountPolicy | null): RuleSetter | null {
  return policy?.set_by?.[OTHERS_MAY_CALL_RULE] ?? null;
}
