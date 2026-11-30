import type { UserPreferences } from '../types/api';
import { otherPreferencePatch, readOtherPreference } from './otherPreference';

/** What the transcript does once a reply the reader asked for outgrows the
 *  view: stay where the reader is and offer the jump to the end (the
 *  default), or keep its end in view. */
export type ReplyScroll = 'follow' | 'stay';

const REPLY_SCROLL_KEY = 'reply_scroll';

/** `other_preference.reply_scroll`; anything but 'follow' reads as 'stay'. */
export function readReplyScroll(prefs: UserPreferences | null | undefined): ReplyScroll {
  return readOtherPreference(prefs, REPLY_SCROLL_KEY) === 'follow' ? 'follow' : 'stay';
}

export function replyScrollPatch(next: ReplyScroll): Partial<UserPreferences> {
  return otherPreferencePatch(REPLY_SCROLL_KEY, next);
}
