import type { UserPreferences } from '../types/api';
import { otherPreferencePatch, readOtherPreference } from './otherPreference';

/** Where the transcript goes as a reply the reader asked for comes in: stay
 *  where the reader is once the reply outgrows the view and offer the jump to
 *  its end (the default), keep its end in view, or keep its end in view and
 *  bring the start of the reply under the viewport top once it finishes. */
export type ReplyScroll = 'stay' | 'follow' | 'follow_start';

const REPLY_SCROLL_KEY = 'reply_scroll';
/** The choice of where a finished reply lands, from when the view always
 *  followed. Read for an account with no `reply_scroll`, never written. */
const TURN_END_SCROLL_KEY = 'turn_end_scroll';

const CHOICES: readonly unknown[] = ['stay', 'follow', 'follow_start'] satisfies readonly ReplyScroll[];

/** `other_preference.reply_scroll`. An account that only ever chose
 *  `turn_end_scroll: 'reply_start'` keeps it as 'follow_start'; anything else
 *  reads as 'stay'. */
export function readReplyScroll(prefs: UserPreferences | null | undefined): ReplyScroll {
  const saved = readOtherPreference(prefs, REPLY_SCROLL_KEY);
  if (CHOICES.includes(saved)) return saved as ReplyScroll;
  return readOtherPreference(prefs, TURN_END_SCROLL_KEY) === 'reply_start' ? 'follow_start' : 'stay';
}

export function replyScrollPatch(next: ReplyScroll): Partial<UserPreferences> {
  return otherPreferencePatch(REPLY_SCROLL_KEY, next);
}
