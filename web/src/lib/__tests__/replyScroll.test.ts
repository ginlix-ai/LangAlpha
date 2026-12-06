// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { UserPreferences } from '@/types/api';
import { readReplyScroll } from '../replyScroll';

const prefs = (other: Record<string, unknown>) => ({ other_preference: other }) as unknown as UserPreferences;

describe('readReplyScroll', () => {
  it('stays put for an account that never chose', () => {
    expect(readReplyScroll(null)).toBe('stay');
    expect(readReplyScroll(prefs({}))).toBe('stay');
    expect(readReplyScroll(prefs({ reply_scroll: 'sideways' }))).toBe('stay');
  });

  it('reads each saved choice', () => {
    for (const choice of ['stay', 'follow', 'follow_start'] as const) {
      expect(readReplyScroll(prefs({ reply_scroll: choice }))).toBe(choice);
    }
  });

  // "Show the start of the reply" was chosen while the view always followed,
  // so it is kept whole: follow, then the start.
  it('keeps an older choice of where a finished reply lands', () => {
    expect(readReplyScroll(prefs({ turn_end_scroll: 'reply_start' }))).toBe('follow_start');
    expect(readReplyScroll(prefs({ turn_end_scroll: 'bottom' }))).toBe('stay');
  });

  it('prefers a choice made since over the older one', () => {
    expect(readReplyScroll(prefs({ reply_scroll: 'stay', turn_end_scroll: 'reply_start' }))).toBe('stay');
    expect(readReplyScroll(prefs({ reply_scroll: 'follow', turn_end_scroll: 'reply_start' }))).toBe('follow');
  });
});
