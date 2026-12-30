import * as z from 'zod/mini';
import { readSavedJson } from '@/lib/savedJson';
import { safeLocalStorage } from '@/lib/utils';
import { OnboardingPrefsSchema } from './onboardingPrefsSchema';
import { ONBOARDING_PREFS_VERSION, type OnboardingPrefs } from './types';

/**
 * Non-authoritative localStorage projection of the server prefs, read
 * synchronously before the prefs GET resolves. Invariant: it can only
 * SUPPRESS a page intro (already seen), never trigger one — so a stale
 * mirror can at worst delay a popup, never spuriously launch it.
 *
 * Keyed per user: on a shared browser, user B must not inherit user A's
 * seen-state (logout clears the query cache but not localStorage). A falsy
 * userId is a no-op/null read — suppress-only means that's always safe.
 */

// Versioned with the prefs shape: bumping ONBOARDING_PREFS_VERSION changes the
// key, so a stale mirror from an older shape is silently ignored (read as null)
// rather than mis-suppressing — safe because the mirror is suppress-only.
const MIRROR_KEY_PREFIX = `langalpha-onboarding-v${ONBOARDING_PREFS_VERSION}`;

function mirrorKey(userId: string): string {
  return `${MIRROR_KEY_PREFIX}:${userId}`;
}

// Only pageIntrosSeen is read today; the two others are mirrored for a future
// anti-flash gate on What's-New. Don't treat them as load-bearing.
const mirrorSchema = z.pick(OnboardingPrefsSchema, {
  pageIntrosSeen: true,
  lastSeenReleaseVersion: true,
  firstRunAt: true,
});
export type OnboardingMirror = z.infer<typeof mirrorSchema>;

export function readMirror(userId: string | null | undefined): OnboardingMirror | null {
  if (!userId) return null;
  return readSavedJson(() => safeLocalStorage.getItem(mirrorKey(userId)), mirrorSchema) ?? null;
}

export function writeMirror(userId: string | null | undefined, prefs: OnboardingPrefs): void {
  if (!userId) return;
  const mirror: OnboardingMirror = {
    pageIntrosSeen: prefs.pageIntrosSeen,
    lastSeenReleaseVersion: prefs.lastSeenReleaseVersion,
    firstRunAt: prefs.firstRunAt,
  };
  safeLocalStorage.setItem(mirrorKey(userId), JSON.stringify(mirror));
}

export function clearMirror(userId: string | null | undefined): void {
  if (!userId) return;
  safeLocalStorage.removeItem(mirrorKey(userId));
}
