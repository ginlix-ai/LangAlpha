import packParts from 'virtual:packs/onboarding';
import { mergeSlot } from '@/packs/merge';
import { offeredParts, perOffered } from '@/packs/offered';
import type { AnnouncementDef } from './types';

/**
 * Feature announcements that drive the versioned "What's New" modal. Adding one
 * = an entry here or in a pack's onboarding slot (`announcements`) + i18n keys
 * under `onboarding.announce.*`.
 *
 * Versioning is CalVer `YYYY.MM.DD[.N]`, reserved for large features — routine
 * releases add no entry and the version stands still. `releaseVersion` is simply
 * the date the feature ships (matching the GitHub release tag minus the `v`
 * when one exists, but no tag is required). A new entry must be strictly newer
 * than the current max across this array — that max is the app's announcement
 * version (`latestReleaseVersion`), which `ensureFirstRun` stamps on new users.
 */
const BASE_ANNOUNCEMENTS: AnnouncementDef[] = [];

/** Base's announcements and those of the packs offered. */
export const announcementsFor = perOffered((offered) => mergeSlot(
  'announcements',
  BASE_ANNOUNCEMENTS,
  offeredParts(packParts, offered).flatMap(({ pack, part }) => (part.announcements ?? []).map((entry) => ({ pack, place: 'end' as const, entry }))),
  (announcement) => announcement.key,
));

export const ANNOUNCEMENTS: AnnouncementDef[] = announcementsFor();
