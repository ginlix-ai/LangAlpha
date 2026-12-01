import chatParts from 'virtual:packs/chat';
import { offeredSlot, type OfferedPacks } from '@/packs/offered';
import type { IssueCategory } from '@/packs/slots/chat';

// The value is what the rating stores and the team's report lists, so it stays
// English and stable; the label is the user's language.
const BASE_CATEGORIES: readonly IssueCategory[] = [
  { value: 'Incorrect data or numbers', key: 'incorrectData' },
  { value: 'Outdated information', key: 'outdated' },
  { value: 'Flawed analysis', key: 'flawedAnalysis' },
  { value: 'Missing risk factors', key: 'missingRisks' },
  { value: 'Code execution errors', key: 'codeErrors' },
  { value: "Didn't follow instructions", key: 'ignoredInstructions' },
  { value: 'Incomplete research', key: 'incomplete' },
  { value: 'Too slow', key: 'tooSlow' },
];

/** The reasons the dialog offers with these packs offered. */
export const issueCategoriesFor: (offered?: OfferedPacks) => readonly IssueCategory[] = offeredSlot<IssueCategory>(
  'thumbs-down categories',
  BASE_CATEGORIES,
  chatParts.flatMap(({ pack, part }) =>
    (part.issueCategories ?? []).map(({ place, ...entry }) => ({ pack, place, entry })),
  ),
  (category) => category.key,
);

/** Every reason of base and the build's packs, which a rating already sent may name. */
export const ISSUE_CATEGORIES: readonly IssueCategory[] = issueCategoriesFor();
