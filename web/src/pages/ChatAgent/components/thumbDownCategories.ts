import chatParts from 'virtual:packs/chat';
import { mergeSlot } from '@/packs/merge';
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

export const ISSUE_CATEGORIES: readonly IssueCategory[] = mergeSlot(
  'thumbs-down categories',
  BASE_CATEGORIES,
  chatParts.flatMap(({ pack, part }) =>
    (part.issueCategories ?? []).map(({ place, ...entry }) => ({ pack, place, entry })),
  ),
  (category) => category.key,
);
