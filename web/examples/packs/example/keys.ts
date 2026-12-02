/**
 * The reading list's query keys, so a removal refreshes every read of it. A
 * module of their own because the shell's feed handler reads them, and what
 * the shell imports loads with the app rather than with the page.
 */
export const readingListKeys = {
  all: ['example', 'readingList'] as const,
  list: () => [...readingListKeys.all, 'list'] as const,
};
