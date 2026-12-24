/**
 * The first path segments `App.tsx` routes ahead of the app shell, and the
 * one the shell takes before any section (the welcome flow). A pack's route
 * section of one of these names would never be reached, so `lib/appRoutes`
 * refuses it at load. `__tests__/appPaths.test.ts` fails when `App.tsx`
 * routes a segment this list lacks.
 */
export const APP_PATH_SEGMENTS = [
  // The entry where it is not the host root, and the old entry where it is.
  'app',
  'callback',
  'auth',
  'reset-password',
  's',
  'a',
  'privacy',
  'legal',
  'setup',
  'desktop',
  'welcome',
] as const;
