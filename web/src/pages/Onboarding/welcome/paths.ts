/**
 * Where a welcome flow lives, and the URLs that open it. Kept apart from the
 * flow, which a pack adds (`onboarding.welcome`), so the eager code that links to it
 * (the shell, the onboarding provider, the connect landing) never pulls the
 * flow itself onto the first load.
 */

export const WELCOME_PATH = '/welcome';

/** The router state setup arrives with: the flow fades in and writes its
 *  first line, where a reload or a link opens on it standing. */
export const FROM_SETUP = { fromSetup: true } as const;
export const cameFromSetup = (state: unknown) => (state as { fromSetup?: unknown } | null)?.fromSetup === true;

/** The query parameter that opens the flow on one screen. Read once, on
 *  mount: the brokerage sign-in comes back to the URL it was given. */
export const WELCOME_STEP_PARAM = 'step';

/**
 * The parameter the brokerage sheet used to open on, before this flow
 * replaced it. Links and sign-ins started from an older build still carry it,
 * so the shell sends them on to the flow's brokerage screen, or to the opening
 * page in a build without the flow.
 */
const LEGACY_PARAM = 'onboarding';
const LEGACY_VALUE = 'connect';

export function isLegacyOnboardingSearch(search: string): boolean {
  return new URLSearchParams(search).get(LEGACY_PARAM) === LEGACY_VALUE;
}

/** The legacy URL rewritten onto the flow, keeping whatever else it carries
 *  (a sign-in's callback answer among it) for the reader that wants it. */
export function legacyOnboardingTarget(search: string): string {
  const params = new URLSearchParams(search);
  params.delete(LEGACY_PARAM);
  params.set(WELCOME_STEP_PARAM, 'brokerage');
  return `${WELCOME_PATH}?${params}`;
}
