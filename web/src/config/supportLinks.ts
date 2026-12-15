/**
 * Where a build sends a user who needs more than the app gives them: the plan
 * page of the account portal, the first support address, and the privacy
 * policy. All are deployment configuration, so each is null when the build
 * sets none, and the plan page only exists in platform mode.
 */
import { isPlatformMode } from './hostMode';

/**
 * The account portal's base, from `VITE_PLATFORM_URL`: a path on this origin or
 * an absolute URL, with no trailing slash. Null outside platform mode, where the
 * portal does not exist even if the variable is set, and for a platform build
 * that sets it empty: one that signs people in but runs no portal of its own.
 */
export const PLATFORM_URL: string | null = isPlatformMode
  ? productPage(import.meta.env.VITE_PLATFORM_URL, '/account')
  : null;

/** A page of the account portal, by its path (`plans`, `integrations`); null
 *  where there is no portal. */
export function consoleUrl(path: string): string | null {
  return PLATFORM_URL && `${PLATFORM_URL}/${path}`;
}

export const PLAN_URL: string | null = consoleUrl('plans');

export const INTEGRATIONS_URL: string | null = consoleUrl('integrations');

/** The hosted onboarding questions; null where this app asks them. */
export const ONBOARDING_USE_URL: string | null = consoleUrl('onboarding/use');

export const SUPPORT_EMAIL: string | null =
  (import.meta.env.VITE_CONTACT_EMAILS ?? '')
    .split(',')
    .map((email) => email.trim())
    .find(Boolean) ?? null;

/**
 * A product page from its variable: the product's default where the build
 * sets none, and none where the variable is set and empty, which is how a
 * product without that page says so (`scripts/product-env.mjs`).
 */
function productPage(value: string | undefined, fallback: string): string | null {
  return value === undefined ? fallback : value.trim() || null;
}

/** Where to get the desktop app, from `VITE_DOWNLOAD_URL`, or null for a product with no download page. The page
 *  offers both editions, the hosted one and the one that connects to a self-hosted server, so one link serves
 *  every build. */
export const DESKTOP_DOWNLOAD_URL: string | null = productPage(import.meta.env.VITE_DOWNLOAD_URL, 'https://langalpha.ai/download');

/** The documentation site, from `VITE_DOCS_URL`, or null for a product with none: getting started,
 *  self-hosting, the CLI and the concepts behind the app. The app links pages under it by their paths there
 *  (`/changelog/`). */
export const DOCS_URL: string | null = productPage(import.meta.env.VITE_DOCS_URL, 'https://docs.langalpha.ai');

/** The docs page that weighs the hosted platform against a self-hosted install. */
export const HOSTED_OR_SELF_HOSTED_URL: string | null = DOCS_URL && `${DOCS_URL}/get-started/hosted-or-self-hosted/`;

/** The portal's support page, where the contact channels live behind sign-in. Null unless the build sets
 *  `VITE_SUPPORT_CONTACT_ENABLED=true` in platform mode, so the Help menu offers it only where a channel is open. */
export const SUPPORT_URL: string | null =
  import.meta.env.VITE_SUPPORT_CONTACT_ENABLED === 'true' ? consoleUrl('support/contact') : null;

export const PRIVACY_URL: string | null = import.meta.env.VITE_PRIVACY_URL || null;
