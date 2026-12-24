import shellParts from 'virtual:packs/shell';
import { APP_PATH_SEGMENTS } from '@/appPaths';
import { KeyOwners } from '@/packs/merge';
import { BASE_OWNER, PackClash } from '@/packs/types';
import { offeredSlot, type OfferedPacks } from '@/packs/offered';
import type { PackRoute } from '@/packs/slots/shell';

/** The sections base routes; `components/Main/Main.tsx` holds a chunk for each. */
export const BASE_SECTIONS = [
  'chat',
  'automations',
  // The knowledge base page's former addresses, which forward to the Drive.
  'knowledge',
  'library',
  'drive',
  'plugins',
  'settings',
  'connectors',
  // A share link opened in the app; its public pages are `/s/` and `/a/`.
  'shared',
] as const;

export type BaseSection = (typeof BASE_SECTIONS)[number];

/** A section base routes, or one a pack's routes name. */
export type AppSection = BaseSection | (string & {});

/** Each selected pack's routes, with the pack that owns them, in `VITE_PACKS` order. */
export const PACK_ROUTES: readonly (PackRoute & { pack: string })[] = shellParts.flatMap(({ pack, part }) =>
  (part.routes ?? []).map((route) => ({ ...route, pack })),
);

function claimSections(): ReadonlySet<string> {
  const sections = new KeyOwners('route sections');
  const paths = new KeyOwners('route paths');
  for (const section of BASE_SECTIONS) sections.claim(section, BASE_OWNER);
  // What `App.tsx` routes ahead of the shell, where a section of that name would never be reached.
  const entry = import.meta.env.VITE_APP_ENTRY_PATH?.split('/')[1];
  for (const segment of new Set<string>([...APP_PATH_SEGMENTS, ...(entry ? [entry] : [])])) sections.claim(segment, BASE_OWNER);
  for (const { pack, section, paths: routePaths } of PACK_ROUTES) {
    sections.claim(section, pack);
    for (const routePath of routePaths) {
      // A path outside its own section could shadow one base or another pack routes.
      if (routePath.split('/')[1] !== section) {
        throw new PackClash(`route paths: ${pack} routes "${routePath}" outside its section "${section}"`);
      }
      paths.claim(routePath, pack);
    }
  }
  return new Set([...BASE_SECTIONS, ...PACK_ROUTES.map((route) => route.section)]);
}

const SECTIONS = claimSections();

/**
 * The sections the shell warms once idle, in the order the rail lists them,
 * the likeliest next stops first: a pack's only while the server runs it,
 * since only then can a person reach it.
 */
export const warmOrderFor = offeredSlot<AppSection>(
  'warm order',
  ['chat', 'automations', 'plugins', 'settings'] satisfies readonly BaseSection[],
  PACK_ROUTES.flatMap(({ pack, section, warm }) => (warm ? [{ pack, place: warm, entry: section }] : [])),
  (section) => section,
);

/** The app section a router path is in, or null outside the app shell. */
export function appSectionOf(pathname: string): AppSection | null {
  const first = pathname.split('/')[1];
  return SECTIONS.has(first) ? first : null;
}

/** Where the app opens when neither the product nor a pack names a page. */
const CHAT_OPENING = '/chat';

/**
 * The product's page decides over the packs' claims, since it is the one
 * statement that can settle two of them. It is checked when the app loads,
 * where the routes are first known whole.
 */
function opening(): { path: string; pack: string | null } {
  const product = import.meta.env.VITE_OPENING;
  if (product) {
    const section = appSectionOf(product);
    if (section === null) {
      throw new Error(`opening page: the product opens on "${product}" (VITE_OPENING), which no route of this build takes`);
    }
    return { path: product, pack: PACK_ROUTES.find((route) => route.section === section)?.pack ?? null };
  }
  const named = shellParts.filter(({ part }) => part.opening !== undefined);
  if (named.length > 1) {
    throw new PackClash(
      `opening page: claimed by ${named.map(({ pack }) => pack).join(' and ')}; the product's opening (product.opening in config.yaml, VITE_OPENING in the build) picks one`,
    );
  }
  const path = named[0]?.part.opening ?? CHAT_OPENING;
  if (appSectionOf(path) === null) {
    throw new PackClash(`opening page: ${named[0]?.pack} opens on "${path}", which no route takes`);
  }
  return { path, pack: named[0]?.pack ?? null };
}

const OPENING = opening();

/**
 * The page the app opens on, and where an address it does not know goes: the
 * product's page, else the one selected pack's opening, else the chat. At run
 * time read `openingPathFor`, since the server may not run the page's pack.
 */
export const OPENING_PATH = OPENING.path;

/** The page the app opens on with these packs offered: the chat when the opening page's pack is not among them. */
export function openingPathFor(offered: OfferedPacks): string {
  return OPENING.pack === null || offered.has(OPENING.pack) ? OPENING.path : CHAT_OPENING;
}

/**
 * Where a page that turns a person away sends them (an address no route takes,
 * a feature that is off): the opening page, or the chat where the opening page
 * is the very one turning them away, which would send them back to itself.
 */
export function turnAwayPathFor(offered: OfferedPacks, pathname: string): string {
  const opening = openingPathFor(offered);
  return opening.split(/[?#]/)[0] === pathname ? CHAT_OPENING : opening;
}

/** The section of `OPENING_PATH`. */
export const OPENING_SECTION: AppSection = OPENING_PATH.split('/')[1];

/**
 * The router path of `href` when it is a page of this app, otherwise null.
 *
 * A link in prose is usually absolute, since the same text is read in a
 * channel outside the app. Opened as a web link it starts a second copy of the
 * app in a new tab, which loses what this tab holds (a skipped setup is kept
 * per tab) and, in the desktop shell, leaves the app for the browser. Same
 * origin alone does not make it ours: with a path-shaped `VITE_PLATFORM_URL`
 * the account portal answers on `/account/*` from this origin as another app.
 */
export function appRoutePath(href: string | undefined, origin = window.location.origin): string | null {
  if (!href) return null;
  let url: URL;
  try {
    url = new URL(href, origin);
  } catch {
    return null;
  }
  if (url.origin !== origin || !SECTIONS.has(url.pathname.split('/')[1])) return null;
  return `${url.pathname}${url.search}${url.hash}`;
}
