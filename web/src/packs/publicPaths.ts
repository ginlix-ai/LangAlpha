import { APP_PATH_SEGMENTS } from '@/appPaths';
import { APP_ENTRY_PATH } from '@/config/hostMode';
import { BASE_SECTIONS, PACK_ROUTES } from '@/lib/appRoutes';
import { KeyOwners } from './merge';
import { BASE_OWNER, PackClash, type PackEntry } from './types';
import type { ShellPart } from './slots/shell';

/** A first segment the router can only match as written. */
const FIRST_SEGMENT = /^[a-z0-9][a-z0-9-]*$/;

/**
 * Refuses, when the app loads, a public page whose first segment a route of
 * `App.tsx`, a shell section (base's or a pack's `routes`) or another pack's
 * public page already takes: the router would rank one route over the other
 * and hide it, as it would `/x/:a` of one pack beside `/x/:b` of another.
 * One pack may serve several pages under a segment of its own, written in
 * lower-case letters, digits and hyphens; later segments may be parameters.
 * The router matches any case, so the segments it is held against are
 * compared in lower case.
 */
export function claimPublicPaths(parts: readonly PackEntry<Pick<ShellPart, 'publicPages'>>[]): void {
  const lower = (segments: readonly string[]) => new Set(segments.map((segment) => segment.toLowerCase()));
  const taken = lower([...APP_PATH_SEGMENTS, APP_ENTRY_PATH.split('/')[1] ?? '']);
  const sections = lower([...BASE_SECTIONS, ...PACK_ROUTES.map(({ section }) => section)]);
  const segments = new Map<string, string>();
  const paths = new KeyOwners('public pages');
  for (const { pack, part } of parts) {
    for (const { path } of part.publicPages ?? []) {
      const segment = path.split('/')[1] ?? '';
      if (!path.startsWith('/') || segment === '' || segment.startsWith(':') || segment === '*') {
        throw new PackClash(`public pages: ${pack} serves "${path}", which takes no first segment of its own`);
      }
      // The router matches case-insensitively and takes `?` for an optional
      // segment, so `/Chat` or `/x?/chat` would take a route no check sees.
      if (!FIRST_SEGMENT.test(segment)) {
        throw new PackClash(`public pages: ${pack} serves "${path}", whose first segment "${segment}" is not lower-case letters, digits and hyphens`);
      }
      if (taken.has(segment)) {
        throw new PackClash(`public pages: ${pack} serves "${path}", whose first segment "${segment}" is claimed by ${BASE_OWNER}`);
      }
      if (sections.has(segment)) {
        throw new PackClash(`public pages: ${pack} serves "${path}", whose first segment "${segment}" is a section of the app shell`);
      }
      const owner = segments.get(segment);
      if (owner !== undefined && owner !== pack) {
        throw new PackClash(`public pages: "${segment}" is claimed by ${owner} and by ${pack}`);
      }
      segments.set(segment, pack);
      paths.claim(path, pack);
    }
  }
}
