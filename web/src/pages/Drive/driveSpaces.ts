import { useEffect, useEffectEvent, useRef, useSyncExternalStore } from 'react';
import { useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { apiErrorStatus } from '@/api/errors';
import { toast } from '@/components/ui/use-toast';
import { spaceRef, useDriveSpaces } from '@/hooks/useDrive';
import { queryKeys } from '@/lib/queryKeys';
import type { DriveSpace } from '@/types/drive';

/**
 * The space an address names among those listed: by its id, as the page
 * writes it, or by its folder (`personal`, `org`, `team-<slug>`), as an
 * agent's link from a `.agents/drive/<folder>/` path names it. Null names the
 * person's own; a name no listed space answers to is none.
 */
export function findSpace(spaces: readonly DriveSpace[], named: string | null): DriveSpace | undefined {
  if (!named) return spaces.find((s) => s.kind === 'personal') ?? spaces[0];
  return spaces.find((s) => s.id === named) ?? spaces.find((s) => s.folder === named);
}

/** A space by name among several: "Personal", the organization's name, a team's name. */
export function spaceName(t: TFunction, space: DriveSpace): string {
  if (space.kind === 'personal') return t('drive:spaces.personal');
  if (space.kind === 'org') return space.name?.trim() || t('drive:spaces.organization');
  return space.name?.trim() || space.folder;
}

/** What a space is called on the page: by name among `several`, though the person's own alone is just the Drive. */
export function spaceTitle(t: TFunction, space: DriveSpace, several: boolean): string {
  return space.kind === 'personal' && !several ? t('drive:title') : spaceName(t, space);
}

/** The space in view, and what every part of the page says or offers by it. */
export interface SpaceInView {
  /** As its routes and query keys address it: `personal`, or a shared space's id; null until the list is read. */
  ref: string | null;
  /** As `/spaces` lists it, once read. */
  space: DriveSpace | undefined;
  /** Every space the person reaches, personal first. */
  spaces: readonly DriveSpace[] | undefined;
  /** More than the person's own, so the page names the one in view. */
  several: boolean;
  /** Its name; with no other space to tell it from, the person's own is just the Drive. */
  title: string;
  /** The organization's name, which its spaces' shared allowance is named by. */
  orgName: string;
  /** The caller may delete for good here. False until the list is read. */
  manages: boolean;
  /** It counts against the allowance the organization's spaces share. */
  sharesAllowance: boolean;
  /** A team's or the organization's, which others read and change too. */
  shared: boolean;
}

export function spaceInView(t: TFunction, spaces: readonly DriveSpace[] | undefined, named: string | null): SpaceInView {
  const space = spaces ? findSpace(spaces, named) : undefined;
  const several = (spaces?.length ?? 0) > 1;
  return {
    ref: space ? spaceRef(space) : null,
    space,
    spaces,
    several,
    title: space ? spaceTitle(t, space, several) : t('drive:title'),
    orgName: spaces?.find((s) => s.kind === 'org')?.name?.trim() || t('drive:spaces.organization'),
    manages: !!space?.manager,
    sharesAllowance: space?.usage.pool_bytes != null,
    shared: !!space && space.kind !== 'personal',
  };
}

/**
 * The space an address names (`null` is the person's own; else an id or a
 * folder, `findSpace`) as the server knows it. `missing` is a space the
 * person does not have, or no longer has, once the list is read, so the view
 * can fall back to their own Drive.
 */
export function useDriveSpace(named: string | null) {
  const { t } = useTranslation();
  const spaces = useDriveSpaces();
  const here = spaceInView(t, spaces.data, named);
  return { spaces, here, missing: !!named && !!here.spaces && !here.space };
}

/**
 * Which of the shared space `ref`'s queries were answered 404: its change
 * feed and the listings in view, as their hashes joined, empty for none.
 * Neither names a path the person could have lost alone, so it is the space
 * refused: one they were taken off, or a server restarting for a moment.
 * Naming them, not only whether any is refused, lets a later refusal by
 * another of them read the spaces again.
 */
function refusedIn(queryClient: QueryClient, ref: string): string {
  const cache = queryClient.getQueryCache();
  const notFound = (error: unknown) => apiErrorStatus(error) === 404;
  const lists = queryKeys.drive.list(ref, '').slice(0, -1);
  const changes = cache.find({ queryKey: queryKeys.drive.changes(ref), exact: true });
  return [...(changes ? [changes] : []), ...cache.findAll({ queryKey: lists, type: 'active' })]
    .filter((q) => notFound(q.state.error))
    .map((q) => q.queryHash)
    .sort()
    .join('\n');
}

/**
 * Takes the view off a shared space the person lost. A 404 from it reads
 * the spaces again; once the list no longer holds it, `missing` (from
 * `useDriveSpace`) is set, which the view corrects to their own Drive, and
 * this says so once, naming the space where it was seen listed while the
 * view was on it, since the page would otherwise land there without a word.
 */
export function useLostSpace(named: string | null, here: SpaceInView, missing: boolean) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const watched = here.shared ? here.ref : null;
  const refused = useSyncExternalStore(
    (onChange) => queryClient.getQueryCache().subscribe(onChange),
    () => (watched ? refusedIn(queryClient, watched) : ''),
  );
  const relist = useEffectEvent(() => void queryClient.refetchQueries({ queryKey: queryKeys.drive.spaces() }));
  useEffect(() => {
    if (refused) relist();
  }, [refused]);

  const seen = useRef<{ named: string | null; space: DriveSpace } | null>(null);
  const current = here.space;
  useEffect(() => {
    if (current) seen.current = { named, space: current };
  }, [named, current]);
  const tell = useEffectEvent(() => {
    const was = seen.current?.named === named ? seen.current.space : null;
    toast({
      description: was
        ? t('drive:spaces.lost', { space: was.name?.trim() || was.folder })
        : t('drive:spaces.unavailable'),
    });
  });
  useEffect(() => {
    if (missing) tell();
  }, [missing, named]);
}
