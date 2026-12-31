/**
 * Which files of a Drive space are shared by link, which its rows, an open
 * file's header and a move's warning read. The link itself is the artifact
 * layer's (`useDriveLink`), read when its dialog opens.
 */
import { useQuery } from '@tanstack/react-query';
import { getDriveLinks } from '@/api/drive';
import { FAILURE_STANDS, retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import { isWithin } from '@/pages/Drive/drivePaths';
import type { DriveLinkMark, DriveLinks } from '@/types/drive';

/**
 * One read of the space's shared files, each caller taking its own part
 * (`select`), so a link that opens or closes redraws its row alone. `fresh`
 * answers only from a read of its own. A `space` of null asks nothing.
 */
function useDriveLinks<T>(space: string | null, select: (links: DriveLinks) => T, { fresh = false } = {}): T | undefined {
  const { data, isFetching, isError } = useQuery({
    queryKey: queryKeys.drive.links(space ?? ''),
    queryFn: () => getDriveLinks(space!),
    enabled: !!space,
    staleTime: fresh ? 0 : 30_000,
    // A server without links on the Drive answers 404: no marks, and no retries.
    retry: retryUnlessClientError,
    ...(!fresh && FAILURE_STANDS),
    select,
  });
  return fresh && (isFetching || isError) ? undefined : data;
}

/** The file's mark, or null while it is not shared. */
export function useDriveLinkMark(space: string | null, entryId: string): DriveLinkMark | null {
  return useDriveLinks(space, (links) => links[entryId] ?? null) ?? null;
}

/**
 * How many files at `path` or under it are shared, read afresh each time it is
 * asked, since a teammate's share sends no event; null while that is not known.
 */
export function useSharedUnder(space: string | null, path: string): number | null {
  return useDriveLinks(space, (links) =>
    Object.values(links).filter((link) => isWithin(link.path, path)).length, { fresh: true }) ?? null;
}
