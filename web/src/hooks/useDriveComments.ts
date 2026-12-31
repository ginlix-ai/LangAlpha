/**
 * What the Drive reads for comments on its files: the counts its list rows
 * mark, and where an HTML file is framed with the page bridge. The comments
 * themselves are the artifact layer's (`useArtifact`), keyed by the file's
 * entry id under the owner's Home.
 */
import { useMemo, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { createPageGrant, getCommentCounts, pageAnswers } from '@/api/drive';
import { FAILURE_STANDS, retryUnlessClientError } from '@/api/errors';
import { grantRenewal } from '@/hooks/grantRenewal';
import { homeWorkspaceQuery } from '@/hooks/useHomeWorkspace';
import { queryKeys } from '@/lib/queryKeys';
import type { FrameSource } from '@/pages/ChatAgent/components/viewers/html/BridgedFrame';
import { SERVED_HTML_SANDBOX } from '@/pages/ChatAgent/components/viewers/html/sandbox';
import { drivePageUrl, type ServeInject } from '@/pages/ChatAgent/components/viewers/html/wsfilesUrl';
import type { FileGrant } from '@/types/api';
import type { DriveCommentCount, DriveCommentCounts } from '@/types/drive';

/** Comments are kept on files in the person's own Drive only. */
export const COMMENTS_SPACE = 'personal';

/**
 * Whether files in a space (as its routes address it) take comments: the one
 * gate for every comment affordance on the Drive (the list's counts, the open
 * file's tools, layer, composer and selection, the page bridge they need). A
 * team or organization space takes none yet: the server answers not found.
 */
export function spaceTakesComments(space: string | null): boolean {
  return space === COMMENTS_SPACE;
}

/**
 * One file's counts, or null where it has none to show. Every file's come in
 * one read, shared by the rows that mark them, and each row takes its own
 * from it (`select`), so a count that moves redraws that row alone. A comment
 * event or the owner's own comment write reads it again (`commentCountsAll`);
 * a space with no comments asks nothing.
 */
export function useDriveCommentCount(space: string | null, entryId: string): DriveCommentCount | null {
  const { data } = useQuery({
    queryKey: queryKeys.drive.commentCounts(space ?? ''),
    queryFn: () => getCommentCounts(space!),
    enabled: spaceTakesComments(space),
    staleTime: 30_000,
    // A server without comments on the Drive answers 404: no markers, and no retries.
    retry: retryUnlessClientError,
    ...FAILURE_STANDS,
    select: (counts: DriveCommentCounts) => {
      const count = counts[entryId];
      return count && (count.open > 0 || count.unread > 0) ? count : null;
    },
  });
  return data ?? null;
}

/** An HTML file as a frame shows it: the head, or one version looked back at. */
export interface DrivePage {
  entryId: string;
  path: string;
  /** The bytes' hash: other bytes are another document. */
  sha: string | null;
  /**
   * The version those bytes are read at, the head's own included, so a save
   * made since the entry was read never lands under a comment on it.
   */
  seq: number | null;
  /** The section it opens at. */
  section?: string | null;
}

/**
 * Where a page in the Drive is framed, under a grant for that file, renewed
 * for as long as it is up.
 *
 * Which bridge a page in the person's own Drive takes hangs on Home's id
 * (comments are kept under it), which a fresh page may not have yet: asked for
 * the view bridge there, it waits until Home is read, so a page opened cold
 * loads once, with the bridge it ends up wanting. Should Home not be read, the
 * view bridge is taken as asked.
 */
export function useDriveFrame(space: string | null, page: DrivePage, inject: ServeInject, onUnbridged?: () => void): {
  /** Null until the grant is in. */
  source: FrameSource | null;
  /** The page or its grant never arrived, so nothing shows until `retry`. */
  failed: boolean;
  retry: () => void;
  /** For the frame's `onUnbridged`: a document with no bridge is the page, in
   *  an encoding that takes none, or the error its address answered. */
  onUnbridged: () => void;
} {
  const queryClient = useQueryClient();
  const takes = spaceTakesComments(space);
  const home = useQuery({ ...homeWorkspaceQuery(queryClient), enabled: takes });
  const waits = inject === 'view' && takes && home.isPending;
  const { entryId, path, sha, seq, section } = page;
  const grant = useQuery<FileGrant, Error>({
    queryKey: queryKeys.drive.pageGrant(space ?? '', entryId),
    queryFn: () => createPageGrant(space!, entryId),
    enabled: !!space,
    ...grantRenewal,
  });
  const prefix = grant.data?.prefix;
  const [loads, setLoads] = useState(0);
  // Its own address is what its files are named from, so a move loads it again.
  const key = `${entryId}:${sha ?? ''}:${path}:${inject}:${loads}`;
  const [lost, setLost] = useState<string | null>(null);
  const source = useMemo<FrameSource | null>(() => (prefix && !waits ? {
    key,
    src: drivePageUrl(prefix, path, inject, seq) + (section ? `#${encodeURIComponent(section)}` : ''),
    sandbox: SERVED_HTML_SANDBOX,
  } : null), [prefix, waits, key, path, inject, seq, section]);
  const unbridged = async () => {
    if (await pageAnswers(drivePageUrl(prefix!, path, inject, seq))) onUnbridged?.();
    else setLost(key);
  };
  return {
    source,
    failed: lost === key || (!prefix && !!grant.error),
    // Loaded again only once the grant is, since a frame keeps the address it was made with.
    retry: () => void grant.refetch().then(({ isError }) => {
      if (!isError) setLoads((n) => n + 1);
    }),
    onUnbridged: () => void unbridged(),
  };
}
