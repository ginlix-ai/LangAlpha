import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { grantRenewal } from '@/hooks/grantRenewal';
import { createFileGrant } from '@/pages/ChatAgent/utils/api/shareLinks';
import type { FileGrant } from '@/types/api';

/**
 * The signed prefix the owner's report iframes load workspace files under.
 *
 * The grant token names its workspace, but the id alone no longer opens
 * anything: a file is served only under the signature, and the signature
 * expires. One entry per workspace: the grant covers the whole workspace, and
 * every viewer on it shares the same renewal clock.
 */
export function useWorkspaceFileGrant(
  workspaceId: string | null | undefined,
): UseQueryResult<FileGrant, Error> {
  return useQuery<FileGrant, Error>({
    queryKey: queryKeys.fileGrants.workspace(workspaceId ?? ''),
    queryFn: () => createFileGrant(workspaceId!),
    enabled: !!workspaceId,
    ...grantRenewal,
  });
}
