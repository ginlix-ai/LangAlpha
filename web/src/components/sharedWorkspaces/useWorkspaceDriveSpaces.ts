import { useDriveSpaces } from '@/hooks/useDrive';
import { useFeatureEnabled } from '@/hooks/useFeatures';

/** Disabled queries may still hold cached spaces. Only offer ones the caller can grant. */
export function useWorkspaceDriveSpaces(canGrant: boolean) {
  const enabled = useFeatureEnabled('drive') && canGrant;
  const spaces = useDriveSpaces(enabled);
  return {
    files: enabled ? (spaces.data ?? []).filter((s) =>
      s.purpose === 'files' && (s.kind === 'org' || (s.kind === 'team' && s.team_id)),
    ) : [],
    pending: enabled && spaces.isPending,
    failed: enabled && spaces.isError,
    retry: () => { void spaces.refetch(); },
  };
}
