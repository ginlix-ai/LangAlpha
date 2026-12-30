import { queryOptions, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '../lib/queryKeys';
import { getFeatures, setFeatureOverride, type FeaturesResponse } from '../api/features';
import type { FeatureState } from '../types/api';
import type { ClaudeCodeSetup } from '../api/model';

// Flags change rarely; a 5-minute window avoids re-fetching on every mount
// while still picking up server-side changes within a session.
const FEATURES_STALE_TIME_MS = 5 * 60_000;

/** The user's effective flags, retried like any read: a flag decides where a
 *  chat outside a workspace runs, and a failed read reads as off until the
 *  next refetch. */
export const featuresQuery = queryOptions({
  queryKey: queryKeys.features.list(),
  queryFn: getFeatures,
  staleTime: FEATURES_STALE_TIME_MS,
});

const selectFeatures = (envelope: FeaturesResponse) => envelope.features;

/** The flags; `read` false asks the server for none and gives what the
 *  cache already holds, for a share's reader, who has no flags of their own. */
export function useFeatures(read = true) {
  return useQuery({ ...featuresQuery, select: selectFeatures, enabled: read });
}

/** Whether a flag is on in a read of the flags; no read yet means off. */
export function isFeatureEnabled(features: FeatureState[] | undefined, key: string): boolean {
  return features?.find((f) => f.key === key)?.enabled ?? false;
}

/** Whether the deployment has a flag on at all, whatever this person's own
 *  value: the server lists only those (a switched-off one is left out, with
 *  every surface it opens). No read yet means off. */
export function isFeatureOffered(features: FeatureState[] | undefined, key: string): boolean {
  return features?.some((f) => f.key === key) ?? false;
}

/**
 * Effective enabled state for one flag. Features fail CLOSED in the UI: this
 * returns false while the query is loading or errored, so a gated surface never
 * flashes on before the real value lands.
 */
export function useFeatureEnabled(key: string, read = true): boolean {
  return isFeatureEnabled(useFeatures(read).data, key);
}

/** Mutation for a user override; setQueryData propagates the returned list
 *  instantly, then the list and whatever is read under the flag's own key are
 *  read again.
 *  Toggling Claude Code also reads its choice for cloud computers again,
 *  kept under the keys, and its status and computers, success or not:
 *  turning it off drops a stored token, choice too, even where a turn on it
 *  then fails to stop and the toggle is refused. */
export function useSetFeatureOverride() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ key, enabled }: { key: string; enabled: boolean | null }) =>
      setFeatureOverride(key, enabled),
    onSuccess: (features: FeatureState[], { key, enabled }) => {
      // The override's answer carries the flags alone; the packs stay as read.
      queryClient.setQueryData<FeaturesResponse>(featuresQuery.queryKey, (envelope) => envelope && { ...envelope, features });
      // The setup answer says whether Claude Code is on; a reread that fails
      // must not leave it saying otherwise.
      if (key === 'claude_code_runtime' && enabled !== null) {
        queryClient.setQueryData<ClaudeCodeSetup | null>(queryKeys.features.claudeCodeSetup(), (setup) => setup && { ...setup, on: enabled });
      }
      queryClient.invalidateQueries({ queryKey: queryKeys.features.of(key) });
    },
    onSettled: (_features, _error, { key }) => {
      // Always read again: it replaces a read still in flight, which holds the
      // flags as they were, and settles two overrides answered out of order.
      queryClient.invalidateQueries({ queryKey: featuresQuery.queryKey });
      if (key === 'claude_code_runtime') {
        queryClient.invalidateQueries({ queryKey: queryKeys.user.claudeCodeCustody() });
        queryClient.invalidateQueries({ queryKey: queryKeys.features.claudeCode() });
      }
    },
  });
}
