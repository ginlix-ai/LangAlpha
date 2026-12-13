import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { getLibrary, getPublished, installFromLibrary, publishToLibrary, removeFromLibrary } from '@/api/orgLibrary';
import type { LibraryPage } from '@/types/orgLibrary';
import { useFeatureEnabled } from './useFeatures';

/** Whether the library is on for this account: a member of an organization
 *  that has it. Off while the flags load, so nothing flashes in. */
export function useLibraryEnabled(): boolean {
  return useFeatureEnabled('org_library');
}

/** The organization's skills, newest first, paged on the server's cursor. */
export function useLibrary(enabled: boolean) {
  return useInfiniteQuery({
    queryKey: queryKeys.orgLibrary.list(),
    queryFn: ({ pageParam }) => getLibrary(pageParam),
    enabled,
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (lastPage: LibraryPage) => lastPage.next_cursor ?? undefined,
    staleTime: 30_000,
  });
}

/** The item a skill is published as, for its page. */
export function usePublished(skillName: string | null, enabled: boolean) {
  return useQuery({
    queryKey: queryKeys.orgLibrary.published(skillName ?? ''),
    queryFn: () => getPublished(skillName!),
    enabled: enabled && skillName !== null,
    staleTime: 30_000,
  });
}

export function usePublishToLibrary() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ skillName, title }: { skillName: string; title?: string }) => publishToLibrary(skillName, title),
    onSettled: () => queryClient.invalidateQueries({ queryKey: queryKeys.orgLibrary.all }),
  });
}

export function useRemoveFromLibrary() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (itemId: string) => removeFromLibrary(itemId),
    onSettled: () => queryClient.invalidateQueries({ queryKey: queryKeys.orgLibrary.all }),
  });
}

/** Install or update a skill from the library; the viewer's skills change
 *  with it, so their lists are read again too. */
export function useInstallFromLibrary() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (itemId: string) => installFromLibrary(itemId),
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.orgLibrary.all });
      void queryClient.invalidateQueries({ queryKey: queryKeys.skills.all });
    },
  });
}
