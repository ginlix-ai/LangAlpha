import { useMutation, useQueries, useQuery, useQueryClient } from '@tanstack/react-query';
import { retryUnlessClientError } from '@/api/errors';
import { linkOpensQuery } from '@/api/linkOpens';
import { getSharedWithMe, noteSharedOpened, removeSharedWithMe, type SharedWithMeList } from '@/api/sharedWithMe';
import { authSessionCheck } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';

/** The files others shared with the person, last changed first. Read again on focus: it is other people who share, change and stop them. */
export function useSharedWithMe(enabled = true) {
  return useQuery({
    queryKey: queryKeys.shareLinks.withMe,
    queryFn: getSharedWithMe,
    enabled,
    staleTime: 30_000,
    refetchOnWindowFocus: true,
    retry: retryUnlessClientError,
  });
}

/** The files' names behind share links, in the codes' order; undefined until read. */
export function useSharedLinkNames(codes: readonly string[]): (string | undefined)[] {
  return useQueries({
    queries: codes.map((code) => linkOpensQuery(code)),
    combine: (results) => results.map((r) => r.data?.name ?? undefined),
  });
}

/** What the person does to that list: open a file, which puts it there, or take one off. */
export function useSharedWithMeChanges() {
  const queryClient = useQueryClient();
  const queryKey = queryKeys.shareLinks.withMe;
  const reread = () => queryClient.invalidateQueries({ queryKey });
  const opened = useMutation({ mutationFn: noteSharedOpened, onSettled: reread });
  const removed = useMutation({
    mutationFn: removeSharedWithMe,
    onMutate: async (code) => {
      const sameAccount = authSessionCheck();
      await queryClient.cancelQueries({ queryKey });
      const files = queryClient.getQueryData<SharedWithMeList>(queryKey)?.files ?? [];
      const at = files.findIndex((f) => f.code === code);
      queryClient.setQueryData<SharedWithMeList>(queryKey, (list) =>
        list && { ...list, files: list.files.filter((f) => f.code !== code) });
      return { at, file: files[at], sameAccount };
    },
    // Put back here, since the read after it may fail as well.
    onError: (_err, code, taken) => {
      const file = taken?.file;
      if (!file || !taken.sameAccount()) return;
      queryClient.setQueryData<SharedWithMeList>(queryKey, (list) =>
        list && !list.files.some((f) => f.code === code) ? { ...list, files: list.files.toSpliced(taken.at, 0, file) } : list);
    },
    onSettled: reread,
  });
  return { opened: opened.mutateAsync, removed: removed.mutateAsync, reread };
}
