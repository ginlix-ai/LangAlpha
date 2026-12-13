import { useInfiniteQuery, useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { retryUnlessClientError } from '@/api/errors';
import {
  getKnowledgeEntry,
  getKnowledgeHistory,
  getPublishedAs,
  listKnowledgeEntries,
  publishToKnowledge,
  unpublishKnowledgeEntry,
} from '@/api/knowledge';
import { queryKeys } from '@/lib/queryKeys';
import { isKnowledgeBase } from '@/types/drive';
import type { KnowledgeEntriesPage, KnowledgeEntry, KnowledgeTarget, PublishBody } from '@/types/knowledge';
import { invalidateDriveSpace, useDriveSpaces } from './useDrive';
import { useFeatureEnabled } from './useFeatures';

/** Whether the knowledge bases are on for this account: the feature and the Drive they are kept in. Off while the flags load. */
export function useKnowledgeEnabled(): boolean {
  const kb = useFeatureEnabled('org_library');
  const drive = useFeatureEnabled('drive');
  return kb && drive;
}

/** The person's knowledge bases, as the Drive lists its spaces: the organization's, then each team's by name. */
export function useKnowledgeBases(enabled = true) {
  const spaces = useDriveSpaces(enabled);
  return { ...spaces, bases: spaces.data?.filter(isKnowledgeBase) };
}

/** Whether the person may publish to any knowledge base, which offers "Publish to knowledge base". */
export function useCanPublishKnowledge(): boolean {
  const enabled = useKnowledgeEnabled();
  const { bases } = useKnowledgeBases(enabled);
  return enabled && !!bases?.some((s) => s.can_publish);
}

/** A knowledge base's entries, newest publish first, paged on the server's cursor. */
export function useKnowledgeEntries(space: string | null) {
  return useInfiniteQuery({
    queryKey: queryKeys.knowledge.entries(space ?? ''),
    queryFn: ({ pageParam }) => listKnowledgeEntries(space ?? '', pageParam),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last: KnowledgeEntriesPage) => last.next_cursor ?? undefined,
    enabled: !!space,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** The server's largest page of entries. */
const LOOKUP_PAGE = 200;

/**
 * A base's newest entries, one page of the server's largest: what the publish
 * dialog offers to update beside what its source was published as. Not read
 * for null.
 */
export function useKnowledgeLookup(space: string | null) {
  return useQuery({
    queryKey: queryKeys.knowledge.lookup(space ?? ''),
    queryFn: () => listKnowledgeEntries(space ?? '', null, LOOKUP_PAGE),
    enabled: !!space,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** Every entry listed so far, across the pages read. */
export function entriesOf(pages: readonly KnowledgeEntriesPage[] | undefined): KnowledgeEntry[] {
  return (pages ?? []).flatMap((p) => p.entries);
}

/** One entry by its id or path; `seed` (as a list read it) shows at once while it is read. */
export function useKnowledgeEntry(space: string | null, root: string | null, seed?: KnowledgeEntry) {
  return useQuery({
    queryKey: queryKeys.knowledge.entry(space ?? '', root ?? ''),
    queryFn: () => getKnowledgeEntry(space ?? '', root ?? ''),
    enabled: !!space && !!root,
    placeholderData: seed,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** An entry's publishes, newest first. */
export function useKnowledgeHistory(space: string, root: string) {
  return useQuery({
    queryKey: queryKeys.knowledge.history(space, root),
    queryFn: () => getKnowledgeHistory(space, root),
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

const targetKey = (target: KnowledgeTarget) =>
  target.kind === 'drive' ? `drive:${target.space}:${target.entryId}` : `thread:${target.threadId}`;

/** What a Drive item or a thread was last published as, per knowledge base; none asked for null. */
export function usePublishedAs(target: KnowledgeTarget | null) {
  return useQuery({
    queryKey: queryKeys.knowledge.publishedAs(target ? targetKey(target) : ''),
    queryFn: () => (target ? getPublishedAs(target) : []),
    enabled: !!target,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** After a publish or an unpublish: the base, as a Drive space, and every source's published-as are read again. */
function invalidateKnowledge(queryClient: QueryClient, space: string) {
  invalidateDriveSpace(queryClient, space);
  void queryClient.invalidateQueries({ queryKey: queryKeys.knowledge.all });
}

/** Publishes to a knowledge base, or an update of one of its entries. */
export function usePublishToKnowledge() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ space, body }: { space: string; body: PublishBody }) => publishToKnowledge(space, body),
    onSettled: (_data, _err, { space }) => invalidateKnowledge(queryClient, space),
  });
}

export function useUnpublishKnowledgeEntry() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ space, root }: { space: string; root: string }) => unpublishKnowledgeEntry(space, root),
    onSettled: (_data, _err, { space }) => invalidateKnowledge(queryClient, space),
  });
}
