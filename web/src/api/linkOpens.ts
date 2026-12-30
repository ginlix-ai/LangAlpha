import { queryOptions } from '@tanstack/react-query';
import { api } from '@/api/client';
import { retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';

/** Where a file is, for someone who reaches it there. */
export type FilePlace =
  /** `space` by its folder, as a Drive address may name it; `name` null for the person's own Drive. */
  | { kind: 'drive'; space: string; path: string; name: string | null }
  | { kind: 'workspace'; workspace_id: string; path: string; name: string | null };

/** Where someone who reaches a link's file or conversation themselves opens it. */
export type LinkPlace = FilePlace | { kind: 'thread'; thread_id: string };

/** What a share link is and where it opens, for whoever asks: a read alone, so a link can be described before it is opened. */
export interface LinkOpens {
  kind: 'file' | 'app' | 'thread';
  name: string | null;
  /** Null while the link is not shared. */
  audience: 'public' | 'organization' | 'team' | null;
  /** The organization's or team's name. */
  audience_name: string | null;
  /** Said only to a member the link opens to. */
  shared_by: string | null;
  /** Null where it opens as the page the link shows. */
  place: LinkPlace | null;
}

/** 404 for a link that does not open for the person. */
export const linkOpensQuery = (code: string) =>
  queryOptions({
    queryKey: queryKeys.shareLinks.opens(code),
    queryFn: async ({ signal }) =>
      (await api.get<LinkOpens>(`/api/v1/share-links/${encodeURIComponent(code)}/opens`, { signal })).data,
    // Long enough for the page to use what the search just read.
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
