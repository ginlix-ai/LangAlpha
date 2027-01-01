/**
 * The files an order or a trading plan keeps: copies made when it was
 * proposed, read back by their digest. The original is only looked up, to say
 * how it stands now and to link to it.
 */
import { useState } from 'react';
import { queryOptions, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { api } from '@/api/client';
import { retryUnlessClientError } from '@/api/errors';
import { toast } from '@/components/ui/use-toast';
import { driveHref } from '@/lib/driveLinks';
import { downloadBlob } from '@/lib/inertUrl';
import { queryKeys } from '@/lib/queryKeys';
import { readHeldFile } from '@/pages/ChatAgent/components/filePanel/heldFile';
import { workspaceFilePath } from '@/pages/ChatAgent/utils/chatRoutes';
import { formatOrderTime } from '@/pages/Orders/utils/format';
import type { OrderFile } from '@/types/orders';

/** Whose copies these are: an order's, its plan's among them, or a plan's own. */
export interface KeptBy {
  kind: 'order' | 'plan';
  id: string;
}

export interface KeptFile {
  by: KeptBy;
  file: OrderFile;
}

/** Which file of an order's or a plan's. Two of them can hold the same bytes, so where each came from counts too. */
export const fileKey = (file: OrderFile) =>
  [file.sha256, file.space_id ?? file.workspace_id, file.entry_id, file.path, file.seq].join(':');

export const keptFileId = ({ by, file }: KeptFile) => `${by.kind}:${by.id}:${fileKey(file)}`;

/** A Drive file an order rested on, since. */
interface DriveNow {
  space_id: string;
  entry_id: string;
  /** Null once it is deleted from the Drive. */
  path: string | null;
  seq: number | null;
}

/** Under the order's or the plan's own route, beside the rest of what it says. */
const routeOf = ({ kind, id }: KeptBy) =>
  `/api/v1/${kind === 'order' ? 'orders' : 'users/me/trading-plans'}/${encodeURIComponent(id)}/files`;

/** The copy's bytes. A digest never changes, so they are read once while something shows them. */
function keptContentQuery(kept: KeptFile) {
  return queryOptions({
    queryKey: queryKeys.keptFiles.content(kept.by.kind, kept.by.id, kept.file.sha256),
    queryFn: async ({ signal }) => {
      const { data } = await api.get<Blob>(`${routeOf(kept.by)}/${kept.file.sha256}`, { responseType: 'blob', signal });
      return data;
    },
    staleTime: Infinity,
    gcTime: 60_000,
    retry: retryUnlessClientError,
  });
}

/** The copy as the viewer its name picks wants it. */
export function keptBodyQuery(qc: QueryClient, kept: KeptFile) {
  return queryOptions({
    queryKey: queryKeys.keptFiles.body(kept.by.kind, kept.by.id, kept.file.sha256, kept.file.name),
    queryFn: () => readHeldFile(kept.file, async () => (await qc.fetchQuery(keptContentQuery(kept))).arrayBuffer()),
    staleTime: Infinity,
    gcTime: 5 * 60_000,
    // An ArrayBuffer is kept whole, never merged.
    structuralSharing: false,
    retry: retryUnlessClientError,
  });
}

/** Saves the copy, and says so where it could not. */
export function useKeptDownload(kept: KeptFile): { save: () => Promise<void>; saving: boolean } {
  const { t } = useTranslation();
  const qc = useQueryClient();
  const [saving, setSaving] = useState(false);
  const save = async () => {
    setSaving(true);
    try {
      downloadBlob(await qc.fetchQuery(keptContentQuery(kept)), kept.file.name);
    } catch {
      toast({ variant: 'destructive', title: t('orders:rationale.downloadFailed', { name: kept.file.name }) });
    } finally {
      setSaving(false);
    }
  };
  return { save, saving };
}

/** How the Drive files among `files` stand now. Nothing is said of one the reader can no longer look for. */
export function useDriveNow(by: KeptBy, files: readonly OrderFile[]): (file: OrderFile) => DriveNow | undefined {
  const { data } = useQuery({
    queryKey: queryKeys.drive.keptNow(by.kind, by.id),
    queryFn: async ({ signal }) => (await api.get<{ items: DriveNow[] }>(routeOf(by), { signal })).data.items,
    enabled: files.some((file) => file.source === 'drive'),
    staleTime: 15_000,
    retry: retryUnlessClientError,
  });
  return (file) => data?.find((now) => now.entry_id === file.entry_id);
}

/** "Memo · v3", or the day the copy was made for a file with no version to name. */
export function keptVersion(file: OrderFile, t: TFunction, locale: string): string {
  return file.memo && file.seq ? t('orders:rationale.version', { version: file.seq }) : keptAt(file, t, locale);
}

export function keptAt(file: OrderFile, t: TFunction, locale: string): string {
  return t('orders:rationale.savedAt', { date: formatOrderTime(file.saved_at, locale) });
}

/** What became of the original, where the reader would take it for the copy: gone, or a later version. */
export function sinceThen(file: OrderFile, now: DriveNow | undefined, t: TFunction): string | null {
  if (!now) return null;
  if (now.path === null) return t('orders:rationale.deleted');
  return file.memo && file.seq && now.seq && now.seq > file.seq ? t('orders:rationale.now', { version: now.seq }) : null;
}

/** The original's page: the Drive file where it is now, a memo at the version used, or the workspace's file. */
export function originalHref(file: OrderFile, now: DriveNow | undefined): string | null {
  if (file.source === 'workspace') {
    return file.workspace_id ? workspaceFilePath(file.workspace_id, file.path) : null;
  }
  if (!now?.path) return null;
  const older = file.memo && now.seq !== file.seq;
  return driveHref({ space: now.space_id, file: now.path, version: older ? file.seq : null });
}
