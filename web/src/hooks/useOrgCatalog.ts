import { useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { toast } from '@/components/ui/use-toast';
import { queryKeys } from '@/lib/queryKeys';
import {
  addCatalogMaintainer,
  discardCatalogDraft,
  dismissCatalogRequest,
  getCatalog,
  getCatalogDiff,
  getCatalogEvents,
  getCatalogItem,
  makeCatalogVersionLive,
  publishToCatalog,
  removeCatalogMaintainer,
  requestCatalogAudience,
  setCatalogAudience,
  unpublishCatalogItem,
} from '@/api/orgCatalog';
import { apiErrorStatus } from '@/api/errors';
import { actionRefusal } from '@/pages/Plugins/components/orgCatalog/catalogText';
import type { CatalogItemDetail, CatalogPublishInput } from '@/types/orgCatalog';
import { useFeatureEnabled } from './useFeatures';

/** Whether the catalog is on for this account: a member of an organization
 *  that has it. Off while the flags load, so nothing flashes in. */
export function useOrgCatalogEnabled(): boolean {
  return useFeatureEnabled('org_library');
}

/** Every item the viewer can see, with what they may publish and deploy. */
export function useOrgCatalog(enabled: boolean) {
  return useQuery({
    queryKey: queryKeys.orgCatalog.list(),
    queryFn: getCatalog,
    enabled,
    staleTime: 30_000,
  });
}

export function useOrgCatalogItem(itemId: string) {
  return useQuery({
    queryKey: queryKeys.orgCatalog.item(itemId),
    queryFn: () => getCatalogItem(itemId),
    staleTime: 15_000,
  });
}

export function useOrgCatalogEvents(itemId: string) {
  return useQuery({
    queryKey: queryKeys.orgCatalog.events(itemId),
    queryFn: () => getCatalogEvents(itemId),
    staleTime: 15_000,
  });
}

/** What changed between two versions; both are fixed once written, so the answer never goes stale. */
export function useOrgCatalogDiff(itemId: string, pair: { from: number; to: number } | null) {
  return useQuery({
    queryKey: queryKeys.orgCatalog.diff(itemId, pair?.from ?? 0, pair?.to ?? 0),
    queryFn: () => getCatalogDiff(itemId, pair!.from, pair!.to),
    enabled: pair !== null,
    staleTime: Infinity,
  });
}

/**
 * What a change to an item makes stale: the list, the item's history, and,
 * since what reaches the agent may have moved (a version made live, an
 * audience changed) and with it which of the viewer's own skills a catalog
 * one shadows, the skill lists. A diff between two versions never is.
 */
function changed(qc: QueryClient, itemId: string) {
  void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.list() });
  void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.events(itemId) });
  void qc.invalidateQueries({ queryKey: queryKeys.skills.all });
}

export function usePublishToCatalog() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (input: CatalogPublishInput) => publishToCatalog(input),
    onSuccess: ({ item }) => {
      void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.item(item.item_id) });
      changed(qc, item.item_id);
    },
    // A conflict means the catalog moved under the form (a version published
    // since, a name taken): read it again so the next try starts from it.
    onError: (err) => {
      if (apiErrorStatus(err) === 409) void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.list() });
    },
  });
}

/**
 * One mutation per action on an item, each answering with the item's page,
 * which its page takes as it is. A refusal is toasted here, in the words for
 * why (unless the form says it by the field), and the item read again: it may mean the item moved under the page (a
 * draft discarded elsewhere, a right lost).
 */
function useItemMutation<V extends object>(
  fn: (itemId: string, body: V) => Promise<CatalogItemDetail | null>,
  { toastRefusal = true }: { toastRefusal?: boolean } = {},
) {
  const { t } = useTranslation();
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (vars: { itemId: string } & V) => fn(vars.itemId, vars),
    onSuccess: async (detail, { itemId }) => {
      if (!detail) {
        // The viewer left an item they can no longer see: reading it again
        // answers 404, which closes its page.
        changed(qc, itemId);
        void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.item(itemId) });
        return;
      }
      // A read already in flight would land after this answer and put the old page back.
      await qc.cancelQueries({ queryKey: queryKeys.orgCatalog.item(detail.item_id) });
      qc.setQueryData(queryKeys.orgCatalog.item(detail.item_id), detail);
      changed(qc, detail.item_id);
    },
    onError: (err, { itemId }) => {
      if (toastRefusal) toast({ variant: 'destructive', title: actionRefusal(t, err) });
      void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.item(itemId) });
      void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.list() });
    },
  });
}

export const useMakeCatalogVersionLive = () => useItemMutation(makeCatalogVersionLive);
export const useUnpublishCatalogItem = () => useItemMutation(unpublishCatalogItem);
export const useDiscardCatalogDraft = () => useItemMutation(discardCatalogDraft);
export const useSetCatalogAudience = () => useItemMutation(setCatalogAudience);
/** Refused for what was typed, so the field says why. */
export const useAddCatalogMaintainer = () => useItemMutation(addCatalogMaintainer, { toastRefusal: false });
export const useRemoveCatalogMaintainer = () => useItemMutation(removeCatalogMaintainer);
export const useRequestCatalogAudience = () => useItemMutation(requestCatalogAudience);

/** A deployer sets an ask aside; it answers with nothing, so the item is read again. */
export function useDismissCatalogRequest() {
  const { t } = useTranslation();
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ requestId }: { itemId: string; requestId: string }) => dismissCatalogRequest(requestId),
    onError: (err) => toast({ variant: 'destructive', title: actionRefusal(t, err) }),
    onSettled: (_data, _err, { itemId }) => {
      void qc.invalidateQueries({ queryKey: queryKeys.orgCatalog.item(itemId) });
      changed(qc, itemId);
    },
  });
}
