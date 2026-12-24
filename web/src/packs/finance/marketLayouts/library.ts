import { api } from '@/api/client';
import { apiErrorStatus } from '@/api/errors';
import { validateMarketLayout, type Layout } from './model.mjs';

const url = '/api/v1/users/me/market-layouts';
export interface Entry {
  id: string;
  updated_at: string;
  preview_ids?: string[];
  revision: number;
  layout: Layout;
  target_id?: string | null;
  base_revision?: number | null;
}
export interface Revision { revision: number; layout: Layout }

export function staleLayout(error: unknown) {
  const status = apiErrorStatus(error);
  return status === 404 || status === 409;
}

export async function listLayouts(signal: AbortSignal) {
  const { data } = await api.get<Entry[]>(url, { signal });
  return data;
}

export async function layoutHistory(id: string, signal: AbortSignal) {
  const { data } = await api.get<Entry & { history: Revision[] }>(url + '/' + encodeURIComponent(id), { signal });
  return data.history;
}

export async function saveLayout(layout: Layout, entry?: Entry) {
  const draft = entry?.revision === 0;
  const { data } = await api.post<Entry>(url, {
    layout: validateMarketLayout(layout),
    target_id: draft ? entry.target_id : entry?.id,
    base_revision: draft ? entry.base_revision : entry?.revision,
    draft_updated_at: draft ? entry.updated_at : undefined,
    draft_id: draft ? entry.id : undefined,
  });
  return data;
}

export function removeLayout(entry: Entry) {
  return api.delete(url + '/' + encodeURIComponent(entry.id), { params: {
    revision: entry.revision, draft_updated_at: entry.revision === 0 ? entry.updated_at : undefined,
  } });
}
