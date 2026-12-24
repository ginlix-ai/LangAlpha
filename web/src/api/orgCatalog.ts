import { api } from '@/api/client';
import type {
  CatalogEvent,
  CatalogFileChange,
  CatalogItemDetail,
  CatalogList,
  CatalogPublishInput,
  CatalogPublishResult,
} from '@/types/orgCatalog';

const BASE = '/api/v1/org-catalog';
const item = (itemId: string) => `${BASE}/items/${encodeURIComponent(itemId)}`;

export async function getCatalog(): Promise<CatalogList> {
  const { data } = await api.get<CatalogList>(`${BASE}/items`);
  return data;
}

export async function getCatalogItem(itemId: string): Promise<CatalogItemDetail> {
  const { data } = await api.get<CatalogItemDetail>(item(itemId));
  return data;
}

/** Newest first, the last hundred. */
export async function getCatalogEvents(itemId: string): Promise<CatalogEvent[]> {
  const { data } = await api.get<{ events: CatalogEvent[] }>(`${item(itemId)}/events`);
  return data.events;
}

/** What changed from one version to another. */
export async function getCatalogDiff(itemId: string, from: number, to: number): Promise<CatalogFileChange[]> {
  const { data } = await api.get<{ files: CatalogFileChange[] }>(`${item(itemId)}/diff`, { params: { from, to } });
  return data.files;
}

/** Publish a skill of the viewer's as a new version, or as a new item when its name has none. */
export async function publishToCatalog(input: CatalogPublishInput): Promise<CatalogPublishResult> {
  const { data } = await api.post<CatalogPublishResult>(`${BASE}/publish`, input);
  return data;
}

// Each action on an item answers with its page. They take (itemId, body) so
// one mutation hook serves them all; a body names the fields it sends.

// The version verbs send what the page showed when the user chose, and the
// server refuses (`changed`) once someone else has moved it since.

/** The item's live version and draft as the page showed them. */
export interface VersionsNow {
  live_version: number | null;
  draft_version: number | null;
}

/** Promote the draft, or roll back to an earlier version. */
export async function makeCatalogVersionLive(
  itemId: string,
  { version, expected }: { version: number; expected: VersionsNow },
): Promise<CatalogItemDetail> {
  const { data } = await api.post<CatalogItemDetail>(`${item(itemId)}/live`, { version, expected });
  return data;
}

/** Take down `version`, the live version the user saw. */
export async function unpublishCatalogItem(itemId: string, { version }: { version: number }): Promise<CatalogItemDetail> {
  const { data } = await api.post<CatalogItemDetail>(`${item(itemId)}/unpublish`, undefined, { params: { version } });
  return data;
}

/** Discard `version`, the draft the user saw. */
export async function discardCatalogDraft(itemId: string, { version }: { version: number }): Promise<CatalogItemDetail> {
  const { data } = await api.delete<CatalogItemDetail>(`${item(itemId)}/draft`, { params: { version } });
  return data;
}

/** `expected` is the audience the edit started from: the server refuses the
 *  save (`audience_changed`) once someone else has changed it since. */
export async function setCatalogAudience(
  itemId: string,
  { org, team_ids, expected }: { org: boolean; team_ids: string[]; expected: { org: boolean; team_ids: string[] } },
): Promise<CatalogItemDetail> {
  const { data } = await api.put<CatalogItemDetail>(`${item(itemId)}/audience`, { org, team_ids, expected });
  return data;
}

export async function addCatalogMaintainer(itemId: string, { email }: { email: string }): Promise<CatalogItemDetail> {
  const { data } = await api.post<CatalogItemDetail>(`${item(itemId)}/maintainers`, { email });
  return data;
}

/** Null when the viewer removed themselves and may no longer see the item (204). */
export async function removeCatalogMaintainer(
  itemId: string,
  { userId }: { userId: string },
): Promise<CatalogItemDetail | null> {
  const { data, status } = await api.delete<CatalogItemDetail>(`${item(itemId)}/maintainers/${encodeURIComponent(userId)}`);
  return status === 204 ? null : data;
}

/** A maintainer asks the deployers for an audience. */
export async function requestCatalogAudience(
  itemId: string,
  { org, team_ids, note }: { org: boolean; team_ids: string[]; note: string },
): Promise<CatalogItemDetail> {
  const { data } = await api.post<CatalogItemDetail>(`${item(itemId)}/requests`, { org, team_ids, note });
  return data;
}

export async function dismissCatalogRequest(requestId: string): Promise<void> {
  await api.delete(`${BASE}/requests/${encodeURIComponent(requestId)}`);
}
