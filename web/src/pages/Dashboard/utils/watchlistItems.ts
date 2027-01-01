/**
 * Watchlist items API.
 * Use watchlistId "default" for the user's default watchlist.
 * GET/POST /api/v1/users/me/watchlists/:id/items, DELETE .../items/:itemId
 */
import { api } from '@/api/client';

export interface AddWatchlistItemPayload {
  symbol: string;
  instrument_type: string;
  exchange?: string;
  name?: string;
  notes?: string;
  alert_settings?: Record<string, unknown>;
  metadata?: Record<string, unknown>;
}

export async function listWatchlistItems(watchlistId: string | null | undefined): Promise<unknown> {
  const id = watchlistId == null || watchlistId === '' ? 'default' : watchlistId;
  const { data } = await api.get(
    `/api/v1/users/me/watchlists/${encodeURIComponent(id)}/items`
  );
  return data;
}

export async function addWatchlistItem(watchlistId: string | null | undefined, payload: AddWatchlistItemPayload): Promise<unknown> {
  const id = watchlistId == null || watchlistId === '' ? 'default' : watchlistId;
  const { data } = await api.post(
    `/api/v1/users/me/watchlists/${encodeURIComponent(id)}/items`,
    payload
  );
  return data;
}

export async function deleteWatchlistItem(watchlistId: string | null | undefined, itemId: string): Promise<void> {
  const id = watchlistId == null || watchlistId === '' ? 'default' : watchlistId;
  await api.delete(
    `/api/v1/users/me/watchlists/${encodeURIComponent(id)}/items/${encodeURIComponent(itemId)}`
  );
}
