/** GET /api/v1/users/me/watchlists */
import { api } from '@/api/client';

export async function listWatchlists(): Promise<unknown> {
  const { data } = await api.get('/api/v1/users/me/watchlists');
  return data;
}
