/**
 * Bot endpoints. Every route answers 404 while the `bots` feature is off for
 * the caller, so only code behind `useFeatureEnabled('bots')` calls them.
 */
import { api } from '@/api/client';
import type { Bot, BotCreate, BotPatch, BotsResponse, BotSuggestMore, BotSuggestResponse } from '@/types/bots';
import type { ThreadsResponse } from '@/types/api';

const BASE = '/api/v1/bots';
const one = (botId: string) => `${BASE}/${encodeURIComponent(botId)}`;

export async function listBots(signal?: AbortSignal): Promise<Bot[]> {
  const { data } = await api.get<BotsResponse>(BASE, { signal });
  return data.bots ?? [];
}

/** Names for a new bot. With no description and no note the server draws
 *  three from the style's fixed list, with no workspace. */
export async function suggestBot(
  description: string | null,
  more: BotSuggestMore = {},
  signal?: AbortSignal,
): Promise<BotSuggestResponse> {
  const body = {
    ...(description ? { description } : {}),
    ...(more.note ? { note: more.note } : {}),
    ...(more.style ? { style: more.style } : {}),
    ...(more.avoid?.length ? { avoid: more.avoid } : {}),
  };
  const { data } = await api.post<BotSuggestResponse>(`${BASE}/suggest`, body, { signal });
  return data;
}

export async function createBot(body: BotCreate): Promise<Bot> {
  const { data } = await api.post<Bot>(BASE, body);
  return data;
}

export async function updateBot(botId: string, patch: BotPatch): Promise<Bot> {
  const { data } = await api.patch<Bot>(one(botId), patch);
  return data;
}

export async function deleteBot(botId: string): Promise<void> {
  await api.delete(one(botId));
}

/** The threads a bot handed work to, newest first, in the thread list's shape. */
export async function listBotThreads(botId: string, limit: number, offset = 0): Promise<ThreadsResponse> {
  const { data } = await api.get<ThreadsResponse>(`${one(botId)}/threads`, { params: { limit, offset } });
  return data;
}
