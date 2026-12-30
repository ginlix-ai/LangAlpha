/**
 * Bot endpoints. Every route answers 404 while the `bots` feature is off for
 * the caller, so only code behind `useFeatureEnabled('bots')` calls them.
 */
import { api } from '@/api/client';
import type {
  Bot, BotCreate, BotOptions, BotPatch, BotsResponse, BotSuggestMore, BotSuggestResponse, SeatedBotsResponse,
} from '@/types/bots';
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

/** What a bot can be set to here: its profiles, their tools, and whether
 *  and what photo can be stored. */
export async function getBotOptions(signal?: AbortSignal): Promise<BotOptions> {
  const { data } = await api.get<BotOptions>(`${BASE}/options`, { signal });
  return data;
}

/** Sets the bot's photo (a type and size `getBotOptions` lists, checked by
 *  the server by its bytes). Back to a character is a settings save. */
export async function uploadBotPhoto(botId: string, file: File): Promise<Bot> {
  const body = new FormData();
  body.append('file', file);
  const { data } = await api.post<Bot>(`${one(botId)}/avatar`, body);
  return data;
}

export async function deleteBot(botId: string): Promise<void> {
  await api.delete(one(botId));
}

/** What a bot's handed-off threads are ordered by, the latest first. */
export type BotThreadsSort = 'created_at' | 'updated_at';

/** The threads a bot handed work to, in the thread list's shape. */
export async function listBotThreads(botId: string, limit: number, sortBy: BotThreadsSort): Promise<ThreadsResponse> {
  const { data } = await api.get<ThreadsResponse>(`${one(botId)}/threads`, { params: { limit, sort_by: sortBy } });
  return data;
}

const seat = (botId: string, workspaceId: string) => `${one(botId)}/seats/${encodeURIComponent(workspaceId)}`;
const inChat = (threadId?: string | null) => (threadId ? { params: { thread_id: threadId } } : undefined);

/** Puts a bot in a shared workspace, where its owner can then call it: the
 *  whole workspace, or with `threadId` that one chat, which replaces a
 *  whole-workspace seat and keeps its other chats. Idempotent. Needs
 *  `bots_in_shared_workspaces` on for the caller, and the workspace to let
 *  members bring their bots (403 `member_bots_off` otherwise). */
export async function seatBot(botId: string, workspaceId: string, threadId?: string | null): Promise<Bot> {
  const { data } = await api.put<Bot>(seat(botId, workspaceId), undefined, inChat(threadId));
  return data;
}

/** Takes a bot out of a shared workspace and every chat in it, or with
 *  `threadId` out of that chat only, which changes nothing while it is in
 *  the whole workspace. */
export async function unseatBot(botId: string, workspaceId: string, threadId?: string | null): Promise<void> {
  await api.delete(seat(botId, workspaceId), inChat(threadId));
}

/** The bots in a shared workspace, for any of its members; with `threadId`,
 *  only those that can be called in that chat. */
export async function listSeatedBots(
  workspaceId: string,
  { threadId, signal }: { threadId?: string | null; signal?: AbortSignal } = {},
): Promise<SeatedBotsResponse> {
  const { data } = await api.get<SeatedBotsResponse>(
    `/api/v1/shared-workspaces/${encodeURIComponent(workspaceId)}/bots`,
    { signal, ...inChat(threadId) },
  );
  return { member_bots: !!data.member_bots, bots: data.bots ?? [] };
}
