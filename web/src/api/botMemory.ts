/**
 * A bot's own memory. A workspace bot's is `own-memory`: its `memory` route
 * is the workspace's (`api/workspaceBots.ts`), which stays when the bot moves.
 */
import { api } from '@/api/client';
import type { BotMemory, BotMemoryFile, BotMemoryOwner } from '@/types/botMemory';

const root = ({ botId, shared }: BotMemoryOwner) => (shared
  ? `/api/v1/workspace-bots/${encodeURIComponent(botId)}/own-memory`
  : `/api/v1/bots/${encodeURIComponent(botId)}/memory`);

export async function getBotMemory(owner: BotMemoryOwner, signal?: AbortSignal): Promise<BotMemory> {
  const { data } = await api.get<Partial<BotMemory>>(root(owner), { signal });
  return { files: data.files ?? [], truncated: !!data.truncated };
}

/** Replaces one file. 409 `memory_changed` when it was saved since
 *  `modified_at`, as the read gave it; 413 past the store's cap. */
export async function putBotMemoryFile(owner: BotMemoryOwner, file: BotMemoryFile): Promise<BotMemoryFile> {
  const { data } = await api.put<BotMemoryFile>(root(owner), {
    key: file.key, content: file.content, modified_at: file.modified_at,
  });
  return data;
}

/** Deletes one file, and the lines of the list that link to it. */
export async function deleteBotMemoryFile(owner: BotMemoryOwner, key: string): Promise<void> {
  await api.delete(`${root(owner)}/file`, { params: { key } });
}

export async function clearBotMemory(owner: BotMemoryOwner): Promise<void> {
  await api.delete(root(owner));
}
