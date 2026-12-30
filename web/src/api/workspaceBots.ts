/**
 * Workspace bot endpoints: the bots that live in the viewer's shared
 * workspaces. Every route answers 404 while the `workspace_bots` feature is
 * off for the caller, so only code behind `useFeatureEnabled('workspace_bots')`
 * calls them.
 */
import { api } from '@/api/client';
import type {
  WorkspaceBot, WorkspaceBotCallsPage, WorkspaceBotChat, WorkspaceBotCreate, WorkspaceBotMemory, WorkspaceBotPatch,
  WorkspaceBotsResponse,
} from '@/types/workspaceBots';

const BASE = '/api/v1/workspace-bots';
const one = (botId: string) => `${BASE}/${encodeURIComponent(botId)}`;

/** The bots of the shared workspaces the caller reaches, oldest first, or of
 *  one of them with `workspaceId`, and where they may make one. */
export async function listWorkspaceBots(
  { workspaceId, signal }: { workspaceId?: string; signal?: AbortSignal } = {},
): Promise<WorkspaceBotsResponse> {
  const { data } = await api.get<Partial<WorkspaceBotsResponse>>(BASE, {
    signal, ...(workspaceId ? { params: { workspace_id: workspaceId } } : {}),
  });
  return { bots: data.bots ?? [], may_make: { workspace_ids: data.may_make?.workspace_ids ?? [] } };
}

/** 403 `bot_makers_managers` where only the workspace's managers may make one. */
export async function createWorkspaceBot(body: WorkspaceBotCreate): Promise<WorkspaceBot> {
  const { data } = await api.post<WorkspaceBot>(BASE, body);
  return data;
}

export async function updateWorkspaceBot(botId: string, patch: WorkspaceBotPatch): Promise<WorkspaceBot> {
  const { data } = await api.patch<WorkspaceBot>(one(botId), patch);
  return data;
}

/** Sets the bot's photo, as a person's bot takes one. */
export async function uploadWorkspaceBotPhoto(botId: string, file: File): Promise<WorkspaceBot> {
  const body = new FormData();
  body.append('file', file);
  const { data } = await api.post<WorkspaceBot>(`${one(botId)}/avatar`, body);
  return data;
}

/** Deletes the bot. Private chats stay with their people; its group chat
 *  conversations are archived. */
export async function deleteWorkspaceBot(botId: string): Promise<void> {
  await api.delete(one(botId));
}

/** Archives the bot's conversation in every group chat, so its next call
 *  there starts fresh; memory and private chats stay. 409 `bot_busy` while it
 *  is working in any. */
export async function resetWorkspaceBot(botId: string): Promise<WorkspaceBot> {
  const { data } = await api.post<WorkspaceBot>(`${one(botId)}/reset`);
  return data;
}

/** Moves the bot to another shared workspace the caller may make bots in.
 *  Its conversations stay behind; its own memory goes with it. 409
 *  `bot_busy` while it is working. */
export async function moveWorkspaceBot(botId: string, workspaceId: string): Promise<WorkspaceBot> {
  const { data } = await api.post<WorkspaceBot>(`${one(botId)}/move`, { workspace_id: workspaceId });
  return data;
}

/** A page of the calls to the bot, newest first, from the group chats the
 *  caller reaches now. 404 `bot_not_found` as the bot's other routes. */
export async function listWorkspaceBotCalls(
  botId: string, { before, limit = 30, signal }: { before?: string | null; limit?: number; signal?: AbortSignal } = {},
): Promise<WorkspaceBotCallsPage> {
  const { data } = await api.get<Partial<WorkspaceBotCallsPage>>(`${one(botId)}/calls`, {
    signal, params: { limit, ...(before ? { before } : {}) },
  });
  return { calls: data.calls ?? [], next_cursor: data.next_cursor ?? null };
}

export async function getWorkspaceBotMemory(botId: string, signal?: AbortSignal): Promise<WorkspaceBotMemory> {
  const { data } = await api.get<WorkspaceBotMemory>(`${one(botId)}/memory`, { signal });
  return { workspace_id: data.workspace_id, content: data.content ?? '', modified_at: data.modified_at ?? null };
}

/** Replaces the memory file of `workspaceId`, the workspace it was read from.
 *  413 past the store's cap; 409 `memory_changed` when anything was saved there
 *  since `modifiedAt`, as that read gave it; 409 `bot_moved` when the bot has since moved to
 *  another workspace, whose memory is then left alone. */
export async function putWorkspaceBotMemory(
  botId: string, content: string, workspaceId: string, modifiedAt: string | null,
): Promise<WorkspaceBotMemory> {
  const { data } = await api.put<WorkspaceBotMemory>(`${one(botId)}/memory`, {
    content, workspace_id: workspaceId, modified_at: modifiedAt,
  });
  return { workspace_id: data.workspace_id ?? workspaceId, content: data.content ?? '', modified_at: data.modified_at ?? null };
}

/** The caller's private chat with a workspace bot, made on the first ask and
 *  the same one after. 404 when the caller does not reach its workspace. */
export async function openWorkspaceBotChat(botId: string): Promise<WorkspaceBotChat> {
  const { data } = await api.post<WorkspaceBotChat>(`${one(botId)}/chat`);
  return data;
}
