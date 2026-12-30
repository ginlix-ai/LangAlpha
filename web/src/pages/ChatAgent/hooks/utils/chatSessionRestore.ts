import * as z from 'zod/mini';
import { readSavedJson } from '@/lib/savedJson';
import { userSessionStorage } from '@/lib/userStorage';

/**
 * Route state for an arrival at bare `/chat` that means "back to where I
 * was": the phone's Chat tab, which keeps the place the user left. Every other
 * arrival means the gallery, so resuming is asked for rather than undone.
 */
export const RESUME_CHAT = { resumeChat: true } as const;

export function asksToResume(state: unknown): boolean {
  return typeof state === 'object' && state !== null && (state as { resumeChat?: unknown }).resumeChat === true;
}

const KEY = 'chat_session_restore';
const TTL_MS = 5 * 60 * 1000; // 5 minutes

const sessionSchema = z.object({
  workspaceId: z.string(),
  threadId: z.optional(z.string()),
  ts: z.number(),
});
export type ChatSessionData = z.infer<typeof sessionSchema>;

export interface SaveChatSessionParams {
  workspaceId: string;
  threadId?: string | null;
}

export function saveChatSession({ workspaceId, threadId }: SaveChatSessionParams): void {
  if (!workspaceId) return;
  const data: ChatSessionData = { workspaceId, ts: Date.now() };
  if (threadId && threadId !== '__default__') {
    data.threadId = threadId;
  }
  userSessionStorage.setItem(KEY, JSON.stringify(data));
}

export function getChatSession(): ChatSessionData | null {
  const session = readSavedJson(() => userSessionStorage.getItem(KEY), sessionSchema);
  if (!session) return null;
  if (Date.now() - session.ts > TTL_MS) {
    userSessionStorage.removeItem(KEY);
    return null;
  }
  return session;
}

export function clearChatSession(): void {
  userSessionStorage.removeItem(KEY);
}
