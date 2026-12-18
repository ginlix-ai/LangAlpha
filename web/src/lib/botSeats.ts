/**
 * Where a person's bot sits in shared workspaces, read off its `seats`: pure
 * helpers for the surfaces that show or move it, kept apart from the hooks
 * so they run anywhere.
 */
import type { Bot, BotSeat } from '@/types/bots';
import type { SharedWorkspaceEntry } from '@/types/sharedWorkspaces';

/** Where one of the person's bots is, seen from a workspace and maybe one of
 *  its chats: the whole workspace, that chat, only chats other than it (any
 *  chat when none is given), or not there at all. */
export type BotPlace = 'workspace' | 'this_chat' | 'other_chats' | 'out';

/** The bot's seat in a workspace, if it has one that counts. */
export function seatIn(bot: Pick<Bot, 'seats'>, workspaceId: string): BotSeat | null {
  return bot.seats?.find((s) => s.workspace_id === workspaceId) ?? null;
}

export function botPlace(bot: Pick<Bot, 'seats'>, workspaceId: string, threadId?: string | null): BotPlace {
  const seat = seatIn(bot, workspaceId);
  if (!seat) return 'out';
  if (seat.place === 'workspace') return 'workspace';
  if (threadId && seat.chats.some((c) => c.thread_id === threadId)) return 'this_chat';
  return seat.chats.length > 0 ? 'other_chats' : 'out';
}

/** A bot's seats once it left a workspace, or with `threadId` one chat of it,
 *  as the server answers a removal (204, no bot to write back). Leaving a
 *  chat keeps a whole-workspace seat; leaving the last chat ends the seat. */
export function seatsWithout(seats: readonly BotSeat[], workspaceId: string, threadId?: string | null): BotSeat[] {
  return seats.flatMap((s) => {
    if (s.workspace_id !== workspaceId) return [s];
    if (!threadId) return [];
    if (s.place === 'workspace') return [s];
    const chats = s.chats.filter((c) => c.thread_id !== threadId);
    return chats.length ? [{ ...s, chats }] : [];
  });
}

/** The shared workspaces the person is in where a bot could go in whole:
 *  their managers let members bring bots, and it is not in them yet, whole
 *  or in some of their chats. */
export function seatableWorkspaces(entries: readonly SharedWorkspaceEntry[] | undefined, bot: Pick<Bot, 'seats'>): SharedWorkspaceEntry[] {
  const seated = new Set((bot.seats ?? []).map((s) => s.workspace_id));
  return (entries ?? []).filter((e) => e.shared.member_bots && !seated.has(e.workspace.workspace_id));
}
