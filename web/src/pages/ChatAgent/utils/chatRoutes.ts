/**
 * The chat's own paths. Ids go in as given: thread and workspace ids are
 * UUIDs, and a caller holding an id from elsewhere encodes it itself.
 */
import type { BotShared } from '@/types/bots';

/** A thread, or one of its tasks opened in it. */
export function threadPath(threadId: string, taskId?: string): string {
  return taskId ? `/chat/t/${threadId}/${taskId}` : `/chat/t/${threadId}`;
}

/** A workspace's thread list. */
export function workspacePath(workspaceId: string): string {
  return `/chat/${workspaceId}`;
}

/** The query that opens a file in the panel of the view it names (`useFileDeepLink`), at the section a link's `fragment` names. */
export function fileParams(path: string, fragment = ''): URLSearchParams {
  return new URLSearchParams(fragment ? { file: path, section: fragment } : { file: path });
}

/** A workspace's page with a file open in its panel. */
export function workspaceFilePath(workspaceId: string, path: string, fragment = ''): string {
  return `${workspacePath(workspaceId)}?${fileParams(path, fragment)}`;
}

/** A bot's settings page. */
export function botSettingsPath(botId: string): string {
  return `/chat/bots/${botId}`;
}

/** A workspace bot's settings page, for its workspace's managers and its maker. */
export function workspaceBotSettingsPath(botId: string): string {
  return `/chat/workspace-bots/${botId}`;
}

/** The calls to a workspace bot, from every group chat the viewer reaches. */
export function botCallsPath(botId: string): string {
  return `/chat/bots/${botId}/calls`;
}

/** Where a bot's settings are for the viewer: a person's own page, or a
 *  workspace bot's for those who may change it; null for a workspace bot the
 *  viewer may only talk to. */
export function botSettingsPathOf(bot: { bot_id: string; shared?: BotShared | null }): string | null {
  if (!bot.shared) return botSettingsPath(bot.bot_id);
  return bot.shared.may_edit ? workspaceBotSettingsPath(bot.bot_id) : null;
}

/** Where a bot opens: the viewer's chat with it, or the bot's page while they
 *  have none. A workspace bot's chat is made by its first open
 *  (`useOpenBotChat`), which a link cannot do. */
export function botChatPath(bot: { bot_id: string; thread_id: string | null; shared?: BotShared | null }): string {
  return bot.thread_id ? threadPath(bot.thread_id) : botSettingsPath(bot.bot_id);
}
