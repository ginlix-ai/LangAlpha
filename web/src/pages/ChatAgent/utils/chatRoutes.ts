/**
 * The chat's own paths. Ids go in as given: thread and workspace ids are
 * UUIDs, and a caller holding an id from elsewhere encodes it itself.
 */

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

/** Where a bot opens: its conversation, or its settings while it has none. */
export function botChatPath(bot: { bot_id: string; thread_id: string | null }): string {
  return bot.thread_id ? threadPath(bot.thread_id) : botSettingsPath(bot.bot_id);
}
