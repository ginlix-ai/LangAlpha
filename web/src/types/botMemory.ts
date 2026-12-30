/** What a bot keeps for itself: how it does its job, apart from what every
 *  agent of the person or the workspace knows. */

export interface BotMemoryFile {
  /** `open_work.md`, its open work; `memory/memory.md`, the list its conversations
   *  open with; or `memory/<name>.md`, one thing it has learned. */
  key: string;
  content: string;
  /** As the server gave it: a save names it, so nothing saved since is lost. */
  modified_at: string | null;
}

export interface BotMemory {
  /** The open work, then the list, then the rest by name. */
  files: BotMemoryFile[];
  /** There are more files than one read lists. */
  truncated: boolean;
}

/** Whose memory it is: the two kinds of bot answer on different routes. */
export interface BotMemoryOwner {
  botId: string;
  /** A bot of a shared workspace, whose editors alone write it. */
  shared: boolean;
}

/** The most one memory file holds, in bytes (the server's store cap). */
export const MEMORY_FILE_MAX_BYTES = 256 * 1024;
