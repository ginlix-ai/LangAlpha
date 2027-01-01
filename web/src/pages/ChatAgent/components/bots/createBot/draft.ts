/**
 * The New bot dialog's form model: what it holds, how a name's handle
 * follows it, which names to keep out of other suggestions, and the create
 * request it sends.
 */
import { handleFromName } from '@/lib/bots';
import type { CharacterLook } from '@/components/botCharacter/look';
import type { WorkspaceBotCreate } from '@/types/workspaceBots';
import type {
  BotCreate, BotNameStyle, BotNameSuggestion, BotReplyStyle, BotSettings, BotTone, BotTools, BotWorkStyle,
} from '@/types/bots';
import { DEFAULT_REPLY_STYLE, DEFAULT_WORK_STYLE } from '../botStyles';
import type { PresetIntent } from './presets';

/** The server's caps on a request for other names: the note's length, and
 *  how many names already shown it may name. */
export const BOT_NAME_NOTE_MAX = 120;
export const BOT_SHOWN_NAMES_MAX = 50;
export const BOT_NAME_STYLES: readonly BotNameStyle[] = ['person', 'role', 'playful', 'mythic'];

/** The names to keep out of the next suggestions: each shown name once, the
 *  latest kept when there are more than the server takes. */
export function shownNames(shown: readonly BotNameSuggestion[]): string[] {
  const latest: string[] = [];
  const kept = new Set<string>();
  for (let i = shown.length - 1; i >= 0 && latest.length < BOT_SHOWN_NAMES_MAX; i--) {
    const key = shown[i].name.toLocaleLowerCase();
    if (kept.has(key)) continue;
    kept.add(key);
    latest.push(shown[i].name);
  }
  return latest.reverse();
}

/**
 * The handle that follows a name while the person has not written one: a
 * suggestion's own handle for a suggested name, since the server checked it
 * is free, else the name's.
 */
export function followingHandle(name: string, suggestions: readonly BotNameSuggestion[]): string {
  const trimmed = name.trim();
  const suggested = suggestions.find((s) => s.name === trimmed);
  return suggested ? suggested.handle : handleFromName(trimmed);
}

/** How a new bot starts, besides its name, handle and description: what the
 *  create form's short view and Customize set. */
export interface BotSetup {
  /** The one workspace it lives in, or null for all of them. */
  livesIn: string | null;
  /** Where it hands deep work by default (all workspaces only); null lets it
   *  pick. */
  handsTo: string | null;
  /** The person picked `handsTo`, so a new description's suggestion leaves it. */
  handsToPicked?: boolean;
  workStyle: BotWorkStyle;
  replyStyle: BotReplyStyle;
  /** Null follows the person's default. */
  model: string | null;
  effort: string | null;
  /** The profile it is built from; null is the deployment's default. */
  profile: string | null;
  tone: BotTone | null;
  /** What it may use; null is everything. */
  tools: BotTools | null;
  /** A preset picked before the server's options came, whose profile and
   *  tools are still to be filled from them. Part of the setup, so a page's
   *  Cancel that puts back an older setup puts the wait back with it. */
  presetWaiting?: PresetIntent | null;
}

/** What the create form holds when the person presses Create. */
export interface BotDraft extends BotSetup {
  /** What it does, or null when the bot is to work that out as they talk. */
  description: string | null;
  name: string;
  handle: string;
  /** The look the dialog showed, which the bot keeps. */
  avatar?: CharacterLook | null;
}

export const DEFAULT_BOT_SETUP: BotSetup = {
  livesIn: null,
  handsTo: null,
  workStyle: DEFAULT_WORK_STYLE,
  replyStyle: DEFAULT_REPLY_STYLE,
  model: null,
  effort: null,
  profile: null,
  tone: null,
  tools: null,
};

/**
 * The create request for a draft. Only what differs from the defaults is
 * sent, so the default path asks no more of the server than it always has.
 */
export function botCreateBody(draft: BotDraft): BotCreate {
  const settings: BotSettings = {};
  if (!draft.livesIn && draft.workStyle !== DEFAULT_WORK_STYLE) settings.work_style = draft.workStyle;
  if (draft.replyStyle !== DEFAULT_REPLY_STYLE) settings.reply_style = draft.replyStyle;
  const description = draft.description?.trim() ?? '';
  if (!description) settings.keeps_description = true;
  if (draft.avatar) settings.avatar = draft.avatar;
  if (draft.profile) settings.profile = draft.profile;
  if (draft.tone) settings.tone = draft.tone;
  if (draft.tools) settings.tools = draft.tools;
  // A bot that works in its chat may still hand work off, so it keeps the workspace.
  const workspaceId = draft.livesIn ?? draft.handsTo;
  return {
    ...(description ? { description } : {}),
    name: draft.name,
    handle: draft.handle,
    ...(draft.livesIn ? { reach: 'workspace' as const } : {}),
    ...(workspaceId ? { workspace_id: workspaceId } : {}),
    ...(Object.keys(settings).length > 0 ? { settings } : {}),
    ...(draft.model ? { model: draft.model } : {}),
    ...(draft.effort ? { effort: draft.effort } : {}),
  };
}

/**
 * The create request for a bot made in a shared workspace. It lives in that
 * workspace, so it has no reach, workspace pick or work style of its own,
 * and its description is always its editors' own.
 */
export function workspaceBotCreateBody(draft: BotDraft, workspaceId: string): WorkspaceBotCreate {
  const settings: NonNullable<WorkspaceBotCreate['settings']> = {};
  if (draft.replyStyle !== DEFAULT_REPLY_STYLE) settings.reply_style = draft.replyStyle;
  if (draft.avatar) settings.avatar = draft.avatar;
  if (draft.profile) settings.profile = draft.profile;
  if (draft.tone) settings.tone = draft.tone;
  if (draft.tools) settings.tools = draft.tools;
  return {
    workspace_id: workspaceId,
    name: draft.name,
    handle: draft.handle,
    description: draft.description?.trim() ?? '',
    ...(Object.keys(settings).length > 0 ? { settings } : {}),
    ...(draft.model ? { model: draft.model } : {}),
    ...(draft.effort ? { effort: draft.effort } : {}),
  };
}
