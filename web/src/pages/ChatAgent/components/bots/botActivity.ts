/**
 * What a bot's running turn is doing, for its live bubble: one short phrase
 * per kind of work, never the work's own arguments. A conversation reads
 * like one, so the bubble says "Reading youtube.com" or "Running code", not a
 * path, a query or a command; the work itself opens from the turn's line.
 */
import type { TFunction } from 'i18next';
import { MESSAGE_TOOL } from '../../session/stream/toolCallChunks';
import { categorizeTool, isTaskTool } from '../toolDisplayConfig';
import { HIDDEN_TOOL_CALL_NAMES } from '../messageList/buildRenderBlocks';

export type BotActivityKind =
  | 'think' | 'search' | 'fetch' | 'files' | 'read' | 'edit' | 'code' | 'compose'
  | 'memory' | 'remember' | 'skill' | 'wait' | 'message' | 'generic';

export interface BotActivity {
  kind: BotActivityKind;
  /** The site a page read is on, without "www.". */
  site?: string;
}

type Loose = Record<string, unknown>;

export function siteOf(url: unknown): string | undefined {
  if (typeof url !== 'string') return undefined;
  try {
    return new URL(url).hostname.replace(/^www\./, '') || undefined;
  } catch {
    return undefined;
  }
}

/** The kind of a call in flight, or null for one the bubble does not name:
 *  the bot's message (which shows itself), a plan or a question (drawn on
 *  their own), a subagent's launch. `root` is the computer's own, so a path
 *  under it is read as the one it names (memory, the profile). */
export function callActivity(toolName: string, toolCall: Loose | undefined, root?: string | null): BotActivity | null {
  if (toolName === MESSAGE_TOOL || isTaskTool(toolName) || HIDDEN_TOOL_CALL_NAMES.has(toolName)) return null;
  if (toolName === 'TaskOutput') return { kind: 'wait' };
  const args = toolCall?.args as Loose | undefined;
  if (toolName === 'WebSearch') return { kind: 'search' };
  if (toolName === 'WebFetch') {
    const site = siteOf(args?.url);
    return site ? { kind: 'fetch', site } : { kind: 'fetch' };
  }
  switch (categorizeTool(toolName, toolCall as Parameters<typeof categorizeTool>[1], root)) {
    case 'code': return { kind: 'code' };
    case 'search': return { kind: 'files' };
    case 'fileRead': case 'memo': case 'profileRead': case 'automationsRead': return { kind: 'read' };
    case 'fileEdit': case 'profileWrite': case 'automationsWrite': return { kind: 'edit' };
    case 'memoryRead': return { kind: 'memory' };
    case 'memoryWrite': return { kind: 'remember' };
    case 'skill': return { kind: 'skill' };
    default: return { kind: 'generic' };
  }
}

/** A plain value for an activity, so what the list hands down stays the same
 *  while the activity does. */
export function activityKey({ kind, site }: BotActivity): string {
  return site ? `${kind}|${site}` : kind;
}

export function parseActivityKey(key: string | null | undefined): BotActivity | undefined {
  if (!key) return undefined;
  const [kind, site] = key.split('|', 2) as [BotActivityKind, string | undefined];
  return site ? { kind, site } : { kind };
}

/** The bubble's phrase for an activity. */
export function activityLabel({ kind, site }: BotActivity, t: TFunction): string {
  if (kind === 'fetch' && site) return t('bots:live.activity.fetchSite', { site });
  return t(`bots:live.activity.${kind}`);
}

/** Every phrase without a site, which sets the bubble's width. */
export const LABEL_KINDS: readonly BotActivityKind[] = [
  'think', 'search', 'fetch', 'files', 'read', 'edit', 'code', 'compose', 'memory', 'remember', 'skill', 'wait', 'message', 'generic',
];
