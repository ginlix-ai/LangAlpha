import type { LucideIcon } from 'lucide-react';
import {
  Search, Globe, FilePlus, FileText, FilePen, FolderSearch, SquareChevronRight, Wrench,
  Newspaper, Brain, User, Clock, ClipboardList, Zap, Settings, Terminal,
  Sparkles, BookText, BookMarked, HardDrive, Plug, Send, Contact, AlarmClock, Activity,
  Copy, LayoutDashboard, MessagesSquare, Mail,
} from 'lucide-react';
import toolParts from 'virtual:packs/chatTools';
import { mergeLookup } from '@/packs/merge';
import type { InProgressWords, ToolCallArgs, ToolDisplayEntry } from '@/packs/slots/chat';
import { AGENT_PATH_TRAITS } from '../utils/agentPathTraits';
import {
  classifyAgentPath, topicFromMemoryKey, type AgentPathInfo, type AgentPathKind, type UserDataEntity,
} from '../utils/agentPaths';
import { directToolDisplayName, parseDirectToolName, summarizeDirectToolArgs } from '../utils/directTools';
import { LARGE_TOOL_RESULTS_PREFIX } from './filePanel/fileMeta';
import { messagingAppName, sendTargetName } from './messaging/messageDelivery';
import { groupHandle } from './threadPosts/botMentionWire';
import { quietArg, wakeupArgCount, wakeupArgListed } from '../session/wakeupArgs';
import type { TFn } from '@/lib/elapsed';
import { appCommandOf, bashFailed, laStepOf, type AppCommand, type LaStep } from '../utils/laCommand';
import { laActiveLabel, laCompletedTitle, laStepObject, type LaNames } from './laStepLabels';
import type { ArtifactRecord } from './ToolCallDetailView';
import type { LiveState } from './messageList/activityTypes';

interface ToolCall {
  args?: ToolCallArgs;
  [key: string]: unknown;
}

interface TruncatedResultParsed {
  isTruncated: true;
  filePath: string | null;
  preview: string;
}

interface NotTruncatedResult {
  isTruncated: false;
  filePath?: undefined;
  preview?: undefined;
}

type ParseTruncatedResult = TruncatedResultParsed | NotTruncatedResult;

/** How the transcript names the tools every build has. A pack names its own through `virtual:packs/chatTools`. */
const BASE_TOOLS = {
  // The agent's own follow-ups: set, cancel or list them, or end a check quietly
  schedule_wakeup:          { displayName: 'Wakeups',              i18nKey: 'scheduleWakeup',      icon: AlarmClock },
  // User Data: retired tools, kept so threads that called them still render
  get_user_data:            { displayName: 'User Data',            i18nKey: 'userData',            icon: User },
  update_user_data:         { displayName: 'Update Data',          i18nKey: 'updateData',          icon: User },
  remove_user_data:         { displayName: 'Remove Data',          i18nKey: 'removeData',          icon: User },
  // Core tools
  Bash:                     { displayName: 'Bash',                 i18nKey: 'bash',                icon: Terminal },
  Glob:                     { displayName: 'Glob',                 i18nKey: 'glob',                icon: FolderSearch },
  Grep:                     { displayName: 'Grep',                 i18nKey: 'grep',                icon: Search },
  WebSearch:                { displayName: 'Web Search',           i18nKey: 'webSearch',           icon: Globe },
  WebFetch:                 { displayName: 'Web Fetch',            i18nKey: 'webFetch',            icon: Newspaper },
  Write:                    { displayName: 'Write',                i18nKey: 'write',               icon: FilePlus },
  Read:                     { displayName: 'Read',                 i18nKey: 'read',                icon: FileText },
  Edit:                     { displayName: 'Edit',                 i18nKey: 'edit',                icon: FilePen },
  CopyFile:                 { displayName: 'Copy File',            i18nKey: 'copyFile',            icon: Copy },
  ExecuteCode:              { displayName: 'Execute Code',         i18nKey: 'executeCode',         icon: SquareChevronRight },
  think_tool:               { displayName: 'Thinking',             i18nKey: 'thinking',            icon: Brain },
  // Background subagent management
  TaskOutput:               { displayName: 'Task Output',          i18nKey: 'taskOutput',          icon: ClipboardList },
  // What will report back to the thread; it replaced BashOutput, whose calls
  // in older threads keep the generic row they always had.
  ThreadStatus:             { displayName: 'Thread Status',        i18nKey: 'threadStatus',        icon: Activity },
  // Automations
  check_automations:        { displayName: 'Automations',          i18nKey: 'automations',         icon: Clock },
  create_automation:        { displayName: 'Create Automation',    i18nKey: 'createAutomation',    icon: Zap },
  manage_automation:        { displayName: 'Manage Automation',    i18nKey: 'manageAutomation',    icon: Settings },
  // Messaging
  send_message:             { displayName: 'Send Message',         i18nKey: 'sendMessage',         icon: Send },
  list_message_targets:     { displayName: 'Message Targets',      i18nKey: 'messageTargets',      icon: Contact },
  // Another thread's agent; a sent one is drawn as its slip (AgentMessageSlip),
  // so this names it while it is written and in its detail view.
  message_agent:            { displayName: 'Message',              i18nKey: 'messageAgent',        icon: Mail },
  // Drawn as the widget itself; named only on the line shown before it draws.
  ShowWidget:               { displayName: 'Widget',               i18nKey: 'showWidget',          icon: LayoutDashboard },
} satisfies Record<string, ToolDisplayEntry>;

export const TOOL_DISPLAY_CONFIG: Readonly<Record<string, ToolDisplayEntry>> = mergeLookup<ToolDisplayEntry>(
  'tool display',
  BASE_TOOLS,
  toolParts.map(({ pack, part }) => ({ pack, entries: part.tools })),
);

function toolEntry(toolName: string): ToolDisplayEntry | undefined {
  return Object.hasOwn(TOOL_DISPLAY_CONFIG, toolName) ? TOOL_DISPLAY_CONFIG[toolName] : undefined;
}

/** Whether a click on this call's row opens the live Status panel while the thread watches (`liveInStatus`). */
export function showsLiveInStatus(toolName: string | undefined, args: ToolCallArgs | undefined): boolean {
  return !!(toolName && toolEntry(toolName)?.liveInStatus?.(args));
}

// Single source of truth for "what tool name indicates a file
// write/edit/read?" — these are the only tool decorators registered in the
// agent (see src/harness/agent/tools/file_ops.py: @tool("Read"),
// @tool("Write"), @tool("Edit")). Used by classifyFromArgs and categorizeTool.
const FILE_WRITE_TOOLS = new Set(['Write', 'Edit']);
const FILE_READ_TOOLS = new Set(['Read']);
const FILE_PATH_TOOLS = new Set([...FILE_WRITE_TOOLS, ...FILE_READ_TOOLS]);

/** A Bash call that runs `la`, as the step it is. */
interface LaCallInfo {
  kind: 'la';
  step: LaStep;
}

/** A Bash call that runs `la <app>`, named by the app and its leading words. */
interface AppCallInfo {
  kind: 'app';
  command: AppCommand;
}

type CallInfo = AgentPathInfo | LaCallInfo | AppCallInfo;

function isPathInfo(info: CallInfo | null): info is AgentPathInfo {
  return !!info && info.kind !== 'la' && info.kind !== 'app';
}

/** The app and the words an `la <app>` row names: `Slack`, `channel open`. */
function appCommandWords(command: AppCommand): { app: string; command: string } {
  return { app: messagingAppName(command.app) ?? command.app, command: command.words.join(' ') };
}

function appCommandTitle(command: AppCommand, t?: TFn): string {
  const words = appCommandWords(command);
  return t ? t('toolArtifact:tool.appCommand', words) : `${words.app} · ${words.command}`;
}

function appCommandActiveLabel(command: AppCommand, t?: TFn): string {
  const words = appCommandWords(command);
  return t ? t('toolArtifact:inProgress.appCommand', words) : `running ${words.app} ${words.command}...`;
}

/** A path an ordinary file tool names: its row reads in the tool's own words. */
function isPlainFile(info: CallInfo | null): boolean {
  return isPathInfo(info) && AGENT_PATH_TRAITS[info.kind].plainFile;
}

export function isPlainFileToolPath(toolName: string, filePath: string, root?: string | null): boolean {
  return isPlainFile(classifyFromArgs(toolName, { file_path: filePath }, root));
}

/**
 * What a call's args make it: the path a Read/Write/Edit names, or the `la`
 * step or `la <app>` command a Bash call runs. Null for all other calls.
 */
function classifyFromArgs(toolName: string, args: ToolCallArgs | undefined, root?: string | null): CallInfo | null {
  if (!args) return null;
  if (toolName === 'Bash') {
    const command = appCommandOf(toolName, args);
    if (command) return { kind: 'app', command };
    const step = laStepOf(toolName, args);
    return step ? { kind: 'la', step } : null;
  }
  if (!FILE_PATH_TOOLS.has(toolName)) return null;
  const fp = (args.file_path || args.filePath) as string | undefined;
  if (!fp) return null;
  const info = classifyAgentPath(fp, root);
  // Only reading the skill's own SKILL.md activates it. Its references are ordinary files.
  if (info.kind === 'skill' && (toolName !== 'Read' || !info.isEntry)) return { kind: 'file', rawPath: fp };
  // Memos are only ever read; a write to a memo path is an ordinary file write.
  return info.kind === 'memo' && FILE_WRITE_TOOLS.has(toolName) ? null : info;
}

/**
 * What a title reads beyond the call's own args: the call's record, whose
 * result's artifact carries a direct tool's vendor names and whose end says
 * whether an `la` step did what it says, and the computer root its paths
 * start with.
 */
export interface ToolTitleContext {
  /** The call's record, as the timeline, the tabs and the announcer hold it. */
  record?: ToolCallOutcome;
  root?: string | null;
  /** Names the app holds for the ids an `la` step names. */
  names?: LaNames;
}

/** What a title reads of a call's record: its result, and how it ended. */
export interface ToolCallOutcome {
  toolCallResult?: { content?: unknown; artifact?: ArtifactRecord } | null;
  isFailed?: boolean;
  _liveState?: LiveState;
}

/** The call failed: its record says so, or the live stream marked it. */
export function isFailedCall(record: Pick<ToolCallOutcome, 'isFailed' | '_liveState'>): boolean {
  return record.isFailed === true || record._liveState === 'failed';
}

function artifactOf(context: ToolTitleContext): ArtifactRecord | undefined {
  return context.record?.toolCallResult?.artifact;
}

/**
 * Whether an `la` step did what it says: its call returned a result that is
 * not a failure, by its record or by Bash's own `ERROR:` (`bashFailed`); a
 * call with no record keeps the generic row. A call whose
 * command moved to the background (its artifact names a `command_id`)
 * returned before the command did, so it says nothing of how the command ended.
 */
function laStepSettled(record: ToolCallOutcome | undefined): boolean {
  if (record?.toolCallResult == null || isFailedCall(record) || bashFailed(record.toolCallResult.content)) return false;
  return record.toolCallResult.artifact?.command_id == null;
}

export function getDisplayName(
  rawToolName: string,
  t?: TFn,
  args?: ToolCallArgs,
  context: ToolTitleContext = {},
): string {
  return displayNameOf(classifyFromArgs(rawToolName, args, context.root), rawToolName, t, context);
}

function displayNameOf(info: CallInfo | null, rawToolName: string, t: TFn | undefined, context: ToolTitleContext): string {
  if (info) {
    if (info.kind === 'app') return appCommandTitle(info.command, t);
    if (info.kind === 'skill') {
      return t ? t('toolArtifact:tool.skill') : 'Skill';
    }
    if (info.kind === 'memory') {
      const isWorkspaceTier = info.tier === 'workspace';
      if (isWorkspaceTier) return t ? t('toolArtifact:tool.workspaceMemory') : 'Workspace Memory';
      return t ? t('toolArtifact:tool.memory') : 'Memory';
    }
    if (info.kind === 'memo') {
      return t ? t('toolArtifact:tool.memo') : 'Memo';
    }
    if (info.kind === 'user-data') {
      return t ? t(`toolArtifact:tool.${info.entity}`) : entityLabel(info.entity);
    }
  }
  const direct = directToolDisplayName(rawToolName, artifactOf(context));
  if (direct) return direct;
  const config = toolEntry(rawToolName);
  if (t && config?.i18nKey) return t(`toolArtifact:tool.${config.i18nKey}`);
  return config?.displayName || rawToolName;
}

/** Title-case fallback when no `t` is supplied (tests, server-rendered logs). */
function entityLabel(entity: UserDataEntity): string {
  if (entity === 'user') return 'Account';
  return entity.charAt(0).toUpperCase() + entity.slice(1);
}

/** A subagent spawn, under either spelling the stream has used for it. */
export function isTaskTool(toolName: string | undefined): boolean {
  return toolName === 'Task' || toolName === 'task';
}

/**
 * Each path kind's glyph for a file tool's row, or null to keep the tool's
 * own. Exhaustive, so a new kind picks one.
 */
const PATH_ICONS: { [K in AgentPathKind]: (info: Extract<AgentPathInfo, { kind: K }>, write: boolean) => LucideIcon | null } = {
  file: () => null,
  drive: () => HardDrive,
  skill: () => Sparkles,
  memory: () => BookMarked,
  memo: () => BookText,
  // Automations take the glyph check_automations uses, so the file and the
  // tool read as one surface.
  'user-data': (info) => (info.entity === 'automations' ? Clock : User),
};

function pathIcon(info: AgentPathInfo, write: boolean): LucideIcon | null {
  // The table is keyed by kind, so the entry takes this info's own shape.
  const pick = PATH_ICONS[info.kind] as (info: AgentPathInfo, write: boolean) => LucideIcon | null;
  return pick(info, write);
}

export function getToolIcon(rawToolName: string, args?: ToolCallArgs, root?: string | null): LucideIcon {
  const info = classifyFromArgs(rawToolName, args, root);
  if (info?.kind === 'app') return MessagesSquare;
  const glyph = isPathInfo(info) ? pathIcon(info, FILE_WRITE_TOOLS.has(rawToolName)) : null;
  if (glyph) return glyph;
  if (parseDirectToolName(rawToolName)) return Plug;
  return toolEntry(rawToolName)?.icon || Wrench;
}

export function getInProgressText(rawToolName: string, toolCall: ToolCall | undefined, t?: TFn, root?: string | null): string {
  return inProgressTextOf(classifyFromArgs(rawToolName, toolCall?.args, root), rawToolName, toolCall?.args, t);
}

function inProgressTextOf(info: CallInfo | null, rawToolName: string, args: ToolCallArgs | undefined, t?: TFn): string {
  const tr: InProgressWords = t ? (key, opts) => t(`toolArtifact:inProgress.${key}`, opts) : null;

  // Path-aware variants for store-backed paths, and an `la` step. These
  // short-circuit the generic Read/Write/Edit/Bash branches below.
  if (info) {
    if (info.kind === 'la') return laActiveLabel(info.step, t);
    if (info.kind === 'app') return appCommandActiveLabel(info.command, t);
    if (info.kind === 'skill' && rawToolName === 'Read') {
      return info.name
        ? (tr?.('activatingSkillName', { name: info.name }) ?? `activating skill ${info.name}...`)
        : (tr?.('activatingSkill') ?? 'activating skill...');
    }
    if (info.kind === 'memory') {
      const topic = topicFromMemoryKey(info.key);
      const ws = info.tier === 'workspace';
      if (rawToolName === 'Read') {
        if (info.isIndex) {
          return ws
            ? (tr?.('readingWorkspaceMemory') ?? 'reading workspace memory...')
            : (tr?.('readingMemory') ?? 'reading memory...');
        }
        return ws
          ? (tr?.('readingWorkspaceMemoryTopic', { topic }) ?? `reading workspace memory about ${topic}...`)
          : (tr?.('readingMemoryTopic', { topic }) ?? `reading memory about ${topic}...`);
      }
      if (rawToolName === 'Write') {
        // Index writes shouldn't render the topic — `topicFromMemoryKey('memory.md')`
        // returns 'memory', which would print "adding memory memory...".
        if (info.isIndex) {
          return ws
            ? (tr?.('addingWorkspaceMemory') ?? 'adding workspace memory...')
            : (tr?.('addingMemory') ?? 'adding memory...');
        }
        return ws
          ? (tr?.('addingWorkspaceMemoryTopic', { topic }) ?? `adding workspace memory ${topic}...`)
          : (tr?.('addingMemoryTopic', { topic }) ?? `adding memory ${topic}...`);
      }
      if (rawToolName === 'Edit') {
        if (info.isIndex) {
          return ws
            ? (tr?.('updatingWorkspaceMemory') ?? 'updating workspace memory...')
            : (tr?.('updatingMemory') ?? 'updating memory...');
        }
        return ws
          ? (tr?.('updatingWorkspaceMemoryTopic', { topic }) ?? `updating workspace memory ${topic}...`)
          : (tr?.('updatingMemoryTopic', { topic }) ?? `updating memory ${topic}...`);
      }
    }
    if (info.kind === 'memo') {
      if (rawToolName === 'Read') {
        if (info.isIndex) {
          return tr?.('readingMemoIndex') ?? 'reading memo index...';
        }
        return tr?.('readingMemoSlug', { slug: info.key }) ?? `reading memo ${info.key}...`;
      }
    }
    if (info.kind === 'user-data') {
      const { entity } = info;
      // Write and Edit both surface as "updating": UserDataBackend and
      // AutomationsBackend apply either as changes to the canonical DB rows,
      // so the user-facing verb is the same.
      if (rawToolName === 'Read') {
        return tr?.(`reading_${entity}`) ?? `reading ${entity}...`;
      }
      return tr?.(`updating_${entity}`) ?? `updating ${entity}...`;
    }
  }

  const direct = parseDirectToolName(rawToolName);
  if (direct) {
    return direct.server
      ? (tr?.('callingServer', { server: direct.server }) ?? `calling ${direct.server}...`)
      : (tr?.('processing') ?? 'processing...');
  }

  const own = toolEntry(rawToolName)?.inProgress;
  if (own) return own(args, tr);

  switch (rawToolName) {
    case 'schedule_wakeup':
      if (quietArg(args)) return wakeupWords(t, 'endingQuietly', 'ending the check...');
      if (wakeupArgListed(args, 'triggers')) return wakeupWords(t, 'settingWakeups', 'setting wakeups...');
      if (wakeupArgListed(args, 'cancel')) return wakeupWords(t, 'cancellingWakeups', 'cancelling wakeups...');
      return wakeupWords(t, 'checkingWakeups', 'checking wakeups...');
    case 'Glob': {
      const pattern = args?.pattern;
      return pattern
        ? (tr?.('searchingPattern', { pattern }) ?? `searching '${pattern}'...`)
        : (tr?.('searching') ?? 'searching...');
    }
    case 'Grep': {
      const pattern = args?.pattern;
      return pattern
        ? (tr?.('searchingForPattern', { pattern }) ?? `searching for '${pattern}'...`)
        : (tr?.('searching') ?? 'searching...');
    }
    case 'WebSearch': {
      const query = args?.query;
      return query
        ? (tr?.('searchingQuery', { query }) ?? `searching '${query}'...`)
        : (tr?.('searching') ?? 'searching...');
    }
    case 'WebFetch': {
      try {
        const domain = args?.url ? new URL(args.url).hostname : null;
        return domain
          ? (tr?.('fetchingDomain', { domain }) ?? `fetching ${domain}...`)
          : (tr?.('fetching') ?? 'fetching...');
      } catch {
        return tr?.('fetching') ?? 'fetching...';
      }
    }
    case 'Write': {
      const fp = args?.file_path || args?.filePath || '';
      const name = fp.split('/').pop();
      return name
        ? (tr?.('writingFile', { name }) ?? `writing ${name}...`)
        : (tr?.('writing') ?? 'writing...');
    }
    case 'Read': {
      const fp = args?.file_path || args?.filePath || '';
      const name = fp.split('/').pop();
      return name
        ? (tr?.('readingFile', { name }) ?? `reading ${name}...`)
        : (tr?.('reading') ?? 'reading...');
    }
    case 'Edit': {
      const fp = args?.file_path || args?.filePath || '';
      const name = fp.split('/').pop();
      return name
        ? (tr?.('editingFile', { name }) ?? `editing ${name}...`)
        : (tr?.('editing') ?? 'editing...');
    }
    case 'CopyFile': {
      const name = typeof args?.source === 'string' ? args.source.split('/').pop() : '';
      return name
        ? (tr?.('copyingFile', { name }) ?? `copying ${name}...`)
        : (tr?.('copying') ?? 'copying...');
    }
    case 'Bash':
      return args?.description ? `${args.description}...` : (tr?.('runningCommand') ?? 'running command...');
    case 'ExecuteCode':
      return args?.description ? `${args.description}...` : (tr?.('executing') ?? 'executing...');
    case 'TaskOutput':
      return args?.timeout
        ? (tr?.('waitingForSubagent') ?? 'waiting for subagent...')
        : (tr?.('fetchingTaskOutput') ?? 'fetching task output...');
    case 'check_automations':
      return tr?.('checkingAutomations') ?? 'checking automations...';
    case 'ThreadStatus':
      return tr?.('checkingThreadStatus') ?? 'checking what is running...';
    case 'create_automation':
      return args?.name
        ? (tr?.('creatingName', { name: args.name }) ?? `creating ${args.name}...`)
        : (tr?.('creatingAutomation') ?? 'creating automation...');
    case 'manage_automation':
      return args?.action
        ? (tr?.('actionAutomation', { action: args.action }) ?? `${args.action} automation...`)
        : (tr?.('managingAutomation') ?? 'managing automation...');
    case 'send_message': {
      const app = sendTargetName(args?.target);
      return app
        ? (tr?.('sendingTo', { app }) ?? `sending to ${app}...`)
        : (tr?.('sendingMessage') ?? 'sending message...');
    }
    case 'list_message_targets':
      return tr?.('listingMessageTargets') ?? 'listing message targets...';
    case 'message_agent':
      return tr?.('sendingMessage') ?? 'sending message...';
    default:
      return tr?.('processing') ?? 'processing...';
  }
}

/**
 * The object a settled row names, as its pill. `t` names Home for an `la`
 * step; the rest are bare nouns (topic, slug, skill name) as the call gave them.
 */
export function getCompletedSummary(toolName: string, toolCall: ToolCall | undefined, t?: TFn, context: ToolTitleContext = {}): string | null {
  const args = toolCall?.args;
  if (!args) return null;
  // Path-aware summaries: emit just the meaningful object (skill name, topic,
  // memo slug). The verb is carried by getDisplayName / row label.
  const info = classifyFromArgs(toolName, args, context.root);
  if (info) {
    if (info.kind === 'la' && laStepSettled(context.record)) return laStepObject(info.step, t, context.names);
    if (info.kind === 'skill') return info.name || null;
    if (info.kind === 'memory') {
      // Index files: no pill — the row title already says "Read memory" /
      // "Added memory" etc., and the row itself becomes the click target.
      if (info.isIndex) return null;
      return topicFromMemoryKey(info.key) || null;
    }
    if (info.kind === 'memo') {
      if (info.isIndex) return null;
      return info.key || null;
    }
    if (info.kind === 'user-data') {
      // A profile row's title already names its file ("Read portfolio").
      // Automations are one file each, so the pill says which one.
      if (info.entity !== 'automations') return null;
      return info.rawPath.split('/').pop()?.replace(/\.json$/, '') || null;
    }
  }
  const own = toolEntry(toolName)?.summary;
  if (own) return own(args);
  // Direct MCP tools: the collapsed line masks account ids; the detail view does not.
  if (parseDirectToolName(toolName)) return summarizeDirectToolArgs(args);
  // The app a send was addressed to, or the shared thread a bot answered. With
  // no target it went to the turn's own conversation, which the call alone
  // does not name.
  if (toolName === 'send_message') return sendTargetName(args.target);
  // A turn can call it several times over; each row says what that call did.
  if (toolName === 'schedule_wakeup') return wakeupCallSummary(args, artifactOf(context), t);
  if (args.description) return args.description;
  if (args.symbol) return args.symbol;
  if (args.query) return args.query;
  if (args.pattern) return args.pattern;
  if (args.url) {
    try {
      return new URL(args.url).hostname;
    } catch {
      return args.url;
    }
  }
  if (args.file_path || args.filePath) {
    const fp = args.file_path || args.filePath;
    return fp!.split('/').pop() || null;
  }
  return null;
}

/** A `chat.wakeups` string, or its English when there is no `t`. */
function wakeupWords(t: TFn | undefined, key: string, fallback: string, options?: Record<string, unknown>): string {
  return t ? t(`chatView:chat.wakeups.${key}`, options) : fallback;
}

/**
 * `set 2 · ended the check`, or null for a call that only listed them. Read
 * from the result, so an entry or a quiet the tool refused is not counted. A
 * result from before it listed the entries still says whether quiet ended
 * the check; the entries then fall back to what the call asked for, as does
 * everything while the result has not arrived.
 */
function wakeupCallSummary(args: ToolCallArgs, artifact: unknown, t?: TFn): string | null {
  const result = typeof artifact === 'object' && artifact !== null ? artifact as Record<string, unknown> : {};
  const done = Array.isArray(result.set) && Array.isArray(result.cancelled)
    ? { set: result.set.length, cancelled: result.cancelled.length }
    : null;
  const set = done ? done.set : wakeupArgCount(args, 'triggers');
  const cancelled = done ? done.cancelled : wakeupArgCount(args, 'cancel');
  const ended = typeof result.quiet === 'boolean' ? result.quiet : !!quietArg(args);
  const parts: string[] = [];
  if (set) parts.push(wakeupWords(t, 'summarySet', `set ${set}`, { count: set }));
  if (!done && args.cancel === 'all') parts.push(wakeupWords(t, 'summaryCancelledAll', 'cancelled all'));
  else if (cancelled) parts.push(wakeupWords(t, 'summaryCancelled', `cancelled ${cancelled}`, { count: cancelled }));
  if (ended) parts.push(wakeupWords(t, 'summaryEnded', 'ended the check'));
  return parts.length ? parts.join(' · ') : null;
}

/**
 * Full live-row label for the Active state. For path-aware tools this is a
 * single coherent phrase ("Reading memory about <topic>") with no leading
 * noun; for generic tools we fall back to the historic
 * `${displayName} ${progressText}` concat.
 */
export function getActiveLabel(toolName: string, toolCall: ToolCall | undefined, t?: TFn, root?: string | null): string {
  const args = toolCall?.args;
  const info = classifyFromArgs(toolName, args, root);
  const pt = inProgressTextOf(info, toolName, args, t);
  // The in-progress text is already the full phrase for a store path and for
  // an `la` step; a plain file's is the tool's verb, after its name.
  if (info && !isPlainFile(info)) return pt;
  const dn = displayNameOf(info, toolName, t, { root });
  return pt ? `${dn} ${pt}` : dn;
}

/**
 * Title for completed timeline rows. Returns the past-tense verb phrase for
 * path-aware tools ("Read memory", "Added memory", "Activated skill") and the
 * generic displayName otherwise.
 *
 * The call's record is optional. A direct tool's vendor names ride on its
 * result's artifact: without it the title falls back to parsing the
 * model-facing name, which is lossy for an aliased one. An `la` step reads as
 * what it did only with a record saying it succeeded.
 */
export function getCompletedRowTitle(
  toolName: string,
  toolCall: ToolCall | undefined,
  t?: TFn,
  context: ToolTitleContext = {},
): string {
  const args = toolCall?.args;
  const info = classifyFromArgs(toolName, args, context.root);
  if (info) {
    if (info.kind === 'la' && laStepSettled(context.record)) return laCompletedTitle(info.step, t);
    if (info.kind === 'skill' && toolName === 'Read') {
      return t ? t('toolArtifact:completed.activatedSkill') : 'Activated skill';
    }
    if (info.kind === 'memory') {
      const ws = info.tier === 'workspace';
      if (toolName === 'Write') {
        return t ? t('toolArtifact:completed.addedMemory') : 'Added memory';
      }
      if (toolName === 'Edit') {
        return t ? t('toolArtifact:completed.updatedMemory') : 'Updated memory';
      }
      if (toolName === 'Read') {
        if (ws) return t ? t('toolArtifact:completed.readWorkspaceMemory') : 'Read workspace memory';
        return t ? t('toolArtifact:completed.readMemory') : 'Read memory';
      }
    }
    if (info.kind === 'memo') {
      if (toolName === 'Read') {
        if (info.isIndex) return t ? t('toolArtifact:completed.readMemoIndex') : 'Read memo index';
        return t ? t('toolArtifact:completed.readMemo') : 'Read memo';
      }
    }
    if (info.kind === 'user-data') {
      const { entity } = info;
      if (toolName === 'Read') {
        return t ? t(`toolArtifact:completed.read_${entity}`) : `Read ${entity}`;
      }
      return t ? t(`toolArtifact:completed.updated_${entity}`) : `Updated ${entity}`;
    }
  }
  return displayNameOf(info, toolName, t, context);
}

/**
 * Discriminator used by the content-aware accordion header. Maps a completed
 * tool call to a coarse category for counting. Memory is split into read vs
 * write so the header can collapse a mixed sequence into a single fragment
 * whose verb reflects whether anything was modified.
 */
export type ToolCategory =
  | 'skill'
  | 'memoryRead'
  | 'memoryWrite'
  | 'memo'        // Read on a memo path
  | 'profileRead'   // Read on .agents/user/profile/{user,portfolio,watchlist,preference}.json
  | 'profileWrite'  // Write/Edit on the same paths
  | 'automationsRead'   // Read on an automation's file in .agents/user/automations/
  | 'automationsWrite'  // Write/Edit on the same paths
  | 'code'
  | 'web'
  | 'search'      // Glob, Grep
  | 'fileRead'    // Read on a non-store path
  | 'fileEdit'    // Write/Edit/Save on a non-store path
  | 'generic';    // anything else (TaskOutput, MCP tools without artifacts, ...)

export function categorizeTool(toolName: string, toolCall: ToolCall | undefined, root?: string | null): ToolCategory {
  const args = toolCall?.args;
  const info = classifyFromArgs(toolName, args, root);
  // A plain file (a workspace or Drive file) goes by the tool, below.
  if (info && !isPlainFile(info)) {
    if (info.kind === 'skill') return 'skill';
    if (info.kind === 'memory') {
      return FILE_WRITE_TOOLS.has(toolName) ? 'memoryWrite' : 'memoryRead';
    }
    if (info.kind === 'memo') {
      return 'memo';
    }
    if (info.kind === 'user-data') {
      const write = FILE_WRITE_TOOLS.has(toolName);
      if (info.entity === 'automations') return write ? 'automationsWrite' : 'automationsRead';
      return write ? 'profileWrite' : 'profileRead';
    }
    // An `la` step manages the user's workspaces and threads rather than
    // running code of the agent's own, so a header counts it as a step.
    if (info.kind === 'la') return 'generic';
    // So does an `la <app>` command, which acts in a messaging app.
    if (info.kind === 'app') return 'generic';
  }
  if (toolName === 'ExecuteCode' || toolName === 'Bash') return 'code';
  if (toolName === 'WebSearch' || toolName === 'WebFetch') return 'web';
  if (toolName === 'Glob' || toolName === 'Grep') return 'search';
  if (FILE_READ_TOOLS.has(toolName)) return 'fileRead';
  if (FILE_WRITE_TOOLS.has(toolName)) return 'fileEdit';
  return 'generic';
}

function formatByteSize(bytes: number, t?: TFn): string | null {
  if (bytes < 100) return null;
  if (bytes < 1000) {
    return t ? t('toolArtifact:nChars', { count: bytes }) : `~${bytes} chars`;
  }
  const size = (bytes / 1000).toFixed(1);
  return t ? t('toolArtifact:nKB', { size }) : `~${size} KB`;
}

export function getPreparingText(toolName: string, argsLength: number, t?: TFn): string {
  const size = formatByteSize(argsLength, t);
  const sizeLabel = size ? ` (${size})` : '';
  const tr = t ? (key: string, opts?: Record<string, unknown>) => t(`toolArtifact:preparing.${key}`, opts) : null;

  switch (toolName) {
    case 'Write':
      return tr?.('writingCode', { size: sizeLabel }) ?? `writing code${sizeLabel}...`;
    case 'Edit':
      return tr?.('composingEdits', { size: sizeLabel }) ?? `composing edits${sizeLabel}...`;
    case 'Bash':
      return tr?.('preparingCommand', { size: sizeLabel }) ?? `preparing command${sizeLabel}...`;
    case 'ExecuteCode':
      return tr?.('composingCode', { size: sizeLabel }) ?? `composing code${sizeLabel}...`;
    case 'WebSearch':
      return tr?.('craftingSearch') ?? 'crafting search...';
    case 'WebFetch':
      return tr?.('preparingRequest') ?? 'preparing request...';
    case 'Grep':
      return tr?.('buildingSearchPattern') ?? 'building search pattern...';
    case 'send_message':
    case 'message_agent':
      return tr?.('composingMessage', { size: sizeLabel }) ?? `composing message${sizeLabel}...`;
    case 'list_message_targets':
      return tr?.('preparingRequest') ?? 'preparing request...';
    case 'ShowWidget':
      return tr?.('drawingWidget', { size: sizeLabel }) ?? `drawing widget${sizeLabel}...`;
    default:
      return tr?.('generating', { size: sizeLabel }) ?? `generating${sizeLabel}...`;
  }
}

/**
 * Detects if a tool result was truncated due to size and saved to filesystem.
 * Returns { isTruncated, filePath, preview } or { isTruncated: false }.
 */
export function parseTruncatedResult(content: string | null | undefined): ParseTruncatedResult {
  if (!content || typeof content !== 'string') return { isTruncated: false };

  if (!content.startsWith('Tool result too large')) return { isTruncated: false };

  // Extract the filesystem path
  const prefix = LARGE_TOOL_RESULTS_PREFIX.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const pathMatch = content.match(new RegExp(`saved in the filesystem at this path:\\s*(${prefix}\\S+)`));
  const filePath = pathMatch?.[1] || null;

  // Extract the preview (everything after the "head and tail" intro line)
  const previewMatch = content.match(/indicate omitted lines in the middle of the content\):\n\n([\s\S]*)$/);
  const rawPreview = previewMatch?.[1]?.trim() || '';

  return { isTruncated: true, filePath, preview: rawPreview };
}

/**
 * Strips `cat -n` style line number prefixes from content.
 * Matches lines like "     1\t..." or "  123\t..." and removes the prefix.
 * Only strips if the majority of lines match the pattern (to avoid false positives).
 */
export function stripLineNumbers(content: string | null | undefined): string | null | undefined {
  if (!content || typeof content !== 'string') return content;

  const lines = content.split('\n');
  // Check if content has line number prefixes: spaces + digits + tab
  const lineNumPattern = /^\s*\d+\t/;
  const matchCount = lines.filter((l) => lineNumPattern.test(l)).length;

  // Only strip if >50% of non-empty lines match the pattern
  const nonEmptyLines = lines.filter((l) => l.trim().length > 0).length;
  if (nonEmptyLines === 0 || matchCount / nonEmptyLines < 0.5) return content;

  return lines
    .map((line) => line.replace(lineNumPattern, ''))
    .join('\n');
}
