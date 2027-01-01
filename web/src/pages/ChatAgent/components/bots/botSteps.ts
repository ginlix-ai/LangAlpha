/**
 * The steps of a bot's running turn, as its opened live bubble lists them:
 * one row per thought and per call, in the order the turn took them, each
 * naming what it was about in a few words. The bubble's label is the newest
 * live step (`liveActivityKey`). Read from the turn's own records rather than
 * the transcript's live rows, which let a call go after a while though it
 * still runs, so a long call stays listed as running for as long as it runs.
 */
import type { TFunction } from 'i18next';
import type { PlanStep } from '@/types/chat';
import { clip, flattenMarkdown } from '@/lib/plainLine';
import { hostOf, readWebSearch, text } from '../charts/cardReaders';
import { planProgress } from '../messageList/requestPlans';
import { isCallRunning } from '../callState';
import { isFailedCall } from '../toolDisplayConfig';
import { isUserDataReadmePath } from '../../utils/agentPaths';
import { MESSAGE_TOOL } from '../../session/stream/toolCallChunks';
import { isToolResultFailure } from '../../session/subagents/subagentStatus';
import { activityKey, callActivity, type BotActivityKind } from './botActivity';

type Loose = Record<string, unknown>;

export interface BotStep {
  /** The call's id, or the thought's. */
  key: string;
  kind: BotActivityKind;
  /** The site a page read is on (`callActivity`). */
  site?: string;
  /** Still running. */
  live: boolean;
  /** A call that ended in an error. */
  failed?: boolean;
  /** Its place among the turn's events. */
  order: number;
  /** The call's record, for a call. */
  call?: Loose;
  /** The thought's record, for a thought. */
  thought?: Loose;
}

/** A read of the README beside the profile or the automations, which the
 *  transcript leaves out too (`buildRenderBlocks`): the agent checking a
 *  format, nothing the reader acts on. */
function readsSchemaDoc(call: Loose, root?: string | null): boolean {
  const a = ((call.toolCall as Loose | undefined)?.args ?? {}) as Loose;
  const path = a.file_path ?? a.filePath ?? a.path ?? a.filename;
  return typeof path === 'string' && isUserDataReadmePath(path, root);
}

/** A call that failed in its own words, where the shared check, which reads
 *  any result with an artifact as a success, cannot tell. A web search or
 *  fetch puts the error in its artifact (`search_refusal`, `_fetch_failed`);
 *  a command or script that exits nonzero opens its result with the `ERROR`
 *  envelope, whatever it is named as (an `la` command is a Bash call too). */
function reportsError(call: Loose, toolName: string, kind: BotActivityKind): boolean {
  const result = call.toolCallResult as Loose | undefined;
  const artifact = result?.artifact as Loose | undefined;
  if (kind === 'search' || kind === 'fetch') return typeof artifact?.error === 'string' && artifact.error !== '';
  // A command moved to the background returned before it ended.
  if ((toolName === 'ExecuteCode' || toolName === 'Bash') && artifact?.command_id == null) {
    return isToolResultFailure({ content: result?.content, status: result?.status });
  }
  return false;
}

/** The tools whose arguments the turn writes for a while (a script, a file,
 *  a message), read while they are still being written. */
const COMPOSED: Partial<Record<string, BotActivityKind>> = {
  ExecuteCode: 'compose',
  Bash: 'compose',
  Write: 'edit',
  Edit: 'edit',
  [MESSAGE_TOOL]: 'message',
};

/**
 * Every step of a turn, across its replies, in order. A call the bubble does
 * not name (the bot's own message, a plan, a question) is left out, as is a
 * thought with nothing in it. A script, file or message still being written
 * is the last step, live, until its call lands.
 */
export function turnSteps(replies: readonly Loose[], root?: string | null): BotStep[] {
  const steps: BotStep[] = [];
  const writing: BotStep[] = [];
  for (const reply of replies) {
    const thoughts = (reply.reasoningProcesses ?? {}) as Record<string, Loose>;
    const calls = (reply.toolCallProcesses ?? {}) as Record<string, Loose>;
    for (const segment of (reply.contentSegments ?? []) as Loose[]) {
      const order = typeof segment.order === 'number' ? segment.order : 0;
      if (segment.type === 'reasoning') {
        const id = segment.reasoningId as string;
        const thought = thoughts[id];
        if (!thought) continue;
        const live = thought.isReasoning === true;
        if (!live && !(typeof thought.content === 'string' && thought.content.trim())) continue;
        steps.push({ key: id, kind: 'think', live, order, thought });
      } else if (segment.type === 'tool_call') {
        const id = segment.toolCallId as string;
        const call = calls[id];
        if (!call) continue;
        const toolName = String(call.toolName ?? '');
        const activity = callActivity(toolName, call.toolCall as Loose | undefined, root);
        if (!activity || (toolName === 'Read' && readsSchemaDoc(call, root))) continue;
        const live = isCallRunning(call);
        const failed = !live && (isFailedCall(call) || reportsError(call, toolName, activity.kind));
        steps.push({ ...activity, key: id, live, ...(failed ? { failed: true } : {}), order, call });
      }
    }
    for (const [index, pending] of Object.entries((reply.pendingToolCallChunks ?? {}) as Record<string, Loose>)) {
      const kind = COMPOSED[String(pending.toolName ?? '')];
      if (kind) writing.push({ key: `writing-${(pending.toolCallId as string | null) ?? index}`, kind, live: true, order: Infinity });
    }
  }
  steps.sort((a, b) => a.order - b.order);
  return [...steps, ...writing];
}

/** What the turn is doing now, as a key (`activityKey`): its newest live
 *  step, or null when nothing is in flight. */
export function liveActivityKey(steps: readonly BotStep[]): string | null {
  const step = steps.findLast((s) => s.live);
  return step ? activityKey(step) : null;
}

/** A running turn's work, as its opened live bubble lists it. */
export interface BotTurnWork {
  steps: readonly BotStep[];
  /** Where the plan's current item began (`planItemSince`). */
  planSince: number;
}

export function turnWork(replies: readonly Loose[], root?: string | null): BotTurnWork {
  const snapshots = replies.flatMap((reply) => (reply.planSnapshots ?? []) as { order: number; steps: readonly PlanStep[] }[]);
  return { steps: turnSteps(replies, root), planSince: planItemSince(snapshots) };
}

/**
 * Where the plan's current item began, by event order: the plan update that
 * moved it there. The rows from there on are that item's. `-Infinity` when no
 * update says (the item has been current from the start). An item is known by
 * its place and its title, since an update may replace the whole plan and put
 * a new item where the old one stood.
 */
export function planItemSince(snapshots: readonly { order: number; steps: readonly PlanStep[] }[]): number {
  let since = Number.NEGATIVE_INFINITY;
  let current: string | null = null;
  for (const snapshot of [...snapshots].sort((a, b) => a.order - b.order)) {
    const { current: running, total } = planProgress(snapshot.steps);
    // Once every item is done the last one stays current, as the bubble
    // shows it, so finishing it keeps the rows it had.
    const at = running >= 0 ? running : total > 0 ? total - 1 : null;
    const item = `${at}\u0000${at === null ? '' : (snapshot.steps[at]?.title ?? '')}`;
    if (item !== current) {
      if (current !== null) since = snapshot.order;
      current = item;
    }
  }
  return since;
}

const args = (step: BotStep): Loose => ((step.call?.toolCall as Loose | undefined)?.args ?? {}) as Loose;
const result = (step: BotStep): Loose | undefined => step.call?.toolCallResult as Loose | undefined;

function lastSegment(path: unknown): string | undefined {
  if (typeof path !== 'string' || !path) return undefined;
  const parts = path.replace(/\/+$/, '').split('/');
  return parts[parts.length - 1] || undefined;
}

/** What the step's row says it did: "Searched the web", "Reading". */
export function stepVerb(step: BotStep, t: TFunction): string {
  if (step.kind === 'think') {
    if (step.live) return t('bots:live.steps.thinking');
    const ms = step.thought?.elapsedMs;
    return typeof ms === 'number' && ms > 0
      ? t('bots:live.steps.thoughtFor', { seconds: Math.max(1, Math.round(ms / 1000)) })
      : t('bots:live.steps.thought');
  }
  if (step.kind === 'generic') {
    return String(step.call?.toolName ?? '') || t('bots:live.activity.generic');
  }
  return t(`bots:live.steps.${step.kind}.${step.live ? 'running' : step.failed ? 'failed' : 'done'}`);
}

/** What the step was about, in a few words: the query, the site, the file,
 *  what a script was for. Never the code itself. */
export function stepSubject(step: BotStep): string {
  const a = args(step);
  switch (step.kind) {
    case 'search': return typeof a.query === 'string' ? `"${a.query}"` : '';
    case 'fetch': return hostOf(text(a.url));
    case 'code': return typeof a.description === 'string' ? a.description : '';
    case 'files': return typeof a.pattern === 'string' ? a.pattern : '';
    case 'read': case 'edit': case 'memory': case 'remember': case 'skill':
      return lastSegment(a.file_path ?? a.path) ?? '';
    default: return '';
  }
}

/** The small figure at the row's end: a search's result count, else how long
 *  a finished call took, or for a tool named by itself, that it failed. */
export function stepMeta(step: BotStep, t: TFunction): string {
  if (step.live) return '';
  // A tool the row names by itself has no verb to say it failed.
  if (step.failed && step.kind === 'generic') return t('bots:live.steps.failed');
  if (step.kind === 'search') {
    const hits = readWebSearch(result(step)?.artifact as Loose | undefined).hits.length;
    if (hits) return t('bots:live.steps.results', { count: hits });
  }
  const started = step.call?._createdAt;
  const settled = step.call?._settledAt;
  if (typeof started === 'number' && typeof settled === 'number' && settled > started) {
    const s = (settled - started) / 1000;
    return t('bots:live.steps.seconds', { seconds: s < 10 ? s.toFixed(1) : Math.round(s) });
  }
  return '';
}

/** A call's result as plain text, whatever shape its content came in. */
export function resultText(step: BotStep): string {
  const content = result(step)?.content;
  if (typeof content === 'string') return content;
  if (Array.isArray(content)) {
    return content.map((part) => (typeof part === 'string' ? part : typeof (part as Loose)?.text === 'string' ? (part as Loose).text as string : '')).join('\n');
  }
  return '';
}

/** What a step's details hold, by kind. */
export type StepDetail =
  | { type: 'thought'; text: string }
  | { type: 'search'; query: string; hits: { title: string; domain: string }[]; more: number }
  | { type: 'text'; head: string; body: string; tail?: boolean }
  | null;

/** What a row names in its details above what came back: the page, file or
 *  pattern it worked on, else what it said it was for. */
function detailHead(a: Loose): string {
  for (const key of ['url', 'file_path', 'pattern', 'path', 'description'] as const) {
    if (typeof a[key] === 'string' && a[key]) return a[key] as string;
  }
  return '';
}

const hasResult = (step: BotStep): boolean => {
  const content = result(step)?.content;
  return content !== undefined && content !== null && content !== '';
};

/** Whether a step has details to open, by the same rules `stepDetail` shows
 *  them by, without reading them (that can mean flattening a whole page). */
export function hasDetail(step: BotStep): boolean {
  if (step.kind === 'think') return typeof step.thought?.content === 'string' && step.thought.content.trim() !== '';
  if (!step.call) return false;
  const a = args(step);
  if (step.kind === 'search') return (typeof a.query === 'string' && a.query !== '') || result(step)?.artifact !== undefined || (!!step.failed && hasResult(step));
  if (step.kind === 'code') return (typeof a.description === 'string' && a.description !== '') || hasResult(step);
  return detailHead(a) !== '' || (hasResult(step) && (step.kind !== 'edit' || !!step.failed));
}

const SEARCH_HITS = 3;
const TEXT_CHARS = 600;
const TAIL_LINES = 6;

export function stepDetail(step: BotStep): StepDetail {
  if (step.kind === 'think') {
    const text = typeof step.thought?.content === 'string' ? step.thought.content : '';
    return text.trim() ? { type: 'thought', text } : null;
  }
  if (!step.call) return null;
  const a = args(step);
  if (step.kind === 'search' && step.failed) {
    // A refused search says why where its hits would be.
    const body = clip(flattenMarkdown(resultText(step).slice(0, TEXT_CHARS * 4)), TEXT_CHARS);
    const head = typeof a.query === 'string' ? a.query : '';
    return head || body ? { type: 'text', head, body } : null;
  }
  if (step.kind === 'search') {
    const { query, hits } = readWebSearch(result(step)?.artifact as Loose | undefined);
    const shown = hits.slice(0, SEARCH_HITS).map((hit) => ({ title: hit.title ?? hit.domain, domain: hit.domain }));
    const q = query ?? (typeof a.query === 'string' ? a.query : '');
    if (!q && !shown.length) return null;
    return { type: 'search', query: q, hits: shown, more: Math.max(0, hits.length - shown.length) };
  }
  const text = resultText(step);
  if (step.kind === 'code') {
    // The end of what it printed, where a script says what it found.
    // Only the end is shown, so only the end is split: an output can be long.
    const lines = text.slice(-TEXT_CHARS * 8).trimEnd().split('\n');
    const body = lines.slice(-TAIL_LINES).join('\n');
    const head = typeof a.description === 'string' ? a.description : '';
    return head || body ? { type: 'text', head, body, tail: lines.length > TAIL_LINES } : null;
  }
  const head = detailHead(a);
  // Only the start is shown, so only the start is flattened: a page read can
  // run to tens of thousands of characters.
  // An edit's result only says it worked; one that failed says why.
  const body = step.kind === 'edit' && !step.failed ? '' : clip(flattenMarkdown(text.slice(0, TEXT_CHARS * 4)), TEXT_CHARS);
  return head || body ? { type: 'text', head, body } : null;
}
