/**
 * Thread CRUD, sharing and compaction endpoints.
 */
import { api, type RequestConfig } from '@/api/client';
import { authSessionCheck } from '@/lib/authResets';
import { apiErrorStatus } from '@/api/errors';
import type { Thread, ThreadHandleHit, ThreadsResponse } from '@/types/api';
import type { WakeupCancelResponse, WakeupsResponse } from '@/types/wakeups';
import type { CommandOutput, CommandOutputSource, CommandStopResponse, CommandsResponse } from '@/types/commands';
import type { Automation } from '@/types/automation';

export interface ThreadCreatedInfo {
  thread_id: string;
  workspace_id: string;
  /** Null in a shared workspace, whose threads carry no number. */
  thread_index: number | null;
  title: string;
  msg_type: string;
  /** The tuning overrides the create stored, echoed back; null follows Settings. */
  reasoning_effort?: string | null;
  fast_mode?: boolean | null;
}

/**
 * Pre-create a thread via POST /api/v1/threads — one round-trip, plain 201.
 *
 * Resolves with the created row so the caller can navigate and paint the
 * sidebar row immediately. The generated title is NOT awaited here: it lands
 * on the lifecycle feed's `thread_title` event (and on the next list refetch),
 * which is the single delivery path for it. A `title` the caller names is
 * stored as given and none is generated. Rejects on HTTP failure or timeout —
 * callers fall back to the legacy `__default__` send path.
 */
export async function createThreadWithTitle(opts: {
  workspaceId?: string | null;
  /** May be empty when `title` is given. */
  firstQuery: string;
  /** The thread's title, in place of one generated from `firstQuery`. */
  title?: string;
  platform?: string | null;
  /** Lets title generation resolve relative dates ("today") on the user's
   *  wall clock; the server reads UTC without it. */
  timezone?: string;
  /** The model the first message goes to, null for the account's default. */
  llmModel?: string | null;
  /** Left out, the thread stores no value and follows the owner's default. */
  subagentsAllowed?: boolean;
  /** In a shared workspace, start the thread shared with everyone there;
   *  left out, it is the starter's alone. */
  sharedWithWorkspace?: boolean;
  /** The thread's own effort and fast mode, picked before it existed. Left
   *  out, the thread follows Settings. */
  reasoningEffort?: string;
  fastMode?: boolean;
  timeoutMs?: number;
}): Promise<ThreadCreatedInfo> {
  const {
    workspaceId, firstQuery, title, platform, timezone, llmModel, subagentsAllowed, reasoningEffort, fastMode, sharedWithWorkspace,
    timeoutMs = 8000,
  } = opts;

  const body: Record<string, unknown> = { first_query: firstQuery };
  if (title) body.title = title;
  if (workspaceId) body.workspace_id = workspaceId;
  if (platform) body.platform = platform;
  if (timezone) body.timezone = timezone;
  if (llmModel !== undefined) body.llm_model = llmModel;
  if (subagentsAllowed !== undefined) body.subagents_allowed = subagentsAllowed;
  if (reasoningEffort !== undefined) body.reasoning_effort = reasoningEffort;
  if (fastMode !== undefined) body.fast_mode = fastMode;
  if (sharedWithWorkspace) body.shared_with_workspace = true;

  const { data } = await api.post<ThreadCreatedInfo>('/api/v1/threads', body, { timeout: timeoutMs });
  return data;
}

/** The thread after the change, and whether making it private turned its link off. */
export type ThreadVisibilityResult = Thread & { link_turned_off?: boolean };

/**
 * Share a shared workspace's thread with everyone in it, or make it its
 * starter's alone again. Answers the thread as `getThread` reads it after the
 * change; a 409 (`others_sent`) means someone else has written in it.
 */
export async function setThreadVisibility(threadId: string, sharedWithWorkspace: boolean): Promise<ThreadVisibilityResult> {
  const { data } = await api.put<ThreadVisibilityResult>(`/api/v1/threads/${threadId}/visibility`, {
    shared_with_workspace: sharedWithWorkspace,
  });
  return data;
}

/**
 * Get a single thread by ID (used to resolve workspace_id on direct URL access)
 * @param {string} threadId - The thread ID
 * @returns {Promise<Object>} Thread object with workspace_id, thread_id, title, etc.
 */
export async function getThread(threadId: string): Promise<Thread> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get<Thread>(`/api/v1/threads/${threadId}`);
  return data;
}

/**
 * The thread a handle names, or null when none the caller may read does:
 * the server answers 404 for both. Case-insensitive, and a handle a thread
 * was given before its title keeps resolving.
 */
export async function getThreadByHandle(handle: string, signal?: AbortSignal): Promise<ThreadHandleHit | null> {
  try {
    const { data } = await api.get<ThreadHandleHit>(`/api/v1/threads/by-handle/${encodeURIComponent(handle)}`, { signal });
    return data;
  } catch (err) {
    if (apiErrorStatus(err) === 404) return null;
    throw err;
  }
}

export interface ThreadForkResult {
  /** The new thread, as `GET /threads/{id}` reads it. */
  thread: Thread;
  /** Turns the fork shows from the threads it came from, which it does not hold. */
  turns_borrowed: number;
}

export interface SideChatSummary {
  thread_id: string;
  title: string | null;
}

export async function getSideChats(parentId: string, signal?: AbortSignal) {
  const { data } = await api.get<SideChatSummary[]>(
    `/api/v1/threads/${parentId}/side-chats`, { signal },
  );
  return data;
}

type SideChatRange = { from_turn: number; to_turn: number; bookmark: string; more: boolean; reset_prefixes?: string[] | null };
type SideChatContext = { kind: 'no_new_turns' } | { kind: 'not_shared'; missing: string[] }
  | (SideChatRange & ({ kind: 'reference' } | { kind: 'quote'; text: string }));

// A token refresh is shared with other requests. Stop waiting for it at
// the caller's deadline without cancelling refresh for everyone else.
async function untilAborted<T>(signal: AbortSignal, call: () => Promise<T>): Promise<T> {
  signal.throwIfAborted();
  let abort: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    abort = () => reject(signal.reason);
    signal.addEventListener('abort', abort, { once: true });
  });
  try {
    return await Promise.race([call(), cancelled]);
  } finally {
    signal.removeEventListener('abort', abort!);
  }
}

/** Only needed after a steering POST lost its acknowledgement. */
export async function missingThreadShares(parentId: string, keys: string[], signal: AbortSignal) {
  const { data } = await untilAborted(signal, () => api.post<string[]>(
    `/api/v1/threads/${parentId}/missing-shares`, { share_keys: keys }, { signal },
  ));
  return new Set(data);
}

export async function getSideChatContext(
  parentId: string, sideId: string, after: string | null, signal: AbortSignal, shareKeys: string[],
): Promise<SideChatContext> {
  const path = `/api/v1/threads/${parentId}/side-chats/${sideId}/context`;
  const { data } = await untilAborted(signal, () => api.post<SideChatContext>(
    path, { share_keys: shareKeys }, { signal, params: after ? { after } : undefined },
  ));
  return data;
}

/** A fork with its own turn stream and no navigation entry. */
export async function startSideChat(source: string, creationKey: string): Promise<string> {
  const signal = AbortSignal.timeout(30_000);
  const { data } = await untilAborted(signal, () => api.post<{ thread_id: string }>(
    `/api/v1/threads/${source}/side-chat`, { creation_key: creationKey }, { signal },
  ));
  return data.thread_id;
}

/**
 * Make a new thread that carries on from this one through a turn. The new
 * thread starts no run; the user's next send to it is an ordinary send. A
 * refusal (409 while the turn is unfinished or the chat moved, 404, 400)
 * carries `detail.message` written for the user.
 */
export async function forkThread(
  threadId: string,
  opts: { turnIndex: number; title?: string; platform?: string },
): Promise<ThreadForkResult> {
  if (!threadId) throw new Error('Thread ID is required');
  const body: Record<string, unknown> = { turn_index: opts.turnIndex };
  if (opts.title) body.title = opts.title;
  if (opts.platform) body.platform = opts.platform;
  const { data } = await api.post<ThreadForkResult>(`/api/v1/threads/${threadId}/fork`, body);
  return data;
}

/**
 * How many forks borrow this thread's history, which they stop showing once
 * it is deleted.
 */
export async function getThreadForkCount(threadId: string): Promise<number> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get<{ count: number }>(`/api/v1/threads/${threadId}/fork-count`);
  return typeof data?.count === 'number' ? data.count : 0;
}

export interface MarketWatchResponse {
  thread_id: string;
  symbols: string[];
}

/**
 * Fetch the thread's current market-watch list (the tickers the agent is
 * live-stamping). Returns an empty `symbols` array when watch is off. Used
 * to seed the persistent watch chip on thread load and to refetch after a
 * turn.
 */
export async function fetchMarketWatch(threadId: string): Promise<MarketWatchResponse> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get<MarketWatchResponse>(`/api/v1/threads/${threadId}/market-watch`);
  return data;
}

/** The thread's wakeups: pending ones, those that ended in the last day, and
 *  price targets set before wakeups existed. */
export async function fetchWakeups(threadId: string): Promise<WakeupsResponse> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get<WakeupsResponse>(`/api/v1/threads/${threadId}/wakeups`);
  return data;
}

/** The automations saved from the thread, whose runs may report to it and
 *  whose stop notice reaches it. The newest 50, which is more than a thread
 *  saves. */
export async function fetchAutomationsSavedFrom(threadId: string): Promise<Automation[]> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get<{ automations: Automation[] }>('/api/v1/automations', {
    params: { saved_from_thread_id: threadId, limit: 50 },
  });
  return data.automations;
}

/** Cancel the named wakeups, or every one with `'all'`. The answer carries each
 *  outcome and the listing as it stands, so a `too_late` one shows where it is;
 *  the listing is null when the server could not read it after the cancel. */
export async function cancelWakeups(
  threadId: string,
  which: readonly string[] | 'all',
): Promise<WakeupCancelResponse> {
  if (!threadId) throw new Error('Thread ID is required');
  const body = which === 'all' ? { all: true } : { wakeup_ids: which };
  const { data } = await api.post<WakeupCancelResponse>(`/api/v1/threads/${threadId}/wakeups/cancel`, body);
  return data;
}

/** The thread's background commands: those still running and those that
 *  ended, newest first. */
export async function fetchCommands(threadId: string): Promise<CommandsResponse> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get<CommandsResponse>(`/api/v1/threads/${threadId}/commands`);
  return data;
}

/** What a running call's command, or a background command, has printed so far.
 *  `ended` asks for a call that is over and never answered, whose command's log is all there is of it. */
export async function fetchCommandOutput(
  threadId: string, source: CommandOutputSource, { ended = false, signal }: { ended?: boolean; signal?: AbortSignal } = {},
): Promise<CommandOutput> {
  const thread = `/api/v1/threads/${threadId}`;
  const { data } = 'commandId' in source
    ? await api.get<CommandOutput>(`${thread}/commands/${encodeURIComponent(source.commandId)}/output`, { signal })
    : await api.get<CommandOutput>(`${thread}/call-output`, { params: { tool_call_id: source.toolCallId, agent: source.agent, ...(ended && { ended }) }, signal });
  return data;
}

/** Why a thread's context could not be broken down: its computer is not
 *  running, the agent keeps no count, or the thread's model could not be
 *  resolved. The panel words only the first; the rest show the window alone. */
export type ThreadContextUnavailable = 'computer_stopped' | 'no_compaction' | 'refused';

/** Parts of the current Claude Code session's prefix or the next call's prefix. */
export type ThreadContextPart = 'system' | 'tools' | 'mcp' | 'skills' | 'memory' | 'environment';

/** Empty parts are explicit zeros. Missing counts are unknown, including
 *  on older servers that returned only part of the prefix.
 *  When the breakdown is unavailable, `parts` is null and `reason` says why. */
export interface ThreadContextResponse {
  thread_id: string;
  parts: Partial<Record<ThreadContextPart, number>> | null;
  reason?: ThreadContextUnavailable;
}

/** Counted on request, which takes the server about half a second, so it is
 *  read when the context panel opens rather than with every call. */
export async function fetchThreadContext(threadId: string): Promise<ThreadContextResponse> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get<ThreadContextResponse>(`/api/v1/threads/${threadId}/context`);
  return data;
}

/** Stop a background command. A stopped command does not report back. */
export async function stopCommand(threadId: string, commandId: string): Promise<CommandStopResponse> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.post<CommandStopResponse>(
    `/api/v1/threads/${threadId}/commands/${encodeURIComponent(commandId)}/stop`,
  );
  return data;
}

/**
 * Get all threads for a specific workspace
 * @param {string} workspaceId - The workspace ID
 * @param {number} limit - Maximum threads to return (default: 20)
 * @param {number} offset - Pagination offset (default: 0)
 * @returns {Promise<Object>} Response with threads array, total, limit, offset
 */
/** The most threads one read of a workspace's list returns. */
export const THREAD_LIST_MAX = 100;

export async function getWorkspaceThreads(
  workspaceId: string,
  limit: number = 20,
  offset: number = 0,
  platformPrefix: string | null = null,
  archived: boolean = false,
  hideBotWork: boolean = false,
) {
  if (!workspaceId) throw new Error('Workspace ID is required');
  const params: Record<string, string | number | boolean> = { workspace_id: workspaceId, limit, offset };
  if (platformPrefix) params.platform_prefix = platformPrefix;
  // Only sent when true — the hot path never carries archived rows.
  if (archived) params.archived = true;
  // Leaves out what the caller's own bots handed work to, which the sidebar
  // can list under each bot instead.
  if (hideBotWork) params.bot_work = false;
  const { data } = await api.get('/api/v1/threads', { params });
  return data;
}

/**
 * Get recent threads across all workspaces for the current user.
 * Uses the same /api/v1/threads endpoint but omits workspace_id so the server
 * returns threads across every workspace the user owns, sorted by updated_at.
 */
export async function getRecentThreads(limit: number = 20, offset: number = 0) {
  const { data } = await api.get<ThreadsResponse>('/api/v1/threads', {
    params: { limit, offset, sort_by: 'updated_at', sort_order: 'desc' },
  });
  return data;
}

/**
 * Delete a thread
 * @param {string} threadId - The thread ID to delete
 * @returns {Promise<Object>} Response with success, thread_id, and message
 */
export async function deleteThread(threadId: string) {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.delete(`/api/v1/threads/${threadId}`);
  return data;
}

export interface ThreadUpdates {
  title?: string | null;
  is_pinned?: boolean;
  archived?: boolean;
  /** `null` returns the thread to the account default. A name the server
   *  cannot resolve is refused with a 400. */
  llm_model?: string | null;
  /** Whether the agent may hand work to subagents on this thread. `null`
   *  returns it to following the user's default. */
  subagents_allowed?: boolean | null;
  /** The thread's own reasoning effort, stored as sent. `null` returns it to
   *  following Settings. */
  reasoning_effort?: string | null;
  /** The thread's own fast mode, stored as sent. `null` returns it to
   *  following Settings. */
  fast_mode?: boolean | null;
}

/**
 * Update user-editable thread fields (title, pin, archive, model, subagents,
 * effort, fast mode) via PATCH.
 * Only the keys present in `updates` are applied server-side.
 */
export async function updateThread(threadId: string, updates: ThreadUpdates, config?: RequestConfig): Promise<Thread> {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.patch<Thread>(`/api/v1/threads/${threadId}`, updates, config);
  return data;
}

/**
 * A queue per thread: each write starts once the one before it settles, so a
 * thread's writes reach the server in the order made, from whichever surface
 * makes them, and an earlier one can never land last. A write still waiting
 * when the user signs out is dropped rather than sent under the next session.
 */
function perThreadQueue() {
  const tails = new Map<string, Promise<unknown>>();
  return <T>(threadId: string, run: () => Promise<T>): Promise<T> => {
    const sameSession = authSessionCheck();
    const write = (tails.get(threadId) ?? Promise.resolve()).then(() => {
      if (!sameSession()) throw new Error('Signed out before the write was sent');
      return run();
    });
    const settled = write.catch(() => undefined);
    tails.set(threadId, settled);
    void settled.then(() => {
      if (tails.get(threadId) === settled) tails.delete(threadId);
    });
    return write;
  };
}

const titleWrites = perThreadQueue();
const shareWrites = perThreadQueue();
// A queued write that never answers would hold back every write behind it, so
// each one gives up after this long and lets the next go.
const QUEUED_WRITE_TIMEOUT_MS = 30_000;

/**
 * Update a thread's title, after any title write before it (the sidebar's
 * field and the gallery's dialog both write it).
 * @param {string} threadId - The thread ID to update
 * @param {string} title - New thread title (max 255 chars, can be null to clear)
 * @returns {Promise<Object>} Updated thread object
 */
export function updateThreadTitle(threadId: string, title: string | null) {
  return titleWrites(threadId, () => updateThread(threadId, { title }, { timeout: QUEUED_WRITE_TIMEOUT_MS }));
}

// --- Streaming (fetch + ReadableStream; the API client does not stream) ---

/**
 * Get current share status for a thread
 * @param {string} threadId
 * @returns {Promise<Object>} { is_shared, share_token, share_url, permissions }
 */
export async function getThreadShareStatus(threadId: string) {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.get(`/api/v1/threads/${threadId}/share`);
  return data;
}

/**
 * Update sharing settings for a thread, after any sharing write before it
 * (the chat header's panel and the sidebar's dialog both write them).
 * @param {string} threadId
 * @param {Object} body - { is_shared: bool, permissions?: { allow_files?: bool, allow_download?: bool } }
 * @returns {Promise<Object>} { is_shared, share_token, share_url, permissions }
 */
export function updateThreadSharing(threadId: string, body: Record<string, unknown>) {
  if (!threadId) return Promise.reject(new Error('Thread ID is required'));
  return shareWrites(threadId, async () => {
    const { data } = await api.post(`/api/v1/threads/${threadId}/share`, body, { timeout: QUEUED_WRITE_TIMEOUT_MS });
    return data;
  });
}

// --- Compaction ---

// The endpoint path `/summarize` and the `summarizeThread` function name are
// preserved for REST contract compatibility.

export async function summarizeThread(threadId: string) {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.post(`/api/v1/threads/${threadId}/summarize`);
  return data;
}

export async function offloadThread(threadId: string) {
  if (!threadId) throw new Error('Thread ID is required');
  const { data } = await api.post(`/api/v1/threads/${threadId}/offload`);
  return data;
}

/** Who paid for a model call: the deployment, the user's own key, or a plan
 *  they signed in to. `member` is another member's call in a shared thread,
 *  whose payer and cost are theirs, so it comes with tokens only. */
export type UsageBillingType = 'platform' | 'byok' | 'oauth' | 'member';

export interface ThreadUsageModel {
  model: string;
  billing_type: UsageBillingType;
  tokens: number;
  list_value_usd: number;
  charged_credits: number;
}

/** What a web call did, whichever provider answered it. */
export type WebCallKind = 'search' | 'pages' | 'images' | 'research' | 'other';

export interface ThreadUsageVendor {
  vendor: string;
  label: string;
  charged_credits: number;
  /** `site` where the vendor lists its calls by channel (`reddit.search`). */
  calls: { tool: string; site: string | null; count: number }[];
}

export interface ThreadUsageComputer {
  /** Null for a run recorded with no size. */
  resource_tier: string | null;
  seconds: number;
}

export interface ThreadUsageSubagent {
  task_id: string;
  description: string | null;
  subagent_type: string | null;
  tokens: number;
  charged_credits: number;
  /** At list price, whoever paid. */
  list_value_usd: number;
  billing_types: UsageBillingType[];
}

/** What some finished runs used, subagents included. A run in flight is
 *  counted once it settles. */
export interface UsageTotals {
  /** `input` is fresh input: the cached reads and cache writes are apart. */
  tokens: { input: number; cached: number; cache_write: number; output: number; total: number };
  charged_credits: number;
  /** The share of `charged_credits` the model calls took, tools and data calls apart. */
  model_credits: number;
  credits_per_usd: number;
  models: ThreadUsageModel[];
  tools: { charged_credits: number; services: { name: string; kind: WebCallKind; count: number }[] };
  /** Paid data calls the agent's code made on a vendor account the deployment holds. */
  data_calls: ThreadUsageVendor[];
  /** How long the thread's metered computers were up while it worked, by size.
   *  Absent from a server older than this page. */
  computers?: ThreadUsageComputer[];
}

export interface ThreadUsage extends UsageTotals {
  subagents: ThreadUsageSubagent[];
}

/** A part of a bot's usage, already in its totals. */
export interface UsageShare {
  tokens: number;
  charged_credits: number;
  /** What the user's own keys and plans served, at list price. */
  own_value_usd: number;
  /** Who paid for the user's own model calls in it. */
  billing_types: UsageBillingType[];
}

export interface BotUsageThread extends UsageShare {
  thread_id: string;
  title: string | null;
}

/** All a bot has used: its own conversation and every thread it handed work to. */
export interface BotUsage extends UsageTotals {
  bot_id: string;
  name: string;
  conversation: UsageShare;
  /** The share and the count cover every thread. `threads` names the first
   *  hundred of those not in `deleted`, most tokens first. */
  handed_off: UsageShare & {
    thread_count: number;
    threads: BotUsageThread[];
    deleted: UsageShare & { thread_count: number };
  };
}

export async function getThreadUsage(threadId: string): Promise<ThreadUsage> {
  const { data } = await api.get<ThreadUsage>(`/api/v1/threads/${threadId}/usage`);
  return data;
}

export async function getBotUsage(botId: string): Promise<BotUsage> {
  const { data } = await api.get<BotUsage>(`/api/v1/bots/${encodeURIComponent(botId)}/usage`);
  return data;
}

// --- Skills ---
