/** Automation types: the wire shapes of `/api/v1/automations*` (src/server/models/automation.py). */

import type { Speed } from './api';
import type { PackAutomationTriggers } from '@/packs/wire';

export interface DeliveryConfig {
  methods: string[];
}

/** `executing` is an automation a pack's trigger fired, mid-run; cron and
 *  once automations stay `active` while they run, and only their execution
 *  row says `running`. */
export type AutomationStatus = 'active' | 'paused' | 'completed' | 'disabled' | 'executing';

/** `waiting` is a firing held until the turn running in its thread ends, or
 *  until the computer its turn runs on can be reached (`wait_reason`);
 *  `skipped` is one that never ran, and is not a failure. */
export type ExecutionStatus = 'pending' | 'waiting' | 'running' | 'completed' | 'failed' | 'timeout' | 'skipped';

/** Why a run was skipped: the reader chose to, its thread stayed busy (or an
 *  earlier firing was already waiting), the server stopped mid-wait, or the
 *  user's own computer it runs on could not be reached. */
export type SkipReason = 'user' | 'thread_busy' | 'interrupted' | 'computer_unreachable';

/** What a waiting run waits for: the turn running in its thread, or the
 *  computer its turn runs on. Kept once the wait ends; null on a run that
 *  never waited, or from a server that predates it. */
export type WaitReason = 'thread_busy' | 'computer_unreachable';

/** A failed run's cause, where the server knows it: a usage limit refused
 *  the firing or paused its run (`error_message` is then the quota service's
 *  own words), a Claude plan's or another subscription's usage limit ended
 *  it, the model provider rejected the user's own key, the run failed
 *  on the server's side, or the server cut it off. Only the first two are the
 *  reader's to act on. */
export type FailureReason = 'usage_limit' | 'claude_plan' | 'plan_limit' | 'provider_auth' | 'server_error' | 'interrupted';

/** Why the server switched an automation off. Cleared by a resume. */
export type DisableReason = 'provider_auth' | 'max_failures';

/** The trigger types the server has with no pack. */
export type BaseTriggerType = 'cron' | 'once';

/** A base type, a pack's, or one this build has no word for (a newer
 *  server's, or a pack's the build does not carry). */
export type TriggerType = BaseTriggerType | keyof PackAutomationTriggers | (string & {});

/** What a pack's trigger keeps in `trigger_config`; a type nothing in the
 *  build claims keeps a record nobody here reads. */
export type TriggerConfig = PackAutomationTriggers[keyof PackAutomationTriggers] | Readonly<Record<string, unknown>>;

/** How a run's result reached a chat: the agent sent it, its final answer
 *  was posted for it, or a notice said the run didn't finish. */
export type DeliveryVia = 'agent' | 'fallback' | 'notice';

/** One delivery entry's outcome for a run. A run delivered through the
 *  messaging service names the chat it landed in, how, and why it failed;
 *  an older run carries only `method` and `success`. */
export interface DeliveryAttempt {
  /** The entry as the automation stores it. */
  method: string;
  success: boolean;
  address?: string | null;
  name?: string | null;
  via?: DeliveryVia | null;
  error?: string | null;
}

/** A chat an app offers as a delivery target. `kind` is e.g. `dm` or `channel`. */
export interface DeliveryChat {
  address: string;
  name: string;
  kind: string;
}

/** Where an app's bare entry lands now: this workspace's default output,
 *  the app's preferred chat, or the DM. */
export interface DeliveryDefault {
  address: string;
  name: string;
  via: 'workspace' | 'preferred' | 'dm';
}

export interface DeliveryApp {
  chats: DeliveryChat[];
  default: DeliveryDefault | null;
  error: string | null;
}

/** `GET /api/v1/automations/delivery-options`. `enabled` is false where no
 *  messaging service is connected, and then `apps` says nothing. */
export interface DeliveryOptions {
  enabled: boolean;
  apps: Record<string, DeliveryApp>;
  /** The workspace whose default chat an app-only entry follows. Null when
   *  the run has none: no workspace, or Home. */
  workspace_id: string | null;
}

/** One run as the server sends it: a list row's newest execution, an
 *  automation's history and the cross-automation feed all read the same
 *  columns. */
export interface AutomationExecution {
  automation_execution_id: string;
  automation_id: string;
  status: ExecutionStatus;
  conversation_thread_id: string | null;
  scheduled_at: string;
  started_at: string | null;
  completed_at: string | null;
  error_message: string | null;
  skip_reason: SkipReason | null;
  /** Absent from a server that predates it. */
  wait_reason?: WaitReason | null;
  failure_reason: FailureReason | null;
  delivery_result: DeliveryAttempt[] | null;
  created_at: string;
  /** The start of the run's final answer, as plain text, when it gave one. */
  excerpt: string | null;
  /** When the reader dismissed this run's failure. Only a failed or timed
   *  out run can carry one. */
  dismissed_at: string | null;
}

export interface Automation {
  automation_id: string;
  user_id: string;
  name: string;
  description: string | null;

  trigger_type: TriggerType;
  cron_expression: string | null;
  timezone: string;
  trigger_config: TriggerConfig | null;

  next_run_at: string | null;
  last_run_at: string | null;

  instruction: string;
  /** Where it runs: Home's id for the Chief of Staff, else that workspace's. */
  workspace_id: string | null;
  llm_model: string | null;
  /** Its own speed; null (or absent, from an older server) follows the
   *  account's setting for automations. */
  speed?: Speed | null;

  thread_strategy: 'new' | 'continue';
  conversation_thread_id: string | null;

  status: AutomationStatus;
  max_failures: number;
  failure_count: number;
  disable_reason?: DisableReason | null;

  delivery_config: DeliveryConfig | null;
  metadata?: Record<string, unknown> | null;
  created_at: string;
  updated_at: string;

  last_execution: AutomationExecution | null;
}

/** The settings the form writes: every field on a create, and the whole set
 *  again on an edit, which the server applies as a patch. */
export interface AutomationPayload {
  name: string;
  description?: string;
  trigger_type: TriggerType;
  cron_expression?: string;
  timezone: string;
  trigger_config?: TriggerConfig;
  next_run_at?: string;
  instruction: string;
  /** Home's id for the Chief of Staff, else the workspace's. */
  workspace_id: string;
  thread_strategy: Automation['thread_strategy'];
  max_failures: number;
  speed: Speed | null;
  delivery_config: DeliveryConfig;
}

/** What an edit sends, applied by the server as a patch: only the fields
 *  the edit changed need to be there. An automation keeps its kind of
 *  trigger for life, so there is no `trigger_type`. */
export type AutomationUpdatePayload = Partial<Omit<AutomationPayload, 'trigger_type'>>;

/** One entry of the cross-automation run feed: a run and the identity of
 *  the automation it belongs to. */
export interface AutomationRun extends AutomationExecution {
  automation_name: string;
  trigger_type: TriggerType;
  workspace_id: string | null;
}
