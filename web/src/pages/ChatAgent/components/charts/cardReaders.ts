/**
 * The cards' typed boundary. Each reader takes a tool's artifact as it came
 * off the wire and returns the shape a card and its detail panel both draw, so
 * neither casts the wire and the two cannot read one artifact differently.
 * Formatting is not done here: what a figure is called and how it prints is
 * `cardWords`. A pack reads its own artifacts with the narrowing below.
 */
import type { RefObject } from 'react';
import { isPriceTriggerConfig } from '@/pages/Automations/utils/price';
import type { PriceTriggerConfig } from '@/types/automation';

/** What every inline card is handed: the artifact, which both render sites
 *  only draw a card for when there is one. */
export interface InlineCardProps {
  artifact: Record<string, unknown>;
  onClick?: () => void;
  /** The call's own arguments, for a card whose result does not restate its
   *  input: a delivery receipt carries the outcome, not the message sent. */
  toolArgs?: Record<string, unknown>;
}

/** What every detail panel is handed: the artifact (as `data`), the call's
 *  arguments, and what a panel needs of its host. */
export interface PanelProps {
  data: Record<string, unknown>;
  toolArgs?: Record<string, unknown>;
  onOpenFile?: (filePath: string, workspaceId?: string) => void;
  /** The panel's scroller, for a section drawn only once it nears the view. */
  scrollContainerRef?: RefObject<HTMLDivElement | null>;
}

// ─── Narrowing ──────────────────────────────────────────────────────

export function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

export const record = (v: unknown): Record<string, unknown> | undefined => (isRecord(v) ? v : undefined);
export const finite = (v: unknown): number | undefined => (typeof v === 'number' && Number.isFinite(v) ? v : undefined);
export const text = (v: unknown): string | undefined => (typeof v === 'string' && v ? v : undefined);

/** A list's objects, each in its place: an entry that is not one reads as empty. */
export function records(v: unknown): Record<string, unknown>[] {
  return Array.isArray(v) ? v.map((x) => record(x) ?? {}) : [];
}

// ─── Web search ─────────────────────────────────────────────────────

export interface WebSearchHit {
  title?: string;
  /** The page's host without its `www.`, or empty for an address that is not one. */
  domain: string;
}

/** The hostname alone, never a port or a `user:password@`, so it is safe to
 *  hand a favicon service; empty for an address that is not one. */
export function hostOf(url: string | undefined): string {
  try {
    return url ? new URL(url).hostname.replace(/^www\./, '') : '';
  } catch {
    return '';
  }
}

export interface WebSearch {
  query?: string;
  /** The provider's direct answer, from whichever box it sent one in. */
  answer?: string;
  hits: WebSearchHit[];
}

export function readWebSearch(artifact: Record<string, unknown> | undefined): WebSearch {
  const box = record(artifact?.answer_box);
  return {
    query: text(artifact?.query),
    answer: text(artifact?.answer) ?? text(box?.answer) ?? text(box?.snippet) ?? text(record(artifact?.knowledge_graph)?.description),
    hits: records(artifact?.results).map((r) => ({ title: text(r.title), domain: hostOf(text(r.url)) })),
  };
}

// ─── Automations ────────────────────────────────────────────────────

export interface Automation {
  id?: string;
  name: string;
  status: string;
  triggerType?: string;
  /** The price trigger, checked; null when the config is not one. */
  priceTrigger: PriceTriggerConfig | null;
  /** A cron line, or a one-time trigger's own words. */
  schedule?: string;
  nextRunAt?: string;
  lastRunAt?: string;
  /** The agent it runs on: `ptc` in a workspace, any other outside one. */
  agentMode?: string;
  instruction?: string;
}

/** One automation as the tools send it, the list's rows and a detail alike. */
export function readAutomation(raw: Record<string, unknown>): Automation {
  return {
    id: text(raw.automation_id),
    name: text(raw.name) ?? '',
    status: text(raw.status) ?? '',
    triggerType: text(raw.trigger_type),
    priceTrigger: isPriceTriggerConfig(raw.trigger_config) ? raw.trigger_config : null,
    schedule: text(raw.schedule),
    nextRunAt: text(raw.next_run_at),
    lastRunAt: text(raw.last_run_at),
    agentMode: text(raw.agent_mode),
    instruction: text(raw.instruction),
  };
}

export type AutomationsArtifact =
  | { mode: 'list'; automations: Automation[]; total: number }
  | { mode: 'detail'; automation: Automation | null; totalExecutions: number }
  | { mode: 'created'; automation: Automation };

/** The automation tools' artifact, by the mode it was answered in. */
export function readAutomations(artifact: Record<string, unknown>): AutomationsArtifact | null {
  if (artifact.type !== 'automations') return null;
  switch (artifact.mode) {
    case 'list':
      return { mode: 'list', automations: records(artifact.automations).map(readAutomation), total: finite(artifact.total) ?? 0 };
    case 'detail': {
      const automation = record(artifact.automation);
      return {
        mode: 'detail',
        automation: automation ? readAutomation(automation) : null,
        totalExecutions: finite(artifact.total_executions) ?? 0,
      };
    }
    case 'created':
      return { mode: 'created', automation: readAutomation(artifact) };
    default:
      return null;
  }
}
