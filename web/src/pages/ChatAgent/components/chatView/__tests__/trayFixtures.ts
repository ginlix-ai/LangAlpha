import type { PlanStep } from '@/types/chat';
import type { CommandRun } from '@/types/commands';
import type { Wakeup } from '@/types/wakeups';
import type { RosterTask } from '../delegatedWork';

// Neutral placeholder tickers and made-up levels only.
export function wakeup(over: Partial<Wakeup> = {}): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'price', state: 'armed',
    timezone: null, cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: '2030-01-02T00:00:00Z', fired_at: null,
    price: { symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, armed_price: null, fired_price: null },
    order: null, cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
    ...over,
  };
}

/** One with a price read, and far enough from its end for any clock. */
export function priceWakeup(over: Partial<Wakeup> = {}): Wakeup {
  return wakeup({
    expires_at: '2099-01-02T00:00:00Z',
    price: { symbol: 'AMD', kind: 'above', value: 471.6, pct_from: null, armed_price: null, fired_price: null, last: 400, level: 471.6 },
    ...over,
  });
}

export const PLAN: PlanStep[] = [
  { title: 'Pull segment data', status: 'completed' },
  { title: 'Model margins by segment', status: 'in_progress' },
  { title: 'Chart the comparison', status: 'pending' },
];

export function task(id: string, running: boolean): RosterTask {
  return { id, name: `Task-${id}`, description: `Work ${id}`, status: running ? 'active' : 'completed', running };
}

export const COMMAND = {
  command_id: 'bg-3f9a1c2e7d10', tool: 'Bash', description: 'Run backtest', status: 'running', exit_code: null,
  failure_reason: null, tool_call_id: 'call_1', log_path: 'x.log', started_at: '2030-01-01T00:00:00Z',
  handed_off_at: '2030-01-01T00:05:00Z', ended_at: null,
} as CommandRun;
