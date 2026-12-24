/**
 * The chips' faces as functions of their entry and a density: the words a
 * chip shows, and the full meaning it keeps in its name and title.
 */
import { describe, it, expect } from 'vitest';
import { render, screen, within } from '@testing-library/react';
import i18n from '@/i18n';
import type { PlanStep } from '@/types/chat';
import type { CommandRun } from '@/types/commands';
import type { Wakeup } from '@/types/wakeups';
import type { RosterTask } from '../delegatedWork';
import type { RosterAnalyst } from '../useAnalystRoster';
import type { LinkedItem, LinkedThread } from '../linkedThreads';
import { chipFace, countListFace, openStatusFace, statusFace, type ChipFace, type FaceContext } from '../trayFaces';

// Neutral placeholder tickers and made-up prices only.
const ctx = (prices: Record<string, number> = {}): FaceContext => ({
  t: i18n.t.bind(i18n),
  locale: 'en-US',
  now: Date.parse('2030-01-01T12:00:00Z'),
  readings: { wakeupPrice: (symbol) => prices[symbol] ?? null },
});

function drawn(face: ChipFace): HTMLElement {
  return render(<span className={face.className} title={face.title}>{face.content}</span>).container.firstElementChild as HTMLElement;
}

function shown(face: ChipFace): string {
  return drawn(face).textContent ?? '';
}

function priceWakeup(over: Partial<Wakeup> = {}): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'price', state: 'armed',
    timezone: null, cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: '2099-01-02T00:00:00Z', fired_at: null,
    price: { symbol: 'AMD', kind: 'above', value: 471.6, pct_from: null, armed_price: null, fired_price: null, last: 400, level: 471.6 },
    order: null, cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
    ...over,
  };
}

const PLAN: PlanStep[] = [
  { title: 'Pull segment data', status: 'completed' },
  { title: 'Model margins by segment', status: 'in_progress' },
  { title: 'Chart the comparison', status: 'pending' },
];

function task(id: string, running: boolean): RosterTask {
  return { id, name: `Task-${id}`, description: `Work ${id}`, status: running ? 'active' : 'completed', running };
}

function analyst(id: string, running: boolean): RosterAnalyst {
  return { threadId: id, workspaceId: `w-${id}`, workspaceName: `Desk ${id}`, title: `Thread ${id}`, status: running ? 'running' : 'completed', running };
}

const COMMAND = {
  command_id: 'bg-3f9a1c2e7d10', tool: 'Bash', description: 'Run backtest', status: 'running', exit_code: null,
  failure_reason: null, tool_call_id: 'call_1', log_path: 'x.log', started_at: '2030-01-01T00:00:00Z',
  handed_off_at: '2030-01-01T00:05:00Z', ended_at: null,
} as CommandRun;

describe('countListFace', () => {
  const counted = { count: 3, label: '3 commands', name: '3 commands running', icon: <svg data-icon="" />, working: true };

  it('says its count in words while there is room, and bare with its icon when tight', () => {
    const full = countListFace(counted, 'full', 'en-US');
    expect(shown(full)).toMatch(/3 commands$/);
    expect(render(<span>{full.content}</span>).container.querySelector('[data-icon]')).toBeNull();
    const tight = countListFace(counted, 'tight', 'en-US');
    expect(shown(tight)).toMatch(/3$/);
    expect(render(<span>{tight.content}</span>).container.querySelector('[data-icon]')).not.toBeNull();
    // Named in full at every density.
    expect(tight.name).toBe('3 commands running');
    expect(tight.title).toBe('3 commands running');
  });
});

describe('statusFace', () => {
  it('needs no title while its words show in full', () => {
    expect(statusFace('Waiting for results', 'full').title).toBeUndefined();
    expect(statusFace('Waiting for results', 'tight').title).toBe('Waiting for results');
  });

  it('truncates its words hard when tight, as the owed report draws them', () => {
    const label = 'Waiting for subagent results to report back';
    const face = chipFace('reportBack', label, 'tight', ctx());
    expect(face.kind).toBe('status');
    expect(face.title).toBe(label);
    expect(within(drawn(face)).getByText(label)).toHaveClass('max-w-24');
  });
});

describe('openStatusFace', () => {
  it('counts the chips moved into it, in its name and on its face', () => {
    expect(openStatusFace(0, ctx()).name).toBe('Open Status');
    const more = openStatusFace(2, ctx());
    expect(more.name).toBe('Open Status · 2 more');
    expect(shown(more)).toBe('+2');
  });
});

describe('the wakeups face', () => {
  const list = { items: [priceWakeup()], userTimezone: null };
  const quotes = { AMD: 400 };

  it('keeps the distance as it gives up the count and the time', () => {
    expect(shown(chipFace('wakeups', list, 'full', ctx(quotes)))).toMatch(/1 wakeup · AMD 17\.9% away$/);
    expect(shown(chipFace('wakeups', list, 'compact', ctx(quotes)))).toMatch(/^AMD 17\.9% away$/);
    expect(shown(chipFace('wakeups', list, 'tight', ctx(quotes)))).toMatch(/^17\.9%$/);
    const compact = chipFace('wakeups', list, 'compact', ctx(quotes));
    expect(compact.name).toBe('1 wakeup · AMD 17.9% away');
    expect(compact.title).toContain('1 wakeup · AMD 17.9% away');
  });

  it('reads the distance at the monitor\'s own reading while the thread reads no price', () => {
    expect(shown(chipFace('wakeups', list, 'compact', ctx()))).toBe('AMD 17.9% away');
    expect(shown(chipFace('wakeups', list, 'compact', ctx({ AMD: 450 })))).toBe('AMD 4.8% away');
  });

  it('counts them when tight with no distance to give', () => {
    const untimed = { items: [priceWakeup({ price: null, kind: 'cron' }), priceWakeup({ wakeup_id: 'w-2', price: null, kind: 'cron' })], userTimezone: null };
    const tight = chipFace('wakeups', untimed, 'tight', ctx());
    expect(shown(tight)).toMatch(/^2$/);
    expect(tight.name).toMatch(/^2 wakeups/);
  });
});

describe('the plan face', () => {
  it('truncates its title shorter when compact', () => {
    expect(within(drawn(chipFace('plan', PLAN, 'compact', ctx()))).getByRole('status')).toHaveClass('max-w-32');
  });

  it('counts the step when tight, the title read but not shown, from the same live region', () => {
    const chip = drawn(chipFace('plan', PLAN, 'tight', ctx()));
    expect(chip).toHaveTextContent('2/3');
    const title = within(chip).getByRole('status');
    expect(title).toHaveTextContent('Model margins by segment');
    expect(title).toHaveClass('sr-only');
    expect(chip).toHaveTextContent(/Plan · step 2 of 3/);
  });
});

describe('the delegated work faces', () => {
  /** What a tight face shows past its spinner (the loader's own text). */
  const tightCount = (face: ChipFace) => {
    const chip = drawn(face);
    expect(chip.querySelector('svg')).not.toBeNull();
    return chip.textContent?.replace(/^.*Loading\.*/, '');
  };

  it('count by icon and number when tight, named in full', () => {
    const tasks = chipFace('tasks', { rows: [task('a', true), task('b', false)], unnamedRunning: false }, 'tight', ctx());
    expect(tightCount(tasks)).toBe('2');
    expect(tasks.name).toBe('2 subagents · 1 running');
    const commands = chipFace('commands', [COMMAND], 'tight', ctx());
    expect(tightCount(commands)).toBe('1');
    expect(commands.name).toBe('1 command running');
    const analysts = chipFace('analysts', [analyst('a', true), analyst('b', false)], 'tight', ctx());
    expect(tightCount(analysts)).toBe('2');
    expect(analysts.name).toBe('2 Analysts · 1 running');
  });

  it("show how far along a lone command is when it says, and the count otherwise", () => {
    const withPercent = { ...ctx(), commandPercent: 42 };
    const full = chipFace('commands', [COMMAND], 'full', withPercent);
    expect(shown(full)).toMatch(/1 command · 42%$/);
    expect(full.name).toBe('1 command running · 42%');
    expect(tightCount(chipFace('commands', [COMMAND], 'tight', withPercent))).toBe('42%');
    // Two running: the chip counts them, whatever one of them says.
    expect(shown(chipFace('commands', [COMMAND, { ...COMMAND, command_id: 'bg-2' }], 'full', withPercent))).toMatch(/2 commands$/);
    expect(shown(chipFace('commands', [COMMAND], 'full', { ...ctx(), commandPercent: null }))).toMatch(/1 command$/);
  });

  it('say which control they need: a line, the one thing they name, or a list', () => {
    const tasks = (rows: RosterTask[], unnamedRunning = false) => chipFace('tasks', { rows, unnamedRunning }, 'full', ctx()).kind;
    expect(tasks([], true)).toBe('status');
    expect(tasks([task('a', true)])).toBe('button');
    // A lone row beside a task it cannot name is a list, which spins for both.
    expect(tasks([task('a', true)], true)).toBe('list');
    expect(tasks([task('a', true), task('b', false)])).toBe('list');
    expect(chipFace('analysts', [analyst('a', true)], 'full', ctx()).kind).toBe('button');
    expect(chipFace('analysts', [analyst('a', true), analyst('b', false)], 'full', ctx()).kind).toBe('list');
    expect(chipFace('commands', [COMMAND], 'full', ctx()).kind).toBe('list');
  });
});

describe('the linked chip', () => {
  const row: LinkedThread = {
    threadId: 'otto-chat', workspaceId: null, title: 'Chat', workspaceName: null, home: true, senderKind: null,
    senderName: null, bot: { botId: 'b-otto', name: 'Otto', handle: 'otto' }, sent: 1, received: 0,
  };

  it("shows a bot's conversation by the bot's name and face, in place of the arrows", async () => {
    const item: LinkedItem = { kind: 'messaged', row, title: 'Chat', bot: { name: 'Otto', handle: 'otto' } };
    const face = chipFace('linked', [item], 'full', ctx());
    const el = drawn(face);
    expect(el.textContent).toBe('Otto');
    expect(await screen.findByTestId('bot-avatar')).toBeInTheDocument();
    expect(el.querySelector('.lucide-arrow-left-right')).toBeNull();
  });

  it('shows the face of a bot that handed the work off, from its name', async () => {
    const item: LinkedItem = {
      kind: 'startedBy', threadId: 'otto-chat', title: null, chief: true, exchange: null, bot: { name: 'Otto', handle: 'otto' },
    };
    const el = drawn(chipFace('linked', [item], 'full', ctx()));
    expect(el.textContent).toBe('From Otto');
    expect(await screen.findByTestId('bot-avatar')).toBeInTheDocument();
    expect(el.querySelector('.lucide-corner-up-left')).toBeNull();
  });

  it('keeps the return arrow for any other starter', () => {
    const item: LinkedItem = { kind: 'startedBy', threadId: 'home-1', title: null, chief: true, exchange: null };
    const el = drawn(chipFace('linked', [item], 'full', ctx()));
    expect(el.querySelector('.lucide-corner-up-left')).not.toBeNull();
  });

  it('keeps the arrows for any other thread it messaged', () => {
    const item: LinkedItem = { kind: 'messaged', row: { ...row, bot: null }, title: 'Q3 model' };
    const el = drawn(chipFace('linked', [item], 'full', ctx()));
    expect(el.textContent).toBe('Q3 model');
    expect(el.querySelector('.lucide-arrow-left-right')).not.toBeNull();
    expect(screen.queryByTestId('bot-avatar-pending')).toBeNull();
  });
});
