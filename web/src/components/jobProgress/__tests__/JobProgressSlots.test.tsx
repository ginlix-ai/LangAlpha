/**
 * A job's slots as drawn: the job's own words as text and never markup, a
 * quiet slot muted with how long it has been quiet, a pack's renderer for its
 * own kind and the generic line for any other, and a count of the slots left
 * out past the density's few.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import type { ProgressRenderProps } from '@/packs/slots/chat';
import { applyCommandProgressFrame } from '@/lib/jobProgress/events';
import { getJobProgress, resetJobProgress } from '@/lib/jobProgress/store';

const sentry = vi.hoisted(() => ({ reportCaughtError: vi.fn() }));
vi.mock('@/lib/sentry', async (importOriginal) => ({ ...(await importOriginal<object>()), ...sentry }));

vi.mock('virtual:packs/chatProgress', async () => {
  const { useState } = await import('react');
  /** Keeps the label it first drew: state a renderer may hold. */
  function Sticky({ record }: ProgressRenderProps) {
    const [first] = useState(record.label);
    return <span data-testid="pack-sticky">{first}</span>;
  }
  function Chart({ record, data, stale, density }: ProgressRenderProps) {
    const points = Array.isArray(data?.points) ? data.points.length : 0;
    return <span data-testid="pack-chart">{`${record.label ?? ''}|${points}|${stale}|${density}`}</span>;
  }
  function Broken(): never {
    throw new Error('renderer failed');
  }
  function Picky({ record }: ProgressRenderProps) {
    if (record.label === 'bad') throw new Error('renderer failed');
    return <span data-testid="pack-picky">{record.label}</span>;
  }
  return {
    default: [{ pack: 'p', part: { kinds: { 'p.chart': { Render: Chart }, 'p.broken': { Render: Broken }, 'p.picky': { Render: Picky }, 'p.sticky': { Render: Sticky } } } }],
  };
});

import { AgentLaneContext, ThreadCommandsContext } from '@/pages/ChatAgent/components/commands/threadCommandsContext';
import { CommandProgress, ToolCallProgress } from '../JobProgressSlots';

const JOB = { commandId: 'bg-0123456789ab', toolCallId: 'call_1' };
const live = (records: object[], commandId = JOB.commandId, agent = 'main', at = 1) =>
  applyCommandProgressFrame({ command_id: commandId, tool_call_id: JOB.toolCallId, thread_id: 't1', agent, records, at });

/** Each generic line drawn, as its parts joined: what its title says in full. */
const lines = (root: ParentNode) =>
  [...root.querySelectorAll('[data-slot-state] [title]')].map((el) => el.getAttribute('title'));

afterEach(() => {
  resetJobProgress();
  vi.useRealTimers();
  // The renderer-error tests silence console.error; a later test's React error must still be heard.
  vi.restoreAllMocks();
});

describe('JobProgressSlots', () => {
  it("draws the job's words as text, an HTML-looking message included", () => {
    live([{ id: '', label: 'Load', done: 1, total: 4, message: '<img src=x onerror=alert(1)><b>bold</b>' }]);
    const { container } = render(
      <ThreadCommandsContext value="t1"><ToolCallProgress toolCallId="call_1" density="regular" /></ThreadCommandsContext>,
    );
    const block = container.querySelector('[data-job-progress]')!;
    expect(lines(block)).toEqual(['Load · 1/4 · 25% · <img src=x onerror=alert(1)><b>bold</b>']);
    expect(block.textContent).toContain('<img src=x onerror=alert(1)><b>bold</b>');
    expect(block.querySelector('img, b')).toBeNull();
  });

  it("draws a call's job from the chat's thread and the transcript's lane", () => {
    live([{ id: '', label: 'Main' }]);
    live([{ id: '', label: 'Sub' }], 'bg-sub', 'task:abc');
    const drawn = (agent?: string, lane = 'main', thread = 't1') => render(
      <ThreadCommandsContext value={thread}>
        <AgentLaneContext value={lane}><ToolCallProgress toolCallId="call_1" agent={agent} density="regular" /></AgentLaneContext>
      </ThreadCommandsContext>,
    ).container.textContent;
    expect([drawn(), drawn(undefined, 'task:abc'), drawn('task:abc'), drawn('main', 'task:abc'), drawn('task:other'), drawn(undefined, 'main', 't2')])
      .toEqual(['Main', 'Sub', 'Sub', 'Main', '', '']);
  });

  it('keeps a slot live while its record comes again unchanged', () => {
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
    vi.setSystemTime(new Date('2030-01-01T00:00:00Z'));
    live([{ id: '', done: 1, total: 4 }]);
    render(<CommandProgress commandId={JOB.commandId} density="regular" />);
    const line = () => document.querySelector('[data-slot-state]')!;
    for (let tick = 1; tick <= 4; tick += 1) {
      act(() => {
        vi.advanceTimersByTime(20_000);
        live([{ id: '', done: 1, total: 4 }], JOB.commandId, 'main', 1 + tick * 20);
      });
    }
    act(() => {
      vi.advanceTimersByTime(30_000);
    });
    expect(line().getAttribute('data-slot-state')).toBe('running');
    act(() => {
      vi.advanceTimersByTime(40_000);
    });
    expect(line().getAttribute('data-slot-state')).toBe('stale');
    act(() => live([{ id: '', done: 1, total: 4 }], JOB.commandId, 'main', 500));
    expect(line().getAttribute('data-slot-state')).toBe('running');
  });

  it('draws nothing for a job unknown or ended', () => {
    const { container, rerender } = render(<CommandProgress commandId="bg-none" density="compact" />);
    expect(container.innerHTML).toBe('');
    live([{ id: '', done: 1 }]);
    rerender(<CommandProgress commandId={JOB.commandId} density="compact" />);
    expect(container.querySelector('[data-job-progress]')).not.toBeNull();
    act(() => live([{ id: '', done: 1 }], 'bg-other'));
    act(() => applyCommandProgressFrame({ command_id: JOB.commandId, ended: true }));
    expect(container.innerHTML).toBe('');
    expect(getJobProgress(JOB.commandId)).toMatchObject({ ended: true, slots: [expect.anything()] });
  });

  it('mutes a slot quiet for over a minute and says for how long', () => {
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
    vi.setSystemTime(new Date('2030-01-01T00:00:00Z'));
    live([{ id: '', done: 1, total: 4 }]);
    render(<CommandProgress commandId={JOB.commandId} density="regular" />);
    const line = () => document.querySelector('[data-slot-state]')!;
    expect(line().getAttribute('data-slot-state')).toBe('running');
    act(() => {
      vi.advanceTimersByTime(130_000);
    });
    expect(line().getAttribute('data-slot-state')).toBe('stale');
    expect(line().textContent).toContain('no update for 2m');
  });

  it("uses a pack's renderer for its kind, and the generic line for any other", () => {
    live([
      { kind: 'p.chart', id: 'c', label: 'Fit', data: { points: [1, 2, 3] } },
      { kind: 'q.unknown', id: 'u', label: 'Other', percent: 50 },
    ]);
    const { container } = render(<CommandProgress commandId={JOB.commandId} density="compact" />);
    expect(screen.getByTestId('pack-chart').textContent).toBe('Fit|3|false|compact');
    expect(lines(container)).toEqual(['Other · 50%']);
  });

  it("starts a pack's renderer afresh for another job, and keeps it through the same job's updates", () => {
    live([{ kind: 'p.sticky', id: '', label: 'first job' }], 'bg-aaaaaaaaaaaa');
    live([{ kind: 'p.sticky', id: '', label: 'second job' }], 'bg-bbbbbbbbbbbb');
    const { rerender } = render(<CommandProgress commandId="bg-aaaaaaaaaaaa" density="compact" />);
    expect(screen.getByTestId('pack-sticky').textContent).toBe('first job');
    act(() => {
      live([{ kind: 'p.sticky', id: '', label: 'first job, later' }], 'bg-aaaaaaaaaaaa', 'main', 2);
    });
    expect(screen.getByTestId('pack-sticky').textContent).toBe('first job');
    rerender(<CommandProgress commandId="bg-bbbbbbbbbbbb" density="compact" />);
    expect(screen.getByTestId('pack-sticky').textContent).toBe('second job');
  });

  it("starts a pack's renderer afresh for a slot removed and opened again in one frame", () => {
    live([{ kind: 'p.sticky', id: '', label: 'evicted', state: 'done' }]);
    render(<CommandProgress commandId={JOB.commandId} density="compact" />);
    expect(screen.getByTestId('pack-sticky').textContent).toBe('evicted');
    act(() => {
      applyCommandProgressFrame({
        command_id: JOB.commandId, tool_call_id: JOB.toolCallId, thread_id: 't1', agent: 'main', at: 2,
        removed: [{ kind: 'p.sticky', id: '' }], records: [{ kind: 'p.sticky', id: '', label: 'replacement' }],
      });
    });
    expect(screen.getByTestId('pack-sticky').textContent).toBe('replacement');
  });

  it("draws the generic line where a pack's renderer throws", () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    live([{ kind: 'p.broken', id: '', label: 'Fit', percent: 10 }]);
    const { container } = render(<CommandProgress commandId={JOB.commandId} density="regular" />);
    expect(lines(container)).toEqual(['Fit · 10%']);
    expect(sentry.reportCaughtError).toHaveBeenCalledWith(expect.any(Error), { pack: 'p', pack_progress_kind: 'p.broken' });
  });

  it("tries a pack's renderer again once its input changes, still reporting the kind once", () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const reports = () => sentry.reportCaughtError.mock.calls.filter(([, tags]) => tags?.pack_progress_kind === 'p.picky').length;
    live([{ kind: 'p.picky', id: '', label: 'bad', percent: 10 }]);
    const { container } = render(<CommandProgress commandId={JOB.commandId} density="regular" />);
    expect(lines(container)).toEqual(['bad · 10%']);
    act(() => live([{ kind: 'p.picky', id: '', label: 'good', percent: 20 }], JOB.commandId, 'main', 2));
    expect(screen.getByTestId('pack-picky').textContent).toBe('good');
    act(() => live([{ kind: 'p.picky', id: '', label: 'bad', percent: 30 }], JOB.commandId, 'main', 3));
    expect(lines(container)).toEqual(['bad · 30%']);
    expect(reports()).toBe(1);
  });

  it('gives the rows to the slots still going, then the last to end, drawn in the order first seen', () => {
    live([
      { id: 'a', label: 'A', state: 'done' },
      { id: 'b', label: 'B' },
      { id: 'c', label: 'C', state: 'error' },
      { id: 'd', label: 'D' },
    ]);
    const { container } = render(<CommandProgress commandId={JOB.commandId} density="compact" />);
    expect(lines(container)).toEqual(['B', 'D']);
    expect(container.textContent).toContain('+2 more');
  });

  it('fills the rows left with the slots that ended last, a failed one before a done one', () => {
    live([{ id: 'a', label: 'A', state: 'done' }, { id: 'b', label: 'B', state: 'done' }], JOB.commandId, 'main', 1);
    live([{ id: 'c', label: 'C', state: 'done' }, { id: 'd', label: 'D', state: 'error' }], JOB.commandId, 'main', 2);
    live([{ id: 'e', label: 'E', state: 'done' }, { id: 'f', label: 'F' }], JOB.commandId, 'main', 3);
    const regular = render(<CommandProgress commandId={JOB.commandId} density="regular" />).container;
    expect(lines(regular)).toEqual(['D', 'E', 'F']);
    expect(regular.textContent).toContain('+3 more');
  });

  it('keeps the steps of a staged run in step order as each starts and ends', () => {
    // A backtest then a factor analysis in one call, as one run wrote them.
    const step = (id: string, label: string, state?: 'done') =>
      ({ id, label, done: state ? 1 : 0, total: 1, ...(state && { state }) });
    const { container } = render(<CommandProgress commandId={JOB.commandId} density="regular" />);
    const seen: string[][] = [];
    const at = (n: number, records: object[]) => {
      act(() => live(records, JOB.commandId, 'main', n));
      seen.push(lines(container).map((line) => line!.split(' · ')[0]));
    };
    at(1, [step('backtest.prepare_data', 'Backtest: Prepare data (1/4)')]);
    at(2, [step('backtest.prepare_data', 'Backtest: Prepare data (1/4)', 'done'), step('backtest.compute_factors', 'Backtest: Compute factors (2/4)')]);
    at(3, [step('backtest.compute_factors', 'Backtest: Compute factors (2/4)', 'done'), { id: 'backtest.simulate', label: 'Backtest: Simulate (3/4)', done: 1320, total: 1992, message: '2021-04-29' }]);
    at(4, [{ id: 'backtest.simulate', label: 'Backtest: Simulate (3/4)', done: 1992, total: 1992, state: 'done' }, step('backtest.build_report', 'Backtest: Build report (4/4)')]);
    at(5, [step('backtest.build_report', 'Backtest: Build report (4/4)', 'done')]);
    for (const [n, name] of ['Prepare data', 'Compute values', 'Preprocess', 'Effectiveness'].entries()) {
      const id = `factor.${name.toLowerCase().replace(' ', '_')}`;
      const label = `Factor analysis: ${name} (${n + 1}/5)`;
      at(6 + 2 * n, [step(id, label)]);
      at(7 + 2 * n, [step(id, label, 'done')]);
    }
    at(20, [step('factor.robustness', 'Factor analysis: Robustness (5/5)')]);
    expect(seen).toEqual([
      ['Backtest: Prepare data (1/4)'],
      ['Backtest: Prepare data (1/4)', 'Backtest: Compute factors (2/4)'],
      ['Backtest: Prepare data (1/4)', 'Backtest: Compute factors (2/4)', 'Backtest: Simulate (3/4)'],
      ['Backtest: Compute factors (2/4)', 'Backtest: Simulate (3/4)', 'Backtest: Build report (4/4)'],
      ['Backtest: Compute factors (2/4)', 'Backtest: Simulate (3/4)', 'Backtest: Build report (4/4)'],
      ['Backtest: Simulate (3/4)', 'Backtest: Build report (4/4)', 'Factor analysis: Prepare data (1/5)'],
      ['Backtest: Simulate (3/4)', 'Backtest: Build report (4/4)', 'Factor analysis: Prepare data (1/5)'],
      ['Backtest: Build report (4/4)', 'Factor analysis: Prepare data (1/5)', 'Factor analysis: Compute values (2/5)'],
      ['Backtest: Build report (4/4)', 'Factor analysis: Prepare data (1/5)', 'Factor analysis: Compute values (2/5)'],
      ['Factor analysis: Prepare data (1/5)', 'Factor analysis: Compute values (2/5)', 'Factor analysis: Preprocess (3/5)'],
      ['Factor analysis: Prepare data (1/5)', 'Factor analysis: Compute values (2/5)', 'Factor analysis: Preprocess (3/5)'],
      ['Factor analysis: Compute values (2/5)', 'Factor analysis: Preprocess (3/5)', 'Factor analysis: Effectiveness (4/5)'],
      ['Factor analysis: Compute values (2/5)', 'Factor analysis: Preprocess (3/5)', 'Factor analysis: Effectiveness (4/5)'],
      ['Factor analysis: Preprocess (3/5)', 'Factor analysis: Effectiveness (4/5)', 'Factor analysis: Robustness (5/5)'],
    ]);
    expect(container.querySelectorAll('[data-slot-state="running"]')).toHaveLength(1);
    expect(container.textContent).toContain('+6 more');
  });

  it("keeps a bar's room on a line without one when another line has a bar", () => {
    const lead = (root: ParentNode) => [...root.querySelectorAll('[data-slot-state]')]
      .map((line) => (line.firstElementChild?.hasAttribute('title') ? 'words' : 'column'));
    live([{ id: 'a', label: 'A', done: 1, total: 2 }, { id: 'b', label: 'B' }]);
    const { container } = render(<CommandProgress commandId={JOB.commandId} density="regular" />);
    expect(lead(container)).toEqual(['column', 'column']);
    act(() => {
      resetJobProgress();
      live([{ id: 'b', label: 'B' }]);
    });
    expect(lead(container)).toEqual(['words']);
  });

  it('draws the count and percent as one part, apart from the label and message', () => {
    live([{ id: 'sim', label: 'Backtest: Simulate (3/4)', done: 887, total: 1992, message: '2021-04-29' }]);
    const { container } = render(<CommandProgress commandId={JOB.commandId} density="compact" />);
    const parts = [...container.querySelector('[data-slot-state] [title]')!.children].map((el) => el.textContent);
    expect(parts).toEqual(['Backtest: Simulate (3/4)', '887/1,992 · 44%', '2021-04-29']);
  });
});
