import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { screen, fireEvent, waitFor, within } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { Wakeup } from '@/types/wakeups';
import type { MarketWatchState } from '../../session/marketWatchEvents';

let flag = true;
vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: () => flag }));
vi.mock('../../utils/api', () => ({ fetchWakeups: vi.fn(), cancelWakeups: vi.fn() }));

import { cancelWakeups, fetchWakeups } from '../../utils/api';
import type { ChatMessage, PlanStep } from '@/types/chat';
import type { CommandRun } from '@/types/commands';
import { createAssistantMessage, createUserMessage } from '../../hooks/utils/messageHelpers';
import { FixedThreadQuotes } from '@/packs/finance/chat/threadQuotes';
import type { ThreadQuote } from '@/packs/finance/chat/threadQuotesContext';
import { ThreadStatusContext } from '../chatView/threadStatus';
import { useThreadStatusValue } from '../chatView/useThreadStatusValue';
import StatusPanel from '../StatusPanel';

const mockFetch = fetchWakeups as Mock;
const mockCancel = cancelWakeups as Mock;
const THREAD = '7d1c2a4e-0b3f-4c55-9a61-2f8e5d9b0c17';

// i18n runs against the real en-US catalog (initialized in test setup), so
// assert on stable substrings: symbols, invented prices, and hint copy.
// Neutral placeholder tickers and made-up prices only.
function wakeup(over: Partial<Wakeup>): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'price', state: 'armed',
    timezone: null, cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null,
    expires_at: new Date(Date.now() + 2 * 3_600_000 + 60_000).toISOString(),
    fired_at: null,
    price: { symbol: 'NVDA', kind: 'above', value: 205, pct_from: null, armed_price: null, fired_price: null },
    order: null, cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
    ...over,
  };
}

const NEXT = '2030-01-02T14:30:00Z';

const WAKEUPS: Wakeup[] = [
  wakeup({ wakeup_id: 'price' }),
  wakeup({
    wakeup_id: 'cron', short_id: 'w_91c0', label: 'Morning check', kind: 'cron', cron: '30 9 * * 1-5',
    timezone: 'America/New_York', price: null, expires_at: null, next_fire_at: NEXT, fires_done: 2, fires_total: 5,
  }),
  wakeup({
    wakeup_id: 'at', short_id: 'w_5d1e', kind: 'at', at: NEXT, timezone: 'UTC', price: null, expires_at: null,
    next_fire_at: NEXT,
  }),
  wakeup({
    wakeup_id: 'order', short_id: 'w_0be7', kind: 'order', price: null,
    order: { vendor_order_id: '7712045', summary: 'buy 100 NVDA, limit $200.00' },
  }),
  wakeup({ wakeup_id: 'held', state: 'held', cancellable: true, price: null, kind: 'at', at: NEXT, expires_at: null }),
  wakeup({ wakeup_id: 'held_usage', state: 'held_usage', cancellable: true, price: null, kind: 'at', at: NEXT, expires_at: null }),
  wakeup({ wakeup_id: 'finished', state: 'finished', cancellable: false, kind: 'cron', cron: '0 * * * *', price: null, expires_at: null }),
  wakeup({
    wakeup_id: 'fired', state: 'fired', cancellable: false, fired_at: '2030-01-01T15:05:00Z',
    price: { symbol: 'TSLA', kind: 'pct_down', value: 3, pct_from: 'previous_close', armed_price: null, fired_price: 388.4 },
  }),
  wakeup({
    wakeup_id: 'lapsed', state: 'lapsed', cancellable: false,
    price: { symbol: 'AAPL', kind: 'pct_up', value: 2, pct_from: 'now', armed_price: 230, fired_price: null },
  }),
  wakeup({ wakeup_id: 'expired', state: 'expired', cancellable: false, kind: 'order', price: null, order: { vendor_order_id: '1', summary: 'sell 5 AAPL' } }),
  wakeup({ wakeup_id: 'cancelled', state: 'cancelled', cancellable: false, price: { symbol: 'NVDA', kind: 'below', value: 180, pct_from: null, armed_price: null, fired_price: null } }),
  wakeup({
    wakeup_id: 'legacy', short_id: null, legacy: true,
    price: { symbol: 'MSFT', kind: 'pct_down', value: 4, pct_from: 'previous_close', armed_price: null, fired_price: null },
  }),
];

const NO_COMMANDS: CommandRun[] = [];
const NO_MESSAGES: ChatMessage[] = [];
type TaskHistory = Parameters<typeof useThreadStatusValue>[0]['taskHistory'];
const NO_TASKS: TaskHistory = {};

/** `count` subagent tasks the page loaded from history, all in `status`. A
 *  task runs while the thread has an open task channel, so a running one
 *  needs `hasActiveSubagents` on the panel too. */
function tasksIn(status: 'running' | 'completed', count: number): TaskHistory {
  const history: Record<string, TaskHistory[string]> = {};
  for (let i = 1; i <= count; i += 1) {
    history[`task:t${i}`] = { description: `Pull piece ${i}`, status, messages: [], lastActivityMs: Date.now() - i };
  }
  return history;
}

const runningCommand: CommandRun = {
  command_id: 'c-1', tool: 'Bash', description: 'Watch the build', exit_code: null, tool_call_id: null,
  log_path: '/tmp/c-1.log', started_at: '2030-01-01T00:00:00Z', handed_off_at: '2030-01-01T00:05:00Z',
  status: 'running', failure_reason: null, ended_at: null,
};

const section = (id: string) => {
  const el = document.querySelector<HTMLElement>(`[data-status-section="${id}"]`);
  if (!el) throw new Error(`no ${id} section`);
  return within(el);
};

/** A transcript whose one request set `steps`. */
function planned(steps: PlanStep[]): ChatMessage[] {
  return [
    createUserMessage('Compare margins', undefined, { id: 'u1' }) as ChatMessage,
    { ...createAssistantMessage('a1', undefined), planSnapshots: [{ order: 1, steps }] },
  ];
}

/** The panel as the chat view provides it: the status built by the view's
 *  own hook, from the watch, the thread's wakeups and the transcript. */
function Panel({
  watch = null, threadId = null, messages = NO_MESSAGES, awaitingAnswer = false,
  commands = NO_COMMANDS, taskHistory = NO_TASKS, hasActiveSubagents = false,
}: {
  watch?: MarketWatchState | null;
  threadId?: string | null;
  messages?: ChatMessage[];
  awaitingAnswer?: boolean;
  commands?: CommandRun[];
  taskHistory?: TaskHistory;
  hasActiveSubagents?: boolean;
}) {
  const { status } = useThreadStatusValue({
    marketWatch: watch,
    commands,
    threadId,
    isActive: true,
    cards: {},
    taskHistory,
    getTaskRuns: () => [],
    messages,
    isLoading: false,
    hasActiveSubagents,
    reportBackOwed: false,
    owedThreads: null,
    owedKinds: null,
    isHome: false,
    awaitingAnswer,
    from: null,
    onOpenSubagentTask: vi.fn(),
    onOpenCommand: vi.fn(),
    onOpenStatusPanel: vi.fn(),
    onJumpToLatest: vi.fn(),
  });
  return <ThreadStatusContext value={status}><StatusPanel /></ThreadStatusContext>;
}

/** The panel on a thread whose listing answers with `items`. */
function renderWakeups(items: Wakeup[], userTimezone = 'America/New_York') {
  mockFetch.mockResolvedValue({ thread_id: THREAD, user_timezone: userTimezone, wakeups: items });
  return renderWithProviders(<Panel threadId={THREAD} />);
}

const cancelledAs = (w: Wakeup): Wakeup => ({ ...w, state: 'cancelled', cancellable: false });

const CONTENT = ['As of 14:30:00 ET (Regular)', 'NVDA  178.34  +1.20%', 'TSLA  402.11  -0.85%'].join('\n');

describe('StatusPanel', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    flag = true;
  });

  it('renders the watched symbols', () => {
    renderWithProviders(<Panel watch={{ symbols: ['NVDA', 'TSLA'] }} />);
    expect(screen.getByText('NVDA')).toBeInTheDocument();
    expect(screen.getByText('TSLA')).toBeInTheDocument();
  });

  it('renders the quote block — header line plus quote rows — when content is present', () => {
    renderWithProviders(<Panel watch={{ symbols: ['NVDA', 'TSLA'], content: CONTENT }} />);
    // First line is the muted "As of …" header.
    expect(screen.getByText(/As of 14:30:00 ET/)).toBeInTheDocument();
    // Remaining lines are the quote rows (invented prices).
    expect(screen.getByText(/178\.34/)).toBeInTheDocument();
    expect(screen.getByText(/402\.11/)).toBeInTheDocument();
  });

  it('shows the waiting hint (and no updated caption) when content is absent', () => {
    renderWithProviders(<Panel watch={{ symbols: ['NVDA'] }} />);
    expect(screen.getByText(/Live prices appear here/)).toBeInTheDocument();
    expect(screen.queryByText(/Updated /)).not.toBeInTheDocument();
  });

  it('falls back to the agent\'s block when the quotes came back with no price', () => {
    const none: ThreadQuote = { price: null, pct: null, ext: null, places: 2, currency: 'USD', line: [], live: false };
    renderWithProviders(
      <FixedThreadQuotes quotes={{ bySymbol: { NVDA: none, TSLA: none }, phase: 'open' }}>
        <Panel watch={{ symbols: ['NVDA', 'TSLA'], content: CONTENT }} />
      </FixedThreadQuotes>,
    );
    expect(screen.getByText(/178\.34/)).toBeInTheDocument();
  });

  it('shows an updated-at caption when timestamp is set', () => {
    renderWithProviders(<Panel watch={{ symbols: ['NVDA'], timestamp: 1_700_000_000 }} />);
    expect(screen.getByText(/Updated /)).toBeInTheDocument();
  });

  it('renders a defensive empty state when there are no symbols', () => {
    renderWithProviders(<Panel watch={{ symbols: [] }} />);
    expect(screen.getByText(/No tickers are being watched/)).toBeInTheDocument();
  });

  it('says nothing is watched when there is no watch', () => {
    renderWithProviders(<Panel />);
    expect(screen.getByText(/No tickers are being watched/)).toBeInTheDocument();
  });

  it('lists every state a wakeup can be in, a legacy price target included', async () => {
    renderWakeups(WAKEUPS);
    const wakeupRows = () => screen.getAllByRole('listitem').filter((row) => row.hasAttribute('data-wakeup-state'));
    // Past five, the list folds the rest behind a toggle.
    await screen.findAllByRole('listitem');
    expect(wakeupRows()).toHaveLength(5);
    fireEvent.click(screen.getByRole('button', { name: 'Show 7 more' }));
    // The last item is Cancel all, which is no wakeup.
    const rows = wakeupRows();
    expect(mockFetch).toHaveBeenCalledWith(THREAD);
    expect(rows.map((row) => row.getAttribute('data-wakeup-state'))).toEqual([
      'armed', 'armed', 'armed', 'armed', 'held', 'held_usage', 'finished', 'fired', 'lapsed', 'expired', 'cancelled', 'armed',
    ]);
    expect(rows[0]).toHaveTextContent('NVDA ≥ 205');
    expect(rows[0]).toHaveTextContent('Pending · lapses in 2h');
    expect(rows[1]).toHaveTextContent('Morning check');
    expect(rows[1]).toHaveTextContent('2 of 5 · next');
    expect(rows[2]).toHaveTextContent(/^At /);
    expect(rows[3]).toHaveTextContent('Order fills or ends · buy 100 NVDA, limit $200.00');
    expect(rows[4]).toHaveTextContent('Fired · arrives when this turn ends');
    expect(rows[5]).toHaveTextContent('usage limit reached');
    expect(rows[6]).toHaveTextContent('Finished');
    expect(rows[7]).toHaveTextContent('TSLA -3% from previous close');
    expect(rows[7]).toHaveTextContent(/Fired · .* · 388\.40/);
    expect(rows[8]).toHaveTextContent('AAPL +2% from 230.00');
    expect(rows[8]).toHaveTextContent('Lapsed');
    expect(rows[9]).toHaveTextContent('Expired');
    expect(rows[10]).toHaveTextContent('NVDA ≤ 180');
    expect(rows[10]).toHaveTextContent('Cancelled');
    expect(rows[11]).toHaveTextContent('MSFT -4% from previous close');
  });

  it('says a fire held for the Claude plan waits for its reset', async () => {
    renderWakeups([
      wakeup({
        wakeup_id: 'held_plan', state: 'held_plan', kind: 'at', at: NEXT, timezone: 'UTC', price: null,
        expires_at: null, plan_reset_at: '2030-01-02T15:00:00Z',
      }),
    ]);
    const [row] = (await screen.findAllByRole('listitem')).filter((r) => r.hasAttribute('data-wakeup-state'));
    expect(row).toHaveAttribute('data-wakeup-state', 'held_plan');
    expect(row).toHaveTextContent(/Waiting for your Claude plan to reset at \S/);
  });

  it('names no reset time Claude never gave', async () => {
    renderWakeups([
      wakeup({
        wakeup_id: 'held_plan', state: 'held_plan', kind: 'at', at: NEXT, timezone: 'UTC', price: null,
        expires_at: null, plan_reset_at: null,
      }),
    ]);
    const [row] = (await screen.findAllByRole('listitem')).filter((r) => r.hasAttribute('data-wakeup-state'));
    expect(row).toHaveTextContent('Waiting for your Claude plan to reset');
    expect(row).not.toHaveTextContent(/reset at/);
  });

  it('names a series on another clock by its city', async () => {
    renderWakeups([WAKEUPS[1]], 'Asia/Shanghai');
    expect(await screen.findByText(/New York time/)).toBeInTheDocument();
  });

  it('opens to what a check looks at and what each look found', async () => {
    const look = (state: 'quiet' | 'failed', note: string, at: string) => ({ at, state, note, woke: false });
    renderWakeups([{ ...WAKEUPS[1], check: {
      kind: 'agent', target: 'Is any headline material?', script: 'watch/new.py', steps: 12, data: ['yfinance', 'news'], model: null,
      looks: [look('failed', 'feed.json is missing', '2030-01-01T15:00:00Z'), look('quiet', 'two routine headlines', '2030-01-01T14:00:00Z')],
    } }]);
    fireEvent.click(await screen.findByRole('button', { name: /Checked .* failed/ }));
    const pairs = [...document.querySelectorAll('[data-wakeup-check] dt')].map((dt) => [dt.textContent, dt.nextElementSibling!.textContent]);
    expect(pairs.slice(0, 4)).toEqual([
      ['Looks for', 'Is any headline material?'], ['Script', 'watch/new.py'], ['Data', 'yfinance and news'], ['Steps', 'Up to 12'],
    ]);
    expect(pairs.slice(4).map(([, found]) => found)).toEqual(['failedfeed.json is missing', 'two routine headlines']);
  });

  it('offers a cancel only on a cancellable wakeup, and shows the listing its answer carries', async () => {
    mockCancel.mockResolvedValue({
      results: [{ wakeup_id: 'price', outcome: 'cancelled' }],
      wakeups: [cancelledAs(WAKEUPS[0]), WAKEUPS[10]],
    });
    renderWakeups([WAKEUPS[0], WAKEUPS[10]]);
    const cancels = await screen.findAllByRole('button', { name: /Cancel the wakeup/ });
    expect(cancels).toHaveLength(1);
    expect(cancels[0]).toHaveAccessibleName('Cancel the wakeup NVDA ≥ 205');
    fireEvent.click(cancels[0]);
    await waitFor(() => expect(mockCancel).toHaveBeenCalledWith(THREAD, ['price']));
    await waitFor(() => expect(screen.queryByRole('button', { name: /Cancel the wakeup/ })).not.toBeInTheDocument());
    expect(screen.getAllByRole('listitem').map((row) => row.getAttribute('data-wakeup-state'))).toEqual(['cancelled', 'cancelled']);
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('says so when a cancel fails, and lets it be tried again', async () => {
    mockCancel.mockRejectedValue(new Error('Network Error'));
    renderWakeups([WAKEUPS[0]]);
    fireEvent.click(await screen.findByRole('button', { name: /Cancel the wakeup/ }));
    expect(await screen.findByRole('alert')).toHaveTextContent("Couldn't cancel this wakeup");
    expect(screen.getByRole('button', { name: /Cancel the wakeup/ })).not.toBeDisabled();
  });

  it('says the wakeup is already with the agent when the cancel is too late', async () => {
    mockCancel.mockResolvedValue({ results: [{ wakeup_id: 'held', outcome: 'too_late' }], wakeups: [WAKEUPS[4]] });
    renderWakeups([WAKEUPS[4]]);
    fireEvent.click(await screen.findByRole('button', { name: /Cancel the wakeup/ }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Already with the agent. Use Stop to end its turn.');
  });

  it('cancels every pending wakeup from one button', async () => {
    mockCancel.mockResolvedValue({ results: [], wakeups: [WAKEUPS[0], WAKEUPS[1]] });
    renderWakeups([WAKEUPS[0], WAKEUPS[1]]);
    fireEvent.click(await screen.findByRole('button', { name: 'Cancel all' }));
    await waitFor(() => expect(mockCancel).toHaveBeenCalledWith(THREAD, 'all'));
  });

  it('unfolds the wakeups when Cancel all fails for one the fold hides', async () => {
    const hidden = WAKEUPS[11];
    mockCancel.mockResolvedValue({ results: [{ wakeup_id: hidden.wakeup_id, outcome: 'too_late' }], wakeups: WAKEUPS });
    renderWakeups(WAKEUPS);
    fireEvent.click(await screen.findByRole('button', { name: 'Cancel all' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Already with the agent');
    const rows = screen.getAllByRole('listitem').filter((row) => row.hasAttribute('data-wakeup-state'));
    expect(rows).toHaveLength(12);
    expect(screen.getByRole('button', { name: 'Show less' })).toBeInTheDocument();
  });

  it('unfolds by what is hidden when the cancel settles, not when it started', async () => {
    const hidden = WAKEUPS[11];
    let settle!: (value: unknown) => void;
    mockCancel.mockReturnValue(new Promise((resolve) => { settle = resolve; }));
    renderWakeups(WAKEUPS);
    fireEvent.click(await screen.findByRole('button', { name: 'Show 7 more' }));
    fireEvent.click(screen.getByRole('button', { name: 'Cancel all' }));
    // Folded again while the cancel is on its way.
    fireEvent.click(screen.getByRole('button', { name: 'Show less' }));
    settle({ results: [{ wakeup_id: hidden.wakeup_id, outcome: 'too_late' }], wakeups: WAKEUPS });
    expect(await screen.findByRole('alert')).toHaveTextContent('Already with the agent');
    expect(screen.getByRole('button', { name: 'Show less' })).toBeInTheDocument();
  });

  it('lists no wakeups for a thread it has not read', () => {
    renderWithProviders(<Panel />);
    expect(screen.queryByText('Wakeups')).not.toBeInTheDocument();
    expect(mockFetch).not.toHaveBeenCalled();
  });

  it('says so when the thread has no wakeups', async () => {
    renderWakeups([]);
    expect(await screen.findByText('No wakeups in this thread.')).toBeInTheDocument();
  });

  it('shows nothing when wakeups are off', async () => {
    flag = false;
    renderWakeups([]);
    await waitFor(() => expect(mockFetch).not.toHaveBeenCalled());
    expect(screen.queryByText('Wakeups')).not.toBeInTheDocument();
  });

  it('shows wakeups alone without the empty watch-list state', async () => {
    renderWakeups([WAKEUPS[0]]);
    expect(await screen.findByText('Wakeups')).toBeInTheDocument();
    expect(screen.queryByText(/No tickers are being watched/)).not.toBeInTheDocument();
  });

  it('shows nothing outside a chat view', () => {
    const { container } = renderWithProviders(<StatusPanel />);
    expect(container).toBeEmptyDOMElement();
  });

  it('counts the plan in its caption, and a waiting step says so', () => {
    // A question to the reader keeps the unfinished plan waiting.
    renderWithProviders(<Panel awaitingAnswer messages={planned([
      { title: 'Pull filings', status: 'completed' },
      { title: 'Chart margins', status: 'in_progress' },
    ])} />);
    expect(screen.getByText('1 of 2 done')).toBeInTheDocument();
    expect(screen.getByText('waiting')).toBeInTheDocument();
    expect(screen.queryByText('not done')).not.toBeInTheDocument();
  });

  it.each([
    ['working', 'running', true],
    ['done', 'completed', false],
  ] as const)('folds a long %s section to five tasks and unfolds them from the toggle', (id, status, active) => {
    renderWithProviders(<Panel taskHistory={tasksIn(status, 8)} hasActiveSubagents={active} />);
    const rows = () => section(id).queryAllByText(/^Pull piece \d+$/);
    expect(rows()).toHaveLength(5);
    const toggle = section(id).getByTestId('status-fold-toggle');
    expect(toggle).toHaveAccessibleName('Show 3 more');
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    fireEvent.click(toggle);
    expect(rows()).toHaveLength(8);
    expect(toggle).toHaveAccessibleName('Show less');
    expect(toggle).toHaveAttribute('aria-expanded', 'true');
  });

  it('hides subagent tasks and keeps the running command when the working section folds', () => {
    renderWithProviders(
      <Panel taskHistory={tasksIn('running', 8)} hasActiveSubagents commands={[runningCommand]} />,
    );
    expect(section('working').getByText('Watch the build')).toBeInTheDocument();
    expect(section('working').queryAllByText(/^Pull piece \d+$/)).toHaveLength(4);
    expect(section('working').getByTestId('status-fold-toggle')).toHaveAccessibleName('Show 4 more');
  });
});
