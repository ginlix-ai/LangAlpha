/**
 * Which wake turns fold into the quiet checks' row. A turn that ended quietly
 * and changed nothing folds with the quiet turns beside it; one that set or
 * cancelled a wakeup on the way shows as any turn does; one still running
 * shows until it ends, then joins the row above it.
 */
import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import '@testing-library/jest-dom';
import { fireEvent } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import MessageList from '../MessageList';
import { MessageActionsProvider, type MessageActions } from '../messageList/MessageActionsContext';
import type { MessageRecord } from '../messageList/types';
import { deliveredNoticeRow } from '../../session/wakeupEvents';

vi.mock('@/lib/framer', async () => {
  const ReactActual = await vi.importActual<typeof import('react')>('react');
  const FRAMER_ONLY_PROPS = new Set([
    'initial', 'animate', 'exit', 'transition', 'variants',
    'whileHover', 'whileTap', 'whileInView', 'layout', 'layoutId',
    'onAnimationComplete', 'onAnimationStart',
  ]);
  const createEl = ReactActual.createElement as (type: unknown, props?: unknown, ...children: unknown[]) => React.ReactElement;
  const make = (Comp: React.ElementType | string) =>
    function MotionStub({ children, ...props }: { children?: React.ReactNode } & Record<string, unknown>) {
      const domProps: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(props)) {
        if (!FRAMER_ONLY_PROPS.has(k)) domProps[k] = v;
      }
      return createEl(Comp, domProps, children);
    };
  return {
    ...await vi.importActual<typeof import('@/lib/framer')>('@/lib/framer'),
    motion: new Proxy({} as Record<string, unknown>, {
      get: (_t, key: string) => (key === 'create' ? make : make(key)),
    }),
    AnimatePresence: ({ children }: { children?: React.ReactNode }) =>
      ReactActual.createElement(ReactActual.Fragment, null, children),
    animate: () => ({ stop: () => {} }),
  };
});

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));

vi.mock('../Markdown', () => ({
  default: ({ content }: { content: string }) => <div data-testid="markdown-content">{content}</div>,
}));

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));

vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'light', setTheme: () => {} }),
}));

type Msg = Record<string, unknown>;
const at = (m: number) => new Date(Date.UTC(2030, 0, 2, 14, m));

// Made-up labels only.
function wakeTurn(turn: number, args: Record<string, unknown>, over: Msg = {}): Msg[] {
  const notice = {
    wakeup_id: `wk-${turn}`, short_id: `w_${turn}`, label: `check ${turn}`, kind: 'at', notice: 'fire',
    seq: 1, total: 1, last: true, skipped: 0, fired_at: at(turn).toISOString(),
  };
  return [
    {
      id: `history-wakeup-wake-${turn}`, role: 'notification', content: '', variant: 'info', timestamp: at(turn),
      wakeup: { source: 'wake', notices: [notice], turnIndex: turn },
    },
    {
      id: `a${turn}`, role: 'assistant', content: '', contentType: 'text', timestamp: at(turn), isStreaming: false,
      turnIndex: turn, completedAt: at(turn).getTime() + 2000,
      contentSegments: [{ type: 'tool_call', order: 0, toolCallId: `tc-${turn}` }],
      reasoningProcesses: {},
      toolCallProcesses: {
        [`tc-${turn}`]: {
          toolName: 'schedule_wakeup', toolCall: { name: 'schedule_wakeup', args },
          toolCallResult: {
            content: 'Ended without a reply.', content_type: 'text', tool_call_id: `tc-${turn}`,
            artifact: { quiet: true, changed: 'triggers' in args },
          },
          isInProgress: false, isComplete: true, isFailed: false, order: 0,
        },
      },
      ...over,
    },
  ];
}

const opening: Msg[] = [
  { id: 'u0', role: 'user', content: 'set the checks', contentType: 'text', timestamp: at(0), isStreaming: false, turnIndex: 0 },
  {
    id: 'a0', role: 'assistant', content: 'set', contentType: 'text', timestamp: at(0), isStreaming: false, turnIndex: 0,
    completedAt: at(0).getTime() + 2000, contentSegments: [{ type: 'text', content: 'set', order: 0 }],
    reasoningProcesses: {}, toolCallProcesses: {},
  },
];

const QUIET = { quiet: 'nothing new' };
const CHANGED = { triggers: [{ at: '2030-01-02T15:00' }], quiet: 'nothing new' };

function renderList(messages: Msg[], isLoading = false, actions: MessageActions = {}) {
  const view = (msgs: Msg[], loading: boolean) => (
    <MessageActionsProvider actions={actions}>
      <MessageList messages={msgs as MessageRecord[]} isLoading={loading} />
    </MessageActionsProvider>
  );
  const result = renderWithProviders(view(messages, isLoading));
  return { ...result, rerenderList: (msgs: Msg[], loading: boolean) => result.rerender(view(msgs, loading)) };
}

/** How many checks each fold of the given ending stands for, in order. */
const folds = (container: HTMLElement, end: 'quiet' | 'stopped' = 'quiet') =>
  Array.from(container.querySelectorAll(`[data-check-end="${end}"]`)).map((el) => el.getAttribute('data-quiet-checks'));
const wakeRows = (container: HTMLElement) => container.querySelectorAll('[data-wakeup]').length;

describe('quiet checks fold', () => {
  it('folds back-to-back quiet turns into one row that opens to one line each', () => {
    const { container } = renderList([...opening, ...wakeTurn(1, QUIET), ...wakeTurn(2, QUIET), ...wakeTurn(3, QUIET)]);
    expect(folds(container)).toEqual(['3']);
    expect(wakeRows(container)).toBe(0);

    const toggle = container.querySelector('[data-quiet-checks] button') as HTMLElement;
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    fireEvent.click(toggle);
    expect(toggle).toHaveAttribute('aria-expanded', 'true');
    expect(container.querySelectorAll('[data-quiet-checks] li')).toHaveLength(3);
  });

  it('shows a turn that changed a wakeup, which splits the run around it', () => {
    const { container } = renderList([
      ...opening, ...wakeTurn(1, QUIET), ...wakeTurn(2, QUIET), ...wakeTurn(3, CHANGED), ...wakeTurn(4, QUIET),
    ]);
    expect(folds(container)).toEqual(['2', '1']);
    expect(wakeRows(container)).toBe(1);
  });

  // A row of another kind inside a quiet turn (a task's report, a divider)
  // would be hidden by folding the turn, or would leave it half folded.
  it('shows a quiet turn whole when another row sits among its replies', () => {
    const [opener, reply] = wakeTurn(2, QUIET);
    const quote = {
      toolName: 'get_quote', toolCall: { name: 'get_quote', args: {} },
      isInProgress: false, isComplete: true, isFailed: false, order: 0,
    };
    const { container } = renderList([
      ...opening, ...wakeTurn(1, QUIET),
      opener,
      { ...reply, id: 'a2-first', contentSegments: [{ type: 'tool_call', order: 0, toolCallId: 'tc-q' }], toolCallProcesses: { 'tc-q': quote } },
      { id: 'n2', role: 'notification', content: 'Context summarized', variant: 'info', timestamp: at(2) },
      { ...reply, id: 'a2-rest' },
    ]);
    expect(folds(container)).toEqual(['1']);
    expect(wakeRows(container)).toBe(1);
    expect(container.textContent).toContain('Context summarized');
  });

  it('folds a price alert the quiet turn took in, from before wakeups, into its entry', () => {
    const [opener, reply] = wakeTurn(2, QUIET);
    const alert = deliveredNoticeRow({
      content: '', market_alert: { target_id: 'tg-1', notice: 'hit', symbol: 'ACME', kind: 'above', value: 205 },
    } as never, at(2));
    const { container } = renderList([
      ...opening, ...wakeTurn(1, QUIET),
      opener, { ...reply, id: 'a2-first' }, alert as unknown as Msg, { ...reply, id: 'a2-rest' },
    ]);
    expect(folds(container)).toEqual(['2']);
    expect(container.querySelector('[data-market-alert]')).toBeNull();
    fireEvent.click(container.querySelector('[data-quiet-checks] button') as HTMLElement);
    expect(container.querySelectorAll('[data-quiet-checks] li')).toHaveLength(2);
  });

  it('shows a running quiet turn until it ends, then folds it into the row above', () => {
    const running = wakeTurn(3, QUIET, { isStreaming: true });
    const { container, rerenderList } = renderList([...opening, ...wakeTurn(1, QUIET), ...wakeTurn(2, QUIET), ...running], true);
    expect(folds(container)).toEqual(['2']);
    expect(wakeRows(container)).toBe(1);

    rerenderList([...opening, ...wakeTurn(1, QUIET), ...wakeTurn(2, QUIET), ...wakeTurn(3, QUIET)], false);
    expect(folds(container)).toEqual(['3']);
    expect(wakeRows(container)).toBe(0);
  });
});

/** A wake turn a Claude plan's limit stopped, before it did anything unless
 *  `segments` says otherwise. */
function stoppedTurn(turn: number, segments: Msg[] = []): Msg[] {
  const [opener, reply] = wakeTurn(turn, QUIET);
  return [opener, {
    ...reply,
    contentSegments: segments,
    toolCallProcesses: {},
    error: true,
    structuredError: {
      message: 'Server words.',
      planRefusal: { reason: 'plan_stopped', window: 'seven_day', until: '2999-01-01T00:00:00Z', creditsBilled: false },
    },
  }];
}

const stoppedFolds = (container: HTMLElement) => folds(container, 'stopped');

describe('checks a plan limit stopped', () => {
  it('folds back-to-back stopped turns into one row with one card under it', () => {
    const { container, getAllByText } = renderList([...opening, ...stoppedTurn(1), ...stoppedTurn(2), ...stoppedTurn(3)]);
    expect(stoppedFolds(container)).toEqual(['3']);
    expect(wakeRows(container)).toBe(0);
    expect(getAllByText('models:claudeCodePlan.limitTitle')).toHaveLength(1);
  });

  it('keeps a stopped turn that did work first, which splits the run', () => {
    const wrote = [{ type: 'text', content: 'halfway', order: 0 }];
    const { container } = renderList([...opening, ...stoppedTurn(1), ...stoppedTurn(2, wrote), ...stoppedTurn(3)]);
    expect(stoppedFolds(container)).toEqual(['1', '1']);
    expect(wakeRows(container)).toBe(1);
  });

  it('keeps a stopped turn that drew a sources pill before the stop', () => {
    const [opener, reply] = stoppedTurn(2);
    const sourced = {
      ...reply,
      provenanceRecords: {
        r1: { record_id: 'r1', source_type: 'web', identifier: 'https://example.com/a', timestamp: '2026-01-01T00:00:00Z' },
      },
    };
    const { container } = renderList([...opening, ...stoppedTurn(1), opener, sourced, ...stoppedTurn(3)]);
    expect(stoppedFolds(container)).toEqual(['1', '1']);
    expect(wakeRows(container)).toBe(1);
  });

  it("hands the newest stop's reply back below the fold, with its ways on", () => {
    const actions = { onRetry: vi.fn(), onRetryOnPickedModel: vi.fn() };
    const { getAllByRole, queryByTitle } = renderList([...opening, ...stoppedTurn(1), ...stoppedTurn(2)], false, actions);
    const retry = getAllByRole('button', { name: 'models:claudeCodePlan.retryNow' });
    expect(retry).toHaveLength(1);
    fireEvent.click(retry[0]);
    expect(actions.onRetry).toHaveBeenCalledTimes(1);
    fireEvent.click(getAllByRole('button', { name: 'models:claudeCodePlan.otherModel' })[0]);
    expect(actions.onRetryOnPickedModel).toHaveBeenCalledTimes(1);
    // The card's Retry stands for the footer's.
    expect(queryByTitle('chatView:chat.actions.retry')).toBeNull();
  });

  it('keeps the card of a stop whose turn took in a notice after its reply', () => {
    const alert = deliveredNoticeRow({
      content: '', market_alert: { target_id: 'tg-1', notice: 'hit', symbol: 'ACME', kind: 'above', value: 205 },
    } as never, at(2));
    const actions = { onRetry: vi.fn(), onRetryOnPickedModel: vi.fn() };
    const { container, getAllByRole } = renderList([...opening, ...stoppedTurn(1), ...stoppedTurn(2), alert as unknown as Msg], false, actions);
    expect(stoppedFolds(container)).toEqual(['2']);
    expect(getAllByRole('button', { name: 'models:claudeCodePlan.retryNow' })).toHaveLength(1);
  });

  it('leaves the stop to its fold while a later turn runs with nothing drawn yet', () => {
    // Between two model calls the running turn's bubble holds a hidden tool
    // alone, so the list draws no bubble for it.
    const [opener, reply] = wakeTurn(3, QUIET);
    const running = {
      ...reply,
      contentSegments: [{ type: 'tool_call', order: 0, toolCallId: 'tc-todo' }],
      toolCallProcesses: {
        'tc-todo': {
          toolName: 'TodoWrite', toolCall: { name: 'TodoWrite', args: { todos: [{ content: 'Look again', status: 'pending' }] } },
          toolCallResult: { content: 'Updated todo list', content_type: 'text', tool_call_id: 'tc-todo' },
          isInProgress: false, isComplete: true, isFailed: false, order: 0,
        },
      },
    };
    const { container, queryByText } = renderList([...opening, ...stoppedTurn(1), ...stoppedTurn(2), opener, running], true);
    expect(stoppedFolds(container)).toEqual(['2']);
    expect(queryByText('models:claudeCodePlan.limitTitle')).toBeNull();
  });

  it('leaves the stop to its fold once a later turn follows it', () => {
    const later: Msg[] = [
      { id: 'u9', role: 'user', content: 'and now?', contentType: 'text', timestamp: at(9), isStreaming: false, turnIndex: 9 },
      {
        id: 'a9', role: 'assistant', content: 'fine', contentType: 'text', timestamp: at(9), isStreaming: false, turnIndex: 9,
        completedAt: at(9).getTime() + 2000, contentSegments: [{ type: 'text', content: 'fine', order: 0 }],
        reasoningProcesses: {}, toolCallProcesses: {},
      },
    ];
    const actions = { onRetry: vi.fn(), onRetryOnPickedModel: vi.fn() };
    const { container, queryByRole } = renderList([...opening, ...stoppedTurn(1), ...stoppedTurn(2), ...later], false, actions);
    expect(stoppedFolds(container)).toEqual(['2']);
    expect(queryByRole('status')).toBeNull();
    expect(queryByRole('button', { name: 'models:claudeCodePlan.retryNow' })).toBeNull();
  });

  it('runs apart from the quiet checks beside it', () => {
    const { container } = renderList([...opening, ...wakeTurn(1, QUIET), ...stoppedTurn(2), ...stoppedTurn(3)]);
    expect(folds(container)).toEqual(['1']);
    expect(stoppedFolds(container)).toEqual(['2']);
  });
});

describe('the Retry of a turn a limit or a rule kept from running', () => {
  it.each([['limit', 1], ['suspended', 0]] as const)('%s', (kind, offered) => {
    const [opener, reply] = stoppedTurn(1);
    const failed = { ...reply, structuredError: { message: 'Server words.', ruleStop: { kind } } };
    const { queryAllByTitle } = renderList([...opening, opener, failed], false, { onRetry: vi.fn() });
    expect(queryAllByTitle('chatView:chat.actions.retry')).toHaveLength(offered);
  });
});
