/**
 * What decides that a turn can fold, and what keeps it from settling.
 *
 * Two ways a turn used to lose the fold silently. A transcript whose producer
 * writes ISO-string timestamps (the market panel) had no readable start, and a
 * turn with no start gets no row at all, so the whole panel quietly kept the
 * pre-fold layout. And a background task outlives the stream that launched it:
 * the turn settled the moment the main stream ended, collapsing the one row
 * that says the work is still going.
 */
import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import '@testing-library/jest-dom';
import { act, fireEvent } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import MessageList from '../MessageList';
import { MessageActionsProvider } from '../messageList/MessageActionsContext';
import type { MessageRecord } from '../messageList/types';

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

function renderList(messages: Msg[], isLoading = false, actions: Record<string, unknown> = {}) {
  return renderWithProviders(
    <MessageActionsProvider actions={actions}>
      <MessageList messages={messages as MessageRecord[]} isLoading={isLoading} />
    </MessageActionsProvider>,
  );
}

const foldState = (container: HTMLElement) =>
  container.querySelector('[data-turn-fold]')?.getAttribute('data-turn-fold') ?? null;

describe('turn fold — reading a turn\'s start time', () => {
  it('folds a turn whose producer writes ISO-string timestamps', () => {
    // An ISO string on both roles, which the untyped record allows beside a Date.
    const startedAt = new Date('2026-09-21T15:04:00.000Z').toISOString();
    const repliedAt = new Date('2026-09-21T15:04:12.000Z').toISOString();
    const { container } = renderList([
      { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: startedAt, isStreaming: false },
      {
        id: 'a0', role: 'assistant', content: 'answer', contentType: 'text',
        timestamp: repliedAt, isStreaming: false,
        completedAt: Date.parse('2026-09-21T15:04:12.000Z'),
        contentSegments: [
          { type: 'tool_call', order: 0, toolCallId: 'tc-0' },
          { type: 'text', content: 'answer', order: 1 },
        ],
        reasoningProcesses: {},
        toolCallProcesses: {
          'tc-0': {
            toolName: 'WebSearch', toolCall: { args: {} },
            isInProgress: false, isComplete: true, isFailed: false,
          },
        },
      },
    ]);

    expect(foldState(container)).toBe('collapsed');
    // Both ends of the turn were read, so the header carries a duration rather
    // than the bare `chat.worked` a turn with no end time falls back to.
    expect(container.querySelector('[data-turn-fold] button')?.textContent).toContain('chatView:chat.workedFor');
  });
});

describe('turn fold — work a jump asks for', () => {
  it('opens that turn\'s work, and again after the reader shut it', () => {
    const messages = [
      { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: '2026-09-21T15:04:00.000Z', isStreaming: false },
      {
        id: 'a0', role: 'assistant', content: 'answer', contentType: 'text', timestamp: '2026-09-21T15:04:12.000Z', isStreaming: false,
        completedAt: Date.parse('2026-09-21T15:04:12.000Z'),
        contentSegments: [{ type: 'tool_call', order: 0, toolCallId: 'tc-0' }, { type: 'text', content: 'answer', order: 1 }],
        reasoningProcesses: {},
        toolCallProcesses: { 'tc-0': { toolName: 'WebSearch', toolCall: { args: {} }, isInProgress: false, isComplete: true, isFailed: false } },
      },
    ] as MessageRecord[];
    const list = (openWork: { turn: number } | null) => (
      <MessageActionsProvider actions={{}}><MessageList messages={messages} openWork={openWork} /></MessageActionsProvider>
    );
    const { container, rerender } = renderWithProviders(list(null));
    expect(foldState(container)).toBe('collapsed');
    rerender(list({ turn: 0 }));
    expect(foldState(container)).toBe('expanded');
    act(() => container.querySelector<HTMLButtonElement>('[data-turn-fold] button')!.click());
    expect(foldState(container)).toBe('collapsed');
    rerender(list({ turn: 0 }));
    expect(foldState(container)).toBe('expanded');
  });
});

describe('turn fold — a refused send sharing the turn\'s count', () => {
  it('heads the answer of the send the turn ran, below its question', () => {
    // The server refused the first send before admitting it, so the next one
    // was admitted under the same count: both pairs carry turn 43.
    const at = (s: number) => new Date(Date.UTC(2026, 8, 21, 15, 4, s));
    const { container } = renderList([
      { id: 'u-refused', role: 'user', content: 'first try', contentType: 'text', timestamp: at(0), isStreaming: false, turnIndex: 43 },
      {
        id: 'a-refused', role: 'assistant', content: 'refused', contentType: 'text', timestamp: at(1), isStreaming: false,
        turnIndex: 43, error: 'Server error 500', contentSegments: [{ type: 'text', content: 'refused', order: 0 }],
        reasoningProcesses: {}, toolCallProcesses: {},
      },
      { id: 'u-sent', role: 'user', content: 'go on', contentType: 'text', timestamp: at(30), isStreaming: false, turnIndex: 43 },
      {
        id: 'a-sent', role: 'assistant', content: 'answer', contentType: 'text', timestamp: at(32), isStreaming: false,
        turnIndex: 43, completedAt: at(42).getTime(),
        contentSegments: [
          { type: 'tool_call', order: 0, toolCallId: 'tc-0' },
          { type: 'text', content: 'answer', order: 1 },
        ],
        reasoningProcesses: {},
        toolCallProcesses: {
          'tc-0': {
            toolName: 'WebSearch', toolCall: { args: {} },
            isInProgress: false, isComplete: true, isFailed: false,
          },
        },
      },
    ]);

    const rows = container.querySelectorAll('[data-turn-fold]');
    expect(rows).toHaveLength(1);
    const question = Array.from(container.querySelectorAll('*')).find((el) => el.textContent === 'go on');
    expect(question).toBeTruthy();
    expect(question!.compareDocumentPosition(rows[0]) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });
});

describe('turn fold — a stamp on a bubble the list never paints', () => {
  it('times a steered turn whose continuation settled empty', () => {
    // The agent resumed after steering and produced nothing, so the
    // continuation is both a steering continuation and an orphan:
    // `isOrphanAssistantMessage` keeps it off screen, while finalization and
    // both replay paths stamped the turn's end on it and nowhere else.
    const { container } = renderList([
      { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: new Date('2026-09-21T15:04:00.000Z'), isStreaming: false },
      {
        id: 'a0', role: 'assistant', content: 'answer', contentType: 'text',
        timestamp: new Date('2026-09-21T15:04:02.000Z'), isStreaming: false,
        contentSegments: [
          { type: 'tool_call', order: 0, toolCallId: 'tc-0' },
          { type: 'text', content: 'answer', order: 1 },
        ],
        reasoningProcesses: {},
        toolCallProcesses: {
          'tc-0': { toolName: 'WebSearch', toolCall: { args: {} }, isInProgress: false, isComplete: true, isFailed: false },
        },
      },
      {
        id: 'a1', role: 'assistant', content: '', contentType: 'text', isSteering: true,
        timestamp: new Date('2026-09-21T15:04:20.000Z'), isStreaming: false,
        contentSegments: [], reasoningProcesses: {}, toolCallProcesses: {},
        completedAt: Date.parse('2026-09-21T15:04:20.000Z'),
      },
    ]);

    expect(foldState(container)).toBe('collapsed');
    expect(container.querySelector('[data-turn-fold] button')?.textContent).toContain('chatView:chat.workedFor');
  });
});

describe('turn fold — a running turn whose bubble is hidden between model calls', () => {
  it('leaves the turn before it settled', () => {
    // Between two model calls the bubble is not streaming, and one whose only
    // call so far is TodoWrite draws nothing, so the list hides it. The
    // session still loading belongs to that turn, not to the last one painted.
    const { container } = renderList([
      { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: new Date(), isStreaming: false },
      {
        id: 'a0', role: 'assistant', content: 'answer', contentType: 'text',
        timestamp: new Date(), isStreaming: false, completedAt: Date.now(),
        contentSegments: [
          { type: 'tool_call', order: 0, toolCallId: 'tc-0' },
          { type: 'text', content: 'answer', order: 1 },
        ],
        reasoningProcesses: {},
        toolCallProcesses: {
          'tc-0': { toolName: 'WebSearch', toolCall: { args: {} }, isInProgress: false, isComplete: true, isFailed: false },
        },
      },
      { id: 'u1', role: 'user', content: 'track the steps', contentType: 'text', timestamp: new Date(), isStreaming: false },
      {
        id: 'a1', role: 'assistant', content: '', contentType: 'text',
        timestamp: new Date(), isStreaming: false,
        contentSegments: [{ type: 'tool_call', order: 0, toolCallId: 'tc-todo' }],
        reasoningProcesses: {},
        toolCallProcesses: {
          'tc-todo': {
            toolName: 'TodoWrite',
            toolCall: { args: { todos: [{ content: 'Pull the 10-K', status: 'pending' }] } },
            toolCallResult: { content: 'Updated todo list' },
            isInProgress: false, isComplete: true, isFailed: false,
          },
        },
      },
    ], true);

    expect(container.querySelector('[data-message-id="a1"]')).toBeNull();
    expect(foldState(container)).toBe('collapsed');
  });
});

describe('turn fold — the bubble reads the turn\'s liveness, not its own', () => {
  const withDeliverable = (searching: boolean): Msg[] => [
    { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: new Date(), isStreaming: false },
    {
      id: 'a0', role: 'assistant', content: 'answer', contentType: 'text',
      timestamp: new Date(), isStreaming: false,
      contentSegments: [
        { type: 'tool_call', order: 0, toolCallId: 'tc-write' },
        { type: 'text', content: 'answer', order: 1 },
        { type: 'tool_call', order: 2, toolCallId: 'tc-search' },
      ],
      reasoningProcesses: {},
      toolCallProcesses: {
        'tc-write': {
          toolName: 'Write', order: 0, isFailed: false, isComplete: true, isInProgress: false,
          toolCallResult: { content: 'ok' },
          toolCall: { name: 'Write', args: { file_path: 'results/report.md', content: 'x' } },
        },
        'tc-search': {
          toolName: 'WebSearch', toolCall: { args: {} },
          isInProgress: searching, isComplete: !searching, isFailed: false,
          _createdAt: Date.now(),
        },
      },
    },
  ];

  it('holds the deliverables deck back while the turn is still running', () => {
    // Publishing the deck over results a running turn can still rewrite is the
    // bug here.
    const running = renderList(withDeliverable(true), true, { onOpenFile: vi.fn() });
    expect(foldState(running.container)).toBe('live');
    expect(running.container.querySelector('.turn-file-card')).toBeNull();

    const landed = renderList(withDeliverable(false), false, { onOpenFile: vi.fn() });
    expect(foldState(landed.container)).toBe('collapsed');
    expect(landed.container.querySelector('.turn-file-card')).not.toBeNull();
  });

  /** A button within reach: drawn, in a row that is not hidden. */
  const reachable = (c: HTMLElement, title: string) => {
    const button = c.querySelector(`button[title="${title}"]`);
    return !!button && button.closest('[aria-hidden]')?.getAttribute('aria-hidden') !== 'true';
  };

  it('keeps rating and regenerate out of reach until the turn ends', () => {
    // Rating an answer a running turn can still change asks about a reply that
    // does not exist yet, and regenerate would race the turn.
    const running = renderList(withDeliverable(true), true, { onRegenerate: vi.fn(), onThumbUp: vi.fn() });
    expect(reachable(running.container, 'chatView:chat.actions.goodResponse')).toBe(false);
    expect(reachable(running.container, 'chatView:chat.actions.regenerate')).toBe(false);

    const landed = renderList(withDeliverable(false), false, { onRegenerate: vi.fn(), onThumbUp: vi.fn() });
    expect(reachable(landed.container, 'chatView:chat.actions.goodResponse')).toBe(true);
    expect(reachable(landed.container, 'chatView:chat.actions.regenerate')).toBe(true);
  });
});

describe('turn fold — a steer splitting the turn', () => {
  it('keeps the reply the steer answered, and folds the working on both sides', () => {
    // The agent takes a steer in only at its next model call, so the bubble
    // before it closes with what the reader was answered with when they spoke
    // again. Folded as the turn's working, that answer left the collapsed turn
    // while the steer that replied to it stayed.
    const done = { isInProgress: false, isComplete: true, isFailed: false };
    const { container, getByText, queryByText } = renderList([
      { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: new Date('2026-11-20T15:40:00.000Z'), isStreaming: false, turnIndex: 0 },
      {
        id: 'a0', role: 'assistant', content: '', contentType: 'text', turnIndex: 0,
        timestamp: new Date('2026-11-20T15:40:02.000Z'), isStreaming: false,
        contentSegments: [
          { type: 'text', content: 'checking the tape', order: 0 },
          { type: 'tool_call', order: 1, toolCallId: 'tc-0' },
          { type: 'text', content: 'first answer', order: 2 },
        ],
        reasoningProcesses: {},
        toolCallProcesses: { 'tc-0': { toolName: 'WebSearch', toolCall: { args: {} }, ...done } },
      },
      {
        id: 'u1', role: 'user', content: 'steer', contentType: 'text', turnIndex: 0, steeringDelivered: true,
        timestamp: new Date('2026-11-20T15:41:00.000Z'), isStreaming: false,
      },
      {
        id: 'a1', role: 'assistant', content: '', contentType: 'text', isSteering: true, turnIndex: 0,
        timestamp: new Date('2026-11-20T15:41:02.000Z'), isStreaming: false,
        completedAt: Date.parse('2026-11-20T15:41:30.000Z'),
        contentSegments: [
          { type: 'text', content: 'pulling the chain', order: 0 },
          { type: 'tool_call', order: 1, toolCallId: 'tc-1' },
          { type: 'text', content: 'second answer', order: 2 },
        ],
        reasoningProcesses: {},
        toolCallProcesses: { 'tc-1': { toolName: 'WebSearch', toolCall: { args: {} }, ...done } },
      },
    ]);

    expect(foldState(container)).toBe('collapsed');
    expect(getByText('first answer')).toBeInTheDocument();
    expect(getByText('second answer')).toBeInTheDocument();
    expect(queryByText('checking the tape')).toBeNull();
    expect(queryByText('pulling the chain')).toBeNull();
  });
});

describe('turn fold — which of a turn\'s texts read as its answer', () => {
  const done = { isInProgress: false, isComplete: true, isFailed: false };
  const call = (toolName: string) => ({ toolName, toolCall: { args: {} }, ...done });
  const ANSWER = [
    '## Summary', '', '| Ticker | Move |', '|---|---|', '| AAA | +3% |', '| BBB | -2% |', '',
    '## Takeaway', '', 'Both moved on the same print.',
  ].join('\n');
  const turn = (segments: Record<string, unknown>[], extra: Record<string, unknown> = {}) => [
    { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: new Date('2026-11-20T15:40:00.000Z'), isStreaming: false },
    {
      id: 'a0', role: 'assistant', content: '', contentType: 'text',
      timestamp: new Date('2026-11-20T15:40:02.000Z'), isStreaming: false,
      completedAt: Date.parse('2026-11-20T15:41:00.000Z'),
      contentSegments: segments, reasoningProcesses: {},
      toolCallProcesses: { 'tc-0': call('WebSearch'), 'tc-1': call('UpdatePlan'), 'tc-2': call('ExecuteCode') },
      ...extra,
    },
  ];

  it('keeps an answer the agent wrote before one more call, beside its closing line', () => {
    const { container, getByText, queryByText } = renderList(turn([
      { type: 'text', content: 'Checking the tape.', order: 0 },
      { type: 'tool_call', order: 1, toolCallId: 'tc-0' },
      { type: 'text', content: ANSWER, order: 2 },
      { type: 'tool_call', order: 3, toolCallId: 'tc-1' },
      { type: 'text', content: 'Saved it to the notes.', order: 4 },
    ]));

    expect(getByText(/Both moved on the same print/)).toBeInTheDocument();
    expect(getByText('Saved it to the notes.')).toBeInTheDocument();
    expect(queryByText('Checking the tape.')).toBeNull();
    // The turn-end landing reads the answer from its top, not the line under it.
    expect(container.querySelector('[data-reply-start]')).toHaveTextContent('Both moved on the same print');
  });

  it('reads a turn that stopped mid-work as one with no answer, not as answered by its last line', () => {
    // With no answer, the turn lays out its work rather than standing a line
    // of narration alone under the fold row as if it were the reply.
    const { container } = renderList(turn([
      { type: 'text', content: 'Checking the tape.', order: 0 },
      { type: 'tool_call', order: 1, toolCallId: 'tc-0' },
      { type: 'text', content: 'Now let me compute the ratios:', order: 2 },
      { type: 'tool_call', order: 3, toolCallId: 'tc-2' },
    ]));

    expect(foldState(container)).toBe('process');
  });

  it('keeps a short closing answer the agent ticked its plan after', () => {
    const { container, getByText } = renderList(turn([
      { type: 'text', content: 'Checking the tape.', order: 0 },
      { type: 'tool_call', order: 1, toolCallId: 'tc-0' },
      { type: 'text', content: 'The first is cheaper on earnings.', order: 2 },
      { type: 'tool_call', order: 3, toolCallId: 'tc-1' },
    ]));

    expect(foldState(container)).toBe('collapsed');
    expect(getByText('The first is cheaper on earnings.')).toBeInTheDocument();
  });

  it('keeps the text leading into an approval the user is asked for', () => {
    const { getByText } = renderList(turn([
      { type: 'text', content: 'Checking the tape.', order: 0 },
      { type: 'tool_call', order: 1, toolCallId: 'tc-0' },
      { type: 'text', content: 'Placing a limit order for ten shares.', order: 2 },
      { type: 'tool_approval', order: 3, proposalId: 'p-1' },
      { type: 'text', content: 'Waiting on your approval.', order: 4 },
    ]));

    expect(getByText('Placing a limit order for ten shares.')).toBeInTheDocument();
  });

  it('keeps the text leading into a question the user is asked', () => {
    const { getByText } = renderList(turn([
      { type: 'text', content: 'Your profile is empty, so I prepared three starting points.', order: 0 },
      { type: 'user_question', order: 1, questionId: 'q-1' },
      { type: 'text', content: 'Pick one and I will start.', order: 2 },
    ], { userQuestions: { 'q-1': { question: 'Which one?', options: [], interruptId: 'q-1', status: 'answered' } } }));

    expect(getByText('Your profile is empty, so I prepared three starting points.')).toBeInTheDocument();
  });
});

describe('turn fold — a turn the thread holds before any work', () => {
  const at = (s: number) => new Date(Date.UTC(2026, 10, 24, 0, 20, s));
  const history: Msg[] = [
    { id: 'u0', role: 'user', content: 'earlier', contentType: 'text', timestamp: at(0), isStreaming: false },
    {
      id: 'a0', role: 'assistant', content: 'reply', contentType: 'text', timestamp: at(1), isStreaming: false,
      completedAt: at(5).getTime(), contentSegments: [{ type: 'text', content: 'reply', order: 0 }],
      reasoningProcesses: {}, toolCallProcesses: {},
    },
  ];
  const ask: Msg = { id: 'u1', role: 'user', content: 'what now', contentType: 'text', timestamp: at(30), isStreaming: false };
  const reply = (segments: Msg[]): Msg => ({
    id: 'a1', role: 'assistant', content: '', contentType: 'text', timestamp: at(31), isStreaming: true,
    contentSegments: segments, reasoningProcesses: {}, toolCallProcesses: {},
  });
  const render = (messages: Msg[], holding: boolean) => renderWithProviders(
    <MessageActionsProvider actions={{}}>
      <MessageList messages={messages as MessageRecord[]} isLoading holding={holding} />
    </MessageActionsProvider>,
  );
  const sentWords = (container: HTMLElement) =>
    container.querySelector('[data-message-id="u1"]')?.textContent ?? '';

  it('draws its message pending, with no row and no dots, until the hold ends', () => {
    const messages = [...history, ask, reply([])];
    const { container, rerender } = render(messages, true);
    expect(foldState(container)).toBeNull();
    expect(container.querySelector('[data-testid="streaming-indicator"]')).toBeNull();
    expect(container.querySelector('[data-message-id="u1"] .text-shimmer, [data-message-id="u1"] [class*="shimmer"]')).not.toBeNull();
    expect(sentWords(container)).toContain('what now');

    rerender(
      <MessageActionsProvider actions={{}}>
        <MessageList messages={messages as MessageRecord[]} isLoading holding={false} />
      </MessageActionsProvider>,
    );
    expect(foldState(container)).toBe('live');
    expect(container.querySelector('[data-testid="streaming-indicator"]')).not.toBeNull();
  });

  it('says nothing stopped while the newest turn waits for its computer', () => {
    const lost = (id: string, second: number, extra: Msg = {}): Msg => ({
      ...reply([]), id, isStreaming: false, stopped: 'computer_lost', timestamp: at(second), completedAt: at(second + 1).getTime(), ...extra,
    });
    // An earlier turn its computer ended for good, then one that waits, with a
    // message that joined it.
    const messages = [
      { ...ask, id: 'u0', content: 'first' }, lost('a0', 10),
      ask, lost('a1', 31),
      { ...ask, id: 'u2', content: 'and this', steering: true },
    ];
    const list = (waits: boolean) => (
      <MessageActionsProvider actions={{}}>
        <MessageList messages={messages as MessageRecord[]} isLoading={false} holding={waits} awaitsComputer={waits} />
      </MessageActionsProvider>
    );
    const { container, rerender, getAllByText } = renderWithProviders(list(true));
    expect(getAllByText('chatView:chat.computerLostChip')).toHaveLength(1);
    // Faint and still: a wait may last hours.
    expect(container.querySelector('[data-message-id="u1"] .shimmer-sweep')).toBeNull();
    expect(sentWords(container)).toContain('what now');

    rerender(list(false));
    expect(getAllByText('chatView:chat.computerLostChip')).toHaveLength(2);
  });

  it('offers a message that was never sent again, whatever was queued behind it', () => {
    const onRetry = vi.fn();
    const unsent = { ...reply([]), isStreaming: false, stopped: 'not_sent', timestamp: at(31), completedAt: at(99).getTime() };
    const { container, getByRole } = renderWithProviders(
      <MessageActionsProvider actions={{ onRetry }}>
        <MessageList
          messages={[ask, unsent, { ...ask, id: 'u2', content: 'and this', steering: true }] as MessageRecord[]}
          isLoading={false} ranHere={new Set([0])}
        />
      </MessageActionsProvider>,
    );
    // It did no work, so nothing says how long it worked.
    expect(container.textContent).not.toMatch(/worked/i);
    fireEvent.click(getByRole('button', { name: 'chatView:chat.computerUnreachable.sendAgain' }));
    expect(onRetry).toHaveBeenCalledOnce();
  });

  it('draws the hold\'s line above the message it holds', () => {
    const { container } = renderWithProviders(
      <MessageActionsProvider actions={{}}>
        <MessageList messages={[...history, ask, reply([])] as MessageRecord[]} isLoading holding holdLine={<div data-testid="hold-line" />} />
      </MessageActionsProvider>,
    );
    const line = container.querySelector('[data-testid="hold-line"]')!;
    const sent = container.querySelector('[data-message-id="u1"]')!;
    expect(line.compareDocumentPosition(sent) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(container.querySelector('[data-message-id="u0"]')!.compareDocumentPosition(line) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it('draws the hold\'s line above a report that opens the turn', () => {
    const report: Msg = { ...ask, provenance: { kind: 'task_report', id: 't1' } };
    const { container } = renderWithProviders(
      <MessageActionsProvider actions={{}}>
        <MessageList messages={[...history, report, reply([])] as MessageRecord[]} isLoading holding holdLine={<div data-testid="hold-line" />} />
      </MessageActionsProvider>,
    );
    expect(container.querySelector('[data-testid="hold-line"]')).not.toBeNull();
  });
});

describe('turn fold — a compaction ahead of the turn\'s work', () => {
  const at = (s: number) => new Date(Date.UTC(2026, 10, 24, 0, 21, s));
  const compacted = { type: 'notification', content: 'Compacted from 214 messages', detail: 'summary', order: 0, context: true };
  const turn = (segments: Msg[], tools: Msg = {}): Msg[] => [
    { id: 'u0', role: 'user', content: 'ask', contentType: 'text', timestamp: at(0), isStreaming: false },
    {
      id: 'a0', role: 'assistant', content: '', contentType: 'text', timestamp: at(1), isStreaming: false,
      completedAt: at(40).getTime(), contentSegments: segments, reasoningProcesses: {}, toolCallProcesses: tools,
    },
  ];
  const divider = (container: HTMLElement) =>
    [...container.querySelectorAll('span')].filter((el) => el.textContent === 'Compacted from 214 messages');
  const follows = (a: Element, b: Element) => !!(a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING);

  it('sits above the turn\'s message, and stays when the turn folds', () => {
    const { container } = renderList(turn(
      [compacted, { type: 'tool_call', order: 1, toolCallId: 'tc-0' }, { type: 'text', content: 'answer', order: 2 }],
      { 'tc-0': { toolName: 'WebSearch', toolCall: { args: {} }, isInProgress: false, isComplete: true, isFailed: false } },
    ));
    expect(foldState(container)).toBe('collapsed');
    const shown = divider(container);
    expect(shown).toHaveLength(1);
    expect(follows(shown[0], container.querySelector('[data-message-id="u0"]')!)).toBe(true);
  });

  it('leaves a turn with nothing else to fold unfolded', () => {
    const { container } = renderList(turn([compacted, { type: 'text', content: 'answer', order: 1 }]));
    expect(foldState(container)).toBeNull();
    expect(divider(container)).toHaveLength(1);
  });

  it('sits above a report that opens the turn', () => {
    const [ask, answer] = turn([compacted, { type: 'text', content: 'answer', order: 1 }]);
    const { container } = renderList([{ ...ask, provenance: { kind: 'task_report', id: 't1' } }, answer]);
    expect(divider(container)).toHaveLength(1);
  });

  it('sits above the send a turn was admitted on, after one it refused on the same turn', () => {
    const [ask, answer] = turn([compacted, { type: 'text', content: 'answer', order: 1 }]);
    const { container } = renderList([
      { ...ask, id: 'u-refused', turnIndex: 0 },
      { ...answer, id: 'a-refused', turnIndex: 0, contentSegments: [{ type: 'text', content: 'refused', order: 0 }] },
      { ...ask, turnIndex: 0, timestamp: at(50) },
      { ...answer, turnIndex: 0, timestamp: at(51) },
    ]);
    const shown = divider(container);
    expect(shown).toHaveLength(1);
    expect(follows(shown[0], container.querySelector('[data-message-id="u0"]')!)).toBe(true);
    expect(follows(container.querySelector('[data-message-id="a-refused"]')!, shown[0])).toBe(true);
  });

  it('stays in the turn after a call the list hides', () => {
    const { container } = renderList(turn(
      [{ type: 'tool_call', order: 0, toolCallId: 'tc-0' }, { ...compacted, order: 1 }, { type: 'text', content: 'answer', order: 2 }],
      { 'tc-0': { toolName: 'TodoWrite', toolCall: { args: {} }, isInProgress: false, isComplete: true, isFailed: false } },
    ));
    // It folds with the turn's work, and opened, it shows below the message.
    expect(foldState(container)).toBe('collapsed');
    expect(divider(container)).toHaveLength(0);
    act(() => container.querySelector<HTMLButtonElement>('[data-turn-fold] button[aria-expanded]')!.click());
    const shown = divider(container);
    expect(shown).toHaveLength(1);
    expect(follows(container.querySelector('[data-message-id="u0"]')!, shown[0])).toBe(true);
  });

  it('stays in the turn, and folds with it, after the turn has worked', () => {
    const { container } = renderList(turn([
      { type: 'text', content: 'Looking', order: 0 },
      { ...compacted, order: 1 },
      { type: 'text', content: 'answer', order: 2 },
    ]));
    expect(foldState(container)).toBe('collapsed');
    expect(divider(container)).toHaveLength(0);
  });
});
