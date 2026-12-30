/**
 * A bot's turn as the list draws it: a turn's tail keeps its memo while
 * another turn streams, and what the list shuts with a turn's work can always
 * be opened from its foot.
 */
import React from 'react';
import { act } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import MessageList from '../../MessageList';
import { MessageActionsProvider } from '../MessageActionsContext';
import { TranscriptDisplayContext, DEFAULT_TRANSCRIPT_DISPLAY } from '@/lib/transcriptDisplay';
import { renderWithProviders } from '@/test/utils';
import type { MessageRecord } from '../types';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

// Every render of a turn's foot, by turn, and of a thread reply's tail: each
// draws whenever its bubble does.
const drawn = vi.hoisted(() => ({ feet: [] as (number | null)[], tails: 0 }));
vi.mock('../../bots/BotTurnFoot', async (importOriginal) => {
  const { BotTurnFoot } = await importOriginal<typeof import('../../bots/BotTurnFoot')>();
  return {
    BotTurnFoot: (props: React.ComponentProps<typeof BotTurnFoot>) => {
      drawn.feet.push(props.turnIndex);
      return <BotTurnFoot {...props} />;
    },
  };
});
vi.mock('../ThreadTurnTail', async (importOriginal) => {
  const { ThreadTurnTail } = await importOriginal<typeof import('../ThreadTurnTail')>();
  return {
    ThreadTurnTail: (props: React.ComponentProps<typeof ThreadTurnTail>) => {
      drawn.tails += 1;
      return <ThreadTurnTail {...props} />;
    },
  };
});

beforeEach(() => {
  drawn.feet = [];
  drawn.tails = 0;
});

const AT = new Date('2026-12-13T12:00:00Z');
const POSTED = { artifact: { type: 'conversation_message' }, content: 'status: sent' };

const person = (id: string, turnIndex: number, extra: Record<string, unknown> = {}) => ({
  id, role: 'user', content: 'Check NVDA margins.', contentType: 'text', turnIndex, timestamp: AT, ...extra,
}) as unknown as MessageRecord;

/** A reply that posted `posts` and wrote nothing else. */
function posting(id: string, turnIndex: number, posts: string[], extra: Record<string, unknown> = {}): MessageRecord {
  return {
    id, role: 'assistant', content: '', contentType: 'text', turnIndex, timestamp: AT, isStreaming: false,
    completedAt: AT.toISOString(),
    contentSegments: posts.map((_, i) => ({ type: 'tool_call', toolCallId: `${id}-s${i}`, order: i })),
    reasoningProcesses: {},
    toolCallProcesses: Object.fromEntries(posts.map((text, i) => [`${id}-s${i}`, {
      toolName: 'send_message', toolCall: { id: `${id}-s${i}`, name: 'send_message', args: { text } }, toolCallResult: POSTED,
    }])),
    ...extra,
  } as unknown as MessageRecord;
}

/** A reply still writing prose. */
const writing = (id: string, turnIndex: number, text: string) => ({
  id, role: 'assistant', content: text, contentType: 'text', turnIndex, timestamp: AT, isStreaming: true,
  contentSegments: [{ type: 'text', content: text, order: 0 }], reasoningProcesses: {}, toolCallProcesses: {},
}) as unknown as MessageRecord;

function list(messages: MessageRecord[], props: Partial<React.ComponentProps<typeof MessageList>> = {}, bot = true) {
  return (
    <MessageActionsProvider actions={{}}>
      <TranscriptDisplayContext value={bot ? { ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { sendsMessages: true, name: 'Kit' } } : DEFAULT_TRANSCRIPT_DISPLAY}>
        <MessageList messages={messages} {...props} />
      </TranscriptDisplayContext>
    </MessageActionsProvider>
  );
}

describe("a bot's turn tail across streamed frames", () => {
  it('draws a settled turn\'s tail once while the next turn streams', () => {
    const settled = [person('u0', 0), posting('a0', 0, ['Margins are flat.'])];
    const frame = (text: string) => [...settled, person('u1', 1), writing('a1', 1, text)];
    const view = renderWithProviders(list(frame('Pulling'), { isLoading: true }));
    const firstFeet = drawn.feet.filter((turn) => turn === 0).length;
    expect(firstFeet).toBeGreaterThan(0);

    for (const text of ['Pulling the', 'Pulling the filings', 'Pulling the filings now']) {
      view.rerender(list(frame(text), { isLoading: true }));
    }
    expect(drawn.feet.filter((turn) => turn === 0)).toHaveLength(firstFeet);
    expect(drawn.feet.filter((turn) => turn === 1).length).toBeGreaterThan(1);
  });

  it('draws a settled reply\'s tail once while the next turn streams in a thread', () => {
    const settled = [person('u0', 0), { ...writing('a0', 0, 'Margins are flat.'), isStreaming: false, completedAt: AT.toISOString() } as MessageRecord];
    const frame = (text: string) => [...settled, person('u1', 1), writing('a1', 1, text)];
    const view = renderWithProviders(list(frame('Pulling'), { isLoading: true }, false));
    const first = drawn.tails;
    view.rerender(list(frame('Pulling the'), { isLoading: true }, false));
    view.rerender(list(frame('Pulling the filings'), { isLoading: true }, false));
    // Only the streaming reply's tail draws again.
    expect(drawn.tails - first).toBe(2);
  });
});

describe('a report a bot\'s turn took in while it ran', () => {
  it('can be opened from the turn\'s foot when the turn has nothing else to fold', () => {
    const report = person('r0', 0, {
      content: '', steeringDelivered: true,
      provenance: { kind: 'task_report', description: 'Pull the filings', status: 'completed', failureReason: null, toolCallId: null },
    });
    const messages = [
      person('u0', 0),
      posting('a0', 0, ['On it.']),
      report,
      posting('a0b', 0, ['Margins are flat.'], { isSteering: true }),
    ];
    // Ran here, so it has a fold, with nothing in it to fold.
    const { container } = renderWithProviders(list(messages, { ranHere: new Set([0]) }));
    const tail = container.querySelector<HTMLElement>('[data-message-id="a0b"]')!;
    expect(tail.querySelector('button[aria-expanded="false"]')).not.toBeNull();
  });
});

describe('a bot\'s settled turn that only wrote prose', () => {
  it('draws the same foot reloaded as it did when it ran here', () => {
    const turn = () => [
      person('u0', 0),
      settledReply('a0', 0, 'Forty two.', [], { completedAt: new Date(AT.getTime() + 1700).toISOString() }),
    ];
    const foot = (props: Partial<React.ComponentProps<typeof MessageList>>) => {
      const { container, unmount } = renderWithProviders(list(turn(), props));
      const tail = container.querySelector<HTMLElement>('[data-message-id="a0"]')!;
      const drawnFoot = { text: tail.textContent, opensWork: tail.querySelector('button[aria-expanded]') !== null };
      unmount();
      return drawnFoot;
    };
    const ranHere = foot({ ranHere: new Set([0]) });
    // Nothing to open, so no "See the work"; the time stays.
    expect(ranHere.opensWork).toBe(false);
    expect(foot({})).toEqual(ranHere);
  });
});

/** A wake turn's opening row. */
const wake = (turnIndex: number) => ({
  id: `history-wakeup-wake-${turnIndex}`, role: 'notification', content: '', timestamp: AT,
  wakeup: { source: 'wake', notices: [], turnIndex },
}) as unknown as MessageRecord;

/** A settled reply that wrote `prose` and, before it, made `calls`. */
function settledReply(id: string, turnIndex: number, prose: string, calls: Record<string, unknown>[] = [], extra: Record<string, unknown> = {}): MessageRecord {
  return {
    id, role: 'assistant', content: prose, contentType: 'text', turnIndex, timestamp: AT, isStreaming: false,
    completedAt: AT.toISOString(),
    contentSegments: [
      ...calls.map((_, i) => ({ type: 'tool_call', toolCallId: `${id}-c${i}`, order: i })),
      ...(prose ? [{ type: 'text', content: prose, order: calls.length }] : []),
    ],
    reasoningProcesses: {},
    toolCallProcesses: Object.fromEntries(calls.map((call, i) => [`${id}-c${i}`, { ...call, toolCall: { id: `${id}-c${i}`, ...(call.toolCall as object) } }])),
    ...extra,
  } as unknown as MessageRecord;
}

const postCall = (text: string) => ({ toolName: 'send_message', toolCall: { name: 'send_message', args: { text } }, toolCallResult: POSTED });
const quietCall = {
  toolName: 'schedule_wakeup', toolCall: { name: 'schedule_wakeup', args: { quiet: 'Checked NVDA, nothing new.' } },
  toolCallResult: { content: 'Ended without a reply.', artifact: { quiet: true, changed: false } },
};

const opened = [person('u0', 0), posting('a0', 0, ['Watching NVDA for you.'])];
const shownText = (container: HTMLElement) => container.textContent ?? '';

describe('what a bot\'s chat draws of a turn the server started', () => {
  it('draws a message the turn posted before it went quiet', () => {
    const turn = [wake(1), settledReply('a1', 1, '', [postCall('NVDA crossed $140.'), quietCall])];
    const { container } = renderWithProviders(list([...opened, ...turn]));
    expect(shownText(container)).toContain('NVDA crossed $140.');
  });

  it('draws the person\'s steer and the prose that answered it', () => {
    const steer = person('s1', 1, { content: 'Also check AMD.', steeringDelivered: true });
    const turn = [wake(1), steer, settledReply('a1', 1, 'AMD is flat too.')];
    const { container } = renderWithProviders(list([...opened, ...turn]));
    expect(shownText(container)).toContain('Also check AMD.');
    expect(shownText(container)).toContain('AMD is flat too.');
  });

  // A turn that did not complete is never stamped: its run's end, or its
  // replay, says so.
  it('keeps a failed turn, so its failure and Retry stay', () => {
    const turn = [wake(1), settledReply('a1', 1, '', [], { error: true, structuredError: { message: 'The model is overloaded.' }, postedNothing: false })];
    const { container } = renderWithProviders(list([...opened, ...turn]));
    expect(container.querySelector('[data-message-id="a1"]')).not.toBeNull();
    expect(container.querySelector('[data-bot-failure="failed"]')).not.toBeNull();
  });

  it('keeps a stopped turn', () => {
    const turn = [wake(1), settledReply('a1', 1, 'Checking NVDA.', [], { stopped: true, postedNothing: false })];
    const { container } = renderWithProviders(list([...opened, ...turn]));
    expect(container.querySelector('[data-bot-failure="stopped"]')).not.toBeNull();
  });

  // The retry sends the thread's last message, whichever line it sits on.
  it('offers to send again only the last of two messages never sent', () => {
    const unsent = (turn: number) => [
      person(`u${turn}`, turn), settledReply(`a${turn}`, turn, '', [], { stopped: 'not_sent', postedNothing: false }),
    ];
    const { container } = renderWithProviders(
      <MessageActionsProvider actions={{ onRetry: vi.fn(), onRegenerate: vi.fn() }}>
        <TranscriptDisplayContext value={{ ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { sendsMessages: true, name: 'Kit' } }}>
          <MessageList messages={[...unsent(0), ...unsent(1)]} />
        </TranscriptDisplayContext>
      </MessageActionsProvider>,
    );
    const lines = [...container.querySelectorAll('[data-bot-failure="stopped"]')];
    expect(lines.map((line) => !!line.querySelector('.bot-turn-link'))).toEqual([false, true]);
  });
});

describe('a settled turn draws by what the server said of it, not by the bot\'s setting now', () => {
  const silent = (verdict: boolean | undefined) => [
    wake(1),
    settledReply('a1', 1, 'Nothing new; checking again at 3pm.', [], verdict === undefined ? {} : { postedNothing: verdict }),
  ];
  const oneAnswer = (messages: MessageRecord[]) => (
    <MessageActionsProvider actions={{}}>
      <TranscriptDisplayContext value={{ ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { sendsMessages: false, name: 'Kit' } }}>
        <MessageList messages={messages} />
      </TranscriptDisplayContext>
    </MessageActionsProvider>
  );

  it('draws nothing of a turn the server stamped, whatever the bot answers in now', () => {
    for (const view of [list([...opened, ...silent(true)]), oneAnswer([...opened, ...silent(true)])]) {
      const { container, unmount } = renderWithProviders(view);
      expect(shownText(container)).not.toContain('Nothing new');
      unmount();
    }
  });

  it('draws the prose of one the server did not stamp, whatever the bot answers in now', () => {
    for (const view of [list([...opened, ...silent(false)]), oneAnswer([...opened, ...silent(false)])]) {
      const { container, unmount } = renderWithProviders(view);
      expect(shownText(container)).toContain('Nothing new; checking again at 3pm.');
      unmount();
    }
  });
});

// The share page, and a bot's former conversation once the bot is gone, draw
// the same runs with no bot context. The stamp is the server's verdict on the
// turn, not a property of the view.
describe('a turn the server stamped, in a view with no bot context', () => {
  const reportBack = (turnIndex: number) => person(`r${turnIndex}`, turnIndex, {
    content: '',
    provenance: { kind: 'analyst_report', threadId: 'th-ws', workspaceId: 'ws-1', workspaceName: 'Semis', outcome: 'completed' },
  });
  const before = [person('u0', 0), posting('a0', 0, ['Watching NVDA for you.'], { postedNothing: false })];
  const stamped = [reportBack(1), settledReply('a1', 1, 'Nothing here the user needs.', [], { postedNothing: true })];
  const after = [wake(2), settledReply('a2', 2, 'NVDA is flat today.', [], { postedNothing: false })];
  const rowsOf = (container: HTMLElement) => [...container.querySelectorAll<HTMLElement>('[data-message-id]')]
    .map((row) => [row.dataset.messageId, row.textContent]);

  it('draws none of its prose', () => {
    const { container } = renderWithProviders(list([...before, ...stamped, ...after], {}, false));
    expect(shownText(container)).not.toContain('Nothing here the user needs.');
    expect(container.querySelector('[data-message-id="a1"]')).toBeNull();
  });

  it('draws the turns around it as it drew them before', () => {
    const { container } = renderWithProviders(list([...before, ...stamped, ...after], {}, false));
    const without = renderWithProviders(list([...before, ...after], {}, false));
    expect(rowsOf(container)).toEqual(rowsOf(without.container));
    // Its opener's row goes with it.
    expect(shownText(container)).toBe(shownText(without.container));
    expect(shownText(container)).toContain('Check NVDA margins.');
    expect(shownText(container)).toContain('Watching NVDA for you.');
    expect(shownText(container)).toContain('NVDA is flat today.');
  });

  it('keeps a stamped quiet check in the checks\' divider, which shows none of it', () => {
    const quiet = (stamp: Record<string, unknown>) => [wake(1), settledReply('a1', 1, 'Nothing new on NVDA.', [quietCall], stamp)];
    const stampedView = renderWithProviders(list([...before, ...quiet({ postedNothing: true })], {}, false));
    const plainView = renderWithProviders(list([...before, ...quiet({})], {}, false));
    expect(shownText(stampedView.container)).toBe(shownText(plainView.container));
    expect(shownText(stampedView.container)).not.toContain('Nothing new on NVDA.');
    expect(shownText(stampedView.container)).toContain('1 check');
  });
});

// Another agent's message reaches the reader however the bot answered it:
// a turn the server stamped as having posted nothing keeps the message's row,
// while its own prose stays work, as on any quiet turn.
describe('another agent\'s message on a turn that posted nothing', () => {
  const otto = (id: string, turnIndex: number, extra: Record<string, unknown> = {}) => person(id, turnIndex, {
    content: '',
    provenance: {
      kind: 'agent_message', threadId: 'th-otto', workspaceId: null, workspaceName: null, senderKind: 'home', senderName: null,
      messageId: `msg-${id}`, text: 'Got it, hi back to Zexi from Otto.', senderBot: { botId: 'b-otto', name: 'Otto', handle: 'otto' },
    },
    ...extra,
  });
  const quietProse = 'Nothing to tell Zexi here.';
  const caption = 'Otto sent a message';

  it('draws the received message\'s caption and none of the turn\'s prose', () => {
    const turn = [otto('m1', 1), settledReply('a1', 1, quietProse, [], { postedNothing: true })];
    const { container, getByRole } = renderWithProviders(list([...opened, ...turn]));
    expect(getByRole('button', { name: caption })).toBeInTheDocument();
    expect(shownText(container)).not.toContain(quietProse);
    expect(container.querySelector('[data-message-id="a1"]')).toBeNull();
    // No foot, so no way into its work, as for any quiet turn.
    expect(drawn.feet).not.toContain(1);
  });

  it('draws one taken in by a quiet wake turn, which draws nothing else', () => {
    const turn = [wake(1), settledReply('a1', 1, '', [], { postedNothing: true }), otto('m1', 1, { steeringDelivered: true }),
      settledReply('a1b', 1, quietProse, [], { isSteering: true, postedNothing: true })];
    const { container, getByRole } = renderWithProviders(list([...opened, ...turn]));
    expect(getByRole('button', { name: caption })).toBeInTheDocument();
    expect(shownText(container)).not.toContain(quietProse);
  });

  it('leaves a quiet wake turn with no message out entirely', () => {
    const turn = [wake(1), settledReply('a1', 1, quietProse, [], { postedNothing: true })];
    const { container } = renderWithProviders(list([...opened, ...turn]));
    const without = renderWithProviders(list(opened));
    expect(shownText(container)).toBe(shownText(without.container));
  });

  it('draws the caption in a view with no bot context too', () => {
    const before = [person('u0', 0), posting('a0', 0, ['Watching NVDA for you.'], { postedNothing: false })];
    const turn = [otto('m1', 1), settledReply('a1', 1, quietProse, [], { postedNothing: true })];
    const { container, getByRole } = renderWithProviders(list([...before, ...turn], {}, false));
    expect(getByRole('button', { name: caption })).toBeInTheDocument();
    expect(shownText(container)).not.toContain(quietProse);
  });
});

describe('a bot\'s turn held before it starts working', () => {
  it('shows the turn as live', () => {
    const held = { ...writing('a1', 1, ''), contentSegments: [] } as MessageRecord;
    const { container } = renderWithProviders(list([...opened, person('u1', 1), held], { isLoading: true, holding: true }));
    expect(container.querySelector('[data-message-id="a1"] [data-bot-live]')).not.toBeNull();
  });
});

describe('a bot\'s turn waiting on the reader', () => {
  it('still lists the work it did before it asked', () => {
    const asked = {
      id: 'a1', role: 'assistant', content: '', contentType: 'text', turnIndex: 1, timestamp: AT, isStreaming: false,
      contentSegments: [{ type: 'tool_call', toolCallId: 'q', order: 0 }],
      reasoningProcesses: {},
      toolCallProcesses: {
        q: { toolName: 'WebSearch', toolCall: { args: { query: 'nvda gross margin' } }, isInProgress: false, toolCallResult: { content: 'ok' } },
      },
    } as unknown as MessageRecord;
    const { container } = renderWithProviders(list([...opened, person('u1', 1), asked], { isLoading: false, waitingOnReader: true }));
    const head = container.querySelector<HTMLButtonElement>('[data-message-id="a1"] .bot-live-head');
    expect(head).not.toBeNull();
    try {
      act(() => head!.click());
      expect(container.querySelector('.bot-live-work')?.textContent).toContain('nvda gross margin');
    } finally {
      window.localStorage.clear();
    }
  });
});
