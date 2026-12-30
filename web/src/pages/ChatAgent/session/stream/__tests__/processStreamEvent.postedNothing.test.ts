/**
 * The server alone decides which turns of a bot's conversation draw nothing
 * (`posted_nothing`). A replay reads its verdict off each settled turn's
 * `user_message`; a turn that ends while the chat is open hears it on its
 * `run_end`. Either way the chat draws the same rows, so what shows the
 * moment a turn ends is what a reload shows.
 */
import { describe, expect, it, vi } from 'vitest';
import type { ChatMessage } from '@/types/chat';
import type { SSEEvent } from '../../types';
import { createStreamEventProcessor } from '../processStreamEvent';
import { conversationVoice } from '../../../components/messageList/conversationMessage';
import { planBotRows } from '../../../components/messageList/botTurnWork';
import { projectMessageContent } from '../../../components/messageList/contentProjection';
import { computeTurnTails, projectTurns } from '../../../components/messageList/turnProjection';
import type { MessageRecord } from '../../../components/messageList/types';

type Processor = Parameters<typeof createStreamEventProcessor>;
type Row = Record<string, unknown>;

const POSTED = { artifact: { type: 'conversation_message' }, content: 'status: sent\nto: this conversation' };
const at = new Date('2026-12-13T15:00:00Z');

const person = (turnIndex: number, extra: Row = {}): Row =>
  ({ id: `u${turnIndex}`, role: 'user', content: 'Check NVDA margins.', turnIndex, timestamp: at, ...extra });
const wakeRow = (turnIndex: number): Row => ({
  id: `wake-${turnIndex}`, role: 'notification', content: '', timestamp: at,
  wakeup: { source: 'wake', notices: [], turnIndex },
});
/** A reply that writes `prose`, having posted `posts` first when given. */
function reply(id: string, turnIndex: number, prose: string, extra: Row = {}, posts?: string): Row {
  return {
    id, role: 'assistant', content: prose, contentType: 'text', turnIndex, timestamp: at,
    contentSegments: [
      ...(posts ? [{ type: 'tool_call', toolCallId: `${id}-s`, order: 0 }] : []),
      { type: 'text', content: prose, order: 1 },
    ],
    reasoningProcesses: {},
    toolCallProcesses: posts
      ? { [`${id}-s`]: { toolName: 'send_message', toolCall: { id: `${id}-s`, name: 'send_message', args: { text: posts } }, toolCallResult: POSTED } }
      : {},
    ...extra,
  };
}
/** What a replay builds for a settled turn's reply: the server's verdict on it. */
const replayed = (row: Row, postedNothing: boolean): Row => ({ ...row, isHistory: true, isStreaming: false, postedNothing });

/** The ids of the rows a bot's chat that answers in messages draws, none of
 *  its turns running, as MessageList plans them. */
function rowsOf(messages: Row[]): string[] {
  const visible = projectTurns(messages as unknown as MessageRecord[]);
  const voice = conversationVoice(visible);
  const items = visible.map((_, index) => ({ kind: 'entry' as const, index }));
  const entries = items.map((_, item) => ({ item }));
  const plan = planBotRows(entries, items, visible, {
    unposted: voice.unposted,
    leftOut: voice.unposted,
    tails: computeTurnTails(visible),
    retains: (i) => projectMessageContent(visible[i].message, { root: null, conversation: true }, undefined, voice.workProse.has(visible[i].message)).hasRetained,
    draws: () => true,
  });
  return plan.rows.map(({ entry }) => visible[(items[entry.item] as { index: number }).index].message.id as string);
}

/** A live stream writing into `live`, over the chat's `messages`. */
function stream(messages: Row[], live: string) {
  let held = messages as unknown as ChatMessage[];
  const setMessages = (updater: (prev: ChatMessage[]) => ChatMessage[]) => {
    held = updater(held);
  };
  const rt = {
    setMessages,
    queueMessages: setMessages,
    flushMessages: vi.fn(),
    updateSubagentCard: vi.fn(),
    lastEventIdRef: { current: null },
    threadIdRef: { current: 'thread-1' },
    threadId: 'thread-1',
    setThreadId: vi.fn(),
    pendingAnalystBackfillRef: { current: new Map() },
    subagentHistory: { toolCalls: new Map() },
    setTokenUsage: vi.fn(),
    setNextSummary: vi.fn(),
    setComputerWait: vi.fn(),
    latestRunIdRef: { current: null },
    latestRunEpochRef: { current: 0 },
    nextSummaryOwedRef: { current: false },
    setMessageError: vi.fn(),
    setFallbackSuggestion: vi.fn(),
    t: (k: string) => k,
  };
  const deps = { clearModelStatus: () => {}, armReportBack: vi.fn(), refreshWorkspaces: vi.fn(), refreshClaudeCodePlan: vi.fn() };
  const refs = {
    contentOrderCounterRef: { current: 0 },
    currentReasoningIdRef: { current: null },
    currentToolCallIdRef: { current: null },
    subagentStateRefs: {},
    isReconnect: false,
  };
  const process = createStreamEventProcessor(
    rt as unknown as Processor[0],
    deps as unknown as Processor[1],
    live,
    refs as unknown as Processor[3],
    (event) => (event.agent as string) ?? null,
  );
  /** The run's end, saying what the server stamped. */
  const end = (outcome: string, postedNothing: boolean) => {
    process({ event: 'run_end', thread_id: 'thread-1', run_id: `run-${live}`, outcome, posted_nothing: postedNothing } as SSEEvent);
    return held as unknown as Row[];
  };
  return { end };
}

const before = [person(0), reply('a0', 0, 'Done.', {}, 'Margins are flat.')];

describe('a turn that ends in view draws what a reload of it draws', () => {
  it('stamps the server\'s verdict on every bubble of the run\'s turn, and only that turn', () => {
    const messages = [...before, wakeRow(1), reply('a1a', 1, 'Pulling it.'), reply('a1', 1, 'Nothing new.', { isStreaming: true })];
    const ended = stream(messages, 'a1').end('completed', true);
    const verdict = (id: string) => ended.find((m) => m.id === id)?.postedNothing;
    expect(verdict('a1')).toBe(true);
    expect(verdict('a1a')).toBe(true);
    expect(verdict('a0')).toBeUndefined();
  });

  it('draws nothing of a wake that posted nothing, and draws no more than before it', () => {
    const live = [...before, wakeRow(1), reply('a1', 1, 'Nothing new.', { isStreaming: true })];
    const ended = stream(live, 'a1').end('completed', true);
    const reload = [...before, wakeRow(1), replayed(reply('a1', 1, 'Nothing new.'), true)];
    expect(rowsOf(ended)).toEqual(rowsOf(reload));
    expect(rowsOf(ended)).toEqual(rowsOf(before));
  });

  it('draws a wake that changed the schedule quietly and posted nothing (case 1)', () => {
    const live = [...before, wakeRow(1), reply('a1', 1, 'Moved the check to 3pm.', { isStreaming: true })];
    const ended = stream(live, 'a1').end('completed', false);
    const reload = [...before, wakeRow(1), replayed(reply('a1', 1, 'Moved the check to 3pm.'), false)];
    expect(rowsOf(ended)).toEqual(rowsOf(reload));
    expect(rowsOf(ended)).toContain('a1');
  });

  it('draws a server turn that paused on a question and the answer\'s resume that posted nothing (case 2)', () => {
    const paused = stream([...before, wakeRow(1), reply('a1', 1, 'Which account should I use?', { isStreaming: true })], 'a1')
      .end('interrupted', false);
    // The person answered while watching; the resume is a turn of its own.
    const resumed = stream([...paused, reply('a2', 2, 'Used the ISA: margins are flat.', { resumesPause: true, isStreaming: true })], 'a2')
      .end('completed', false);
    const reload = [
      ...before,
      wakeRow(1),
      replayed(reply('a1', 1, 'Which account should I use?'), false),
      replayed(reply('a2', 2, 'Used the ISA: margins are flat.', { resumesPause: true }), false),
    ];
    expect(rowsOf(paused)).toContain('a1');
    expect(rowsOf(resumed)).toEqual(rowsOf(reload));
    expect(rowsOf(resumed)).toEqual(expect.arrayContaining(['a1', 'a2']));
  });

  it.each([['failed', 'error'], ['was stopped', 'cancelled']])('draws a server turn that %s (case 2)', (_, outcome) => {
    const live = [...before, wakeRow(1), reply('a1', 1, 'Pulling the filings.', { isStreaming: true })];
    const ended = stream(live, 'a1').end(outcome, false);
    expect(rowsOf(ended)).toEqual(rowsOf([...before, wakeRow(1), replayed(reply('a1', 1, 'Pulling the filings.'), false)]));
    expect(rowsOf(ended)).toContain('a1');
  });

  it('keeps a steer the turn never took in, and draws nothing of the turn (case 3)', () => {
    // Sent after the turn's last model round: still waiting when it ends,
    // so the server stamped the turn and the steer opens the next one.
    const steer = person(1, { id: 's1', content: 'Also check AMD.', steering: true });
    const live = [...before, wakeRow(1), steer, reply('a1', 1, 'Nothing new.', { isStreaming: true })];
    const ended = stream(live, 'a1').end('completed', true);
    const reload = [...before, wakeRow(1), replayed(reply('a1', 1, 'Nothing new.'), true), person(2, { id: 's1', content: 'Also check AMD.' })];
    expect(rowsOf(ended)).not.toContain('a1');
    expect(rowsOf(ended)).toEqual(rowsOf(reload));
  });
});
