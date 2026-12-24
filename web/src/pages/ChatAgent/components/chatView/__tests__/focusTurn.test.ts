// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { foldSteeringDelivery } from '../../../session/stream/steeringDelivery';
import { focusTurnStep, sentDuring, turnOpenerId } from '../focusTurn';

const user = (turn: number, extra: Record<string, unknown> = {}) => ({ id: `u${turn}`, role: 'user', turnIndex: turn, ...extra });
const reply = (turn: number) => ({ id: `a${turn}`, role: 'assistant', turnIndex: turn });

describe('turnOpenerId', () => {
  it('names the message that opens the turn, not a steer inside it', () => {
    const msgs = [user(3), reply(3), { id: 's3', role: 'user', turnIndex: 4, steering: true }, user(4), reply(4)];
    expect(turnOpenerId(msgs, 4)).toBe('u4');
  });

  it('falls back to the first bubble of a turn with no opener drawn (a wakeup row)', () => {
    const msgs = [user(1), reply(1), { id: 'n2', role: 'notification', turnIndex: 2 }, reply(2)];
    expect(turnOpenerId(msgs, 2)).toBe('a2');
  });
});

describe('sentDuring', () => {
  it('names a message by its key, and one with none by its place among the turn\u2019s that have none', () => {
    const opened = [user(1), user(2, { requestKey: 'k-0' })] as never[];
    let n = 0;
    // The entries of the server's `_sent_during` test, in the same order.
    const { messages } = foldSteeringDelivery(opened, [
      { content: '', report_source: { kind: 'task', task_id: 't', display_id: 'd', failed: false } },
      { content: 'skip Intel', request_key: 'k-1' },
      { content: 'from the Chief of Staff', sender: 'chief_of_staff' },
      { content: 'from another agent', origin: { type: 'agent', agent: 'flash' } },
      { content: '<system>A wakeup fired.</system>' },
      { content: '<system> is a tag', request_key: 'k-2' },
      { content: 'and this chart' },
    ] as never[], 2, () => `s${n++}`);
    const named = messages.map((m) => [m.content ?? '', sentDuring(messages, m.id)]);
    expect(Object.fromEntries(named)).toMatchObject({ 'skip Intel': 'k-1', '<system> is a tag': 'k-2', 'and this chart': '4' });
    // Neither the turn's own message, a report nor another turn's is one.
    expect(sentDuring(messages, 'u2')).toBeNull();
    expect(sentDuring([{ ...user(1), id: 's', steeringDelivered: true }, ...messages], messages.at(-1)!.id)).toBe('4');
  });
});

describe('focusTurnStep', () => {
  it('checks the run of a replayed reply even when the turn has no user bubble', () => {
    const msgs = [{ ...reply(1), replayRunId: 'new' }];
    expect(focusTurnStep(msgs, 1, 'idle', 'old')).toEqual({ kind: 'latest' });
    expect(focusTurnStep(msgs, 1, 'idle', 'new')).toEqual({ kind: 'reveal', id: 'a1' });
    expect(focusTurnStep([reply(1)], 1, 'idle', 'live')).toEqual({ kind: 'latest' });
    expect(focusTurnStep([user(1), reply(1)], 1, 'idle', 'old')).toEqual({ kind: 'latest' });
    expect(focusTurnStep([user(1), reply(1)], 1, 'idle')).toEqual({ kind: 'reveal', id: 'u1' });
  });

  it('reveals a turn that is loaded', () => {
    expect(focusTurnStep([user(5), reply(5), user(6)], 5, 'idle')).toEqual({ kind: 'reveal', id: 'u5' });
  });

  it('pages back while the turn is older than the oldest loaded one', () => {
    const msgs = [user(40), reply(40), user(41)];
    expect(focusTurnStep(msgs, 7, 'idle')).toEqual({ kind: 'load' });
    expect(focusTurnStep(msgs, 7, 'loading')).toEqual({ kind: 'wait' });
    expect(focusTurnStep(msgs, 7, 'reloading')).toEqual({ kind: 'wait' });
    expect(focusTurnStep(msgs, 7, 'held')).toEqual({ kind: 'wait' });
  });

  it('gives up at the start of the thread, and names a page that failed apart from it', () => {
    const msgs = [user(40), reply(40)];
    expect(focusTurnStep(msgs, 7, 'end')).toEqual({ kind: 'missing' });
    expect(focusTurnStep(msgs, 7, 'failed')).toEqual({ kind: 'failed' });
  });

  it('calls a turn missing once the transcript reaches past it without it', () => {
    // A fork cut turn 4, or the index is past the newest turn.
    const msgs = [user(3), reply(3), user(5), reply(5)];
    expect(focusTurnStep(msgs, 4, 'idle')).toEqual({ kind: 'missing' });
    expect(focusTurnStep(msgs, 9, 'idle')).toEqual({ kind: 'missing' });
  });

  it('waits on a transcript still loading, and gives up on an empty thread', () => {
    expect(focusTurnStep([], 2, 'reloading')).toEqual({ kind: 'wait' });
    expect(focusTurnStep([], 2, 'end')).toEqual({ kind: 'missing' });
  });
});
