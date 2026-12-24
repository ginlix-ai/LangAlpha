/**
 * A bot that answers in messages speaks through send_message: each untargeted
 * call is one of its messages, drawn from its arguments as they stream and
 * kept from the call afterwards, and a reply that posted any folds all its
 * own prose into the work, the text it ends on included, whatever its length:
 * the person reads a bot's messages, never its prose.
 */
import { describe, expect, it } from 'vitest';
import { blockVisible, holdsAnswerText, projectMessageContent, replyStartKey } from '../contentProjection';
import { conversationVoice, postedTurns, replyPosts } from '../conversationMessage';
import { computeTurnTails, projectTurns } from '../turnProjection';
import { planBotRows } from '../botTurnWork';
import { newRowCount } from '../../chatView/useChatScroll';
import { replyText } from '../messageText';
import { addToolCallChunk, feedCallDraft, landCallDraft, withoutPending } from '../../../session/stream/toolCallChunks';
import type { MessageRecord } from '../types';
import type { CallDraft, MessageDraft } from '@/types/chat';

const POSTED = { artifact: { type: 'conversation_message' }, content: 'status: sent\nto: this conversation' };

function send(id: string, args: Record<string, unknown>, result?: Record<string, unknown>) {
  return {
    toolName: 'send_message',
    toolCall: { id, name: 'send_message', args },
    ...(result ? { toolCallResult: result } : {}),
  };
}

function bash(id: string) {
  return {
    toolName: 'Bash',
    toolCall: { id, name: 'Bash', args: { command: 'ls', description: 'List' } },
    toolCallResult: { content: 'ok' },
  };
}

/** A settled reply: a message, some work, a message, then the final answer. */
function twoMessages(extra: Record<string, unknown> = {}): MessageRecord {
  return {
    id: 'a1',
    role: 'assistant',
    content: 'Sent.',
    contentType: 'text',
    contentSegments: [
      { type: 'tool_call', toolCallId: 's1', order: 0 },
      { type: 'tool_call', toolCallId: 'b1', order: 1 },
      { type: 'tool_call', toolCallId: 's2', order: 2 },
      { type: 'text', content: 'Sent.', order: 3 },
    ],
    reasoningProcesses: {},
    toolCallProcesses: {
      s1: send('s1', { text: 'On it.' }, POSTED),
      b1: bash('b1'),
      s2: send('s2', { text: 'Done: margins are flat.' }, POSTED),
    },
    ...extra,
  } as unknown as MessageRecord;
}

describe('a reply that posted messages', () => {
  it('draws each as a message, in order, with the work between them', () => {
    const projection = projectMessageContent(twoMessages(), { root: null, conversation: true });
    const kinds = projection.blocks.map((b) => b.type);
    const said = projection.blocks.filter((b) => b.type === 'conversation_message');

    expect(said.map((b) => (b as { text: string }).text)).toEqual(['On it.', 'Done: margins are flat.']);
    expect(kinds.indexOf('conversation_message')).toBeLessThan(kinds.indexOf('activity'));
    expect(kinds.lastIndexOf('conversation_message')).toBeGreaterThan(kinds.indexOf('activity'));
    for (const block of said) expect(projection.roles.get(block.key)).toBe('retain');
  });

  it('folds the final answer with the work, so a closed turn shows only the messages', () => {
    const projection = projectMessageContent(twoMessages(), { root: null, conversation: true });
    const text = projection.blocks.find((b) => b.type === 'text')!;

    expect(projection.roles.get(text.key)).toBe('process');
    expect(blockVisible(projection, text, 'collapsed', true)).toBe(false);
    for (const block of projection.blocks.filter((b) => b.type === 'conversation_message')) {
      expect(blockVisible(projection, block, 'collapsed', true)).toBe(true);
    }
  });

  it('draws the same way where the thread is no bot conversation, as a fork of one', () => {
    const projection = projectMessageContent(twoMessages({ id: 'a2' }), { root: null });
    expect(projection.blocks.filter((b) => b.type === 'conversation_message')).toHaveLength(2);
  });

  it('copies, and names files from, the messages rather than the fallback', () => {
    expect(replyText(twoMessages())).toBe('On it.\n\nDone: margins are flat.');
    expect(replyPosts(twoMessages()).said).toEqual(['On it.', 'Done: margins are flat.']);
  });
});

/** Rex's recorded turn: a plan, a message that it is starting, a command and
 *  a read, then its answer written as prose rather than sent, and the plan
 *  ticked last. */
const CLOSING_ANSWER = 'NVDA\'s 3pp guided step-down, paired with supply commitments jumping $279B to $390B '
  + '"primarily" for memory, says the squeeze is input cost rather than price, which lands on AMD on the same '
  + 'timeline.\n\nWith gross profit ~20pp thinner on every revenue dollar, the same memory cost inflation takes a '
  + 'proportionally larger bite out of AMD, so its 55% guide looks the more likely of the two to be walked back.';

function plan(id: string) {
  return { toolName: 'UpdatePlan', toolCall: { id, name: 'UpdatePlan', args: { steps: [] } }, toolCallResult: { content: 'ok' } };
}

function closesInProse(id: string, closing: string, extra: Record<string, unknown> = {}): MessageRecord {
  return {
    id,
    role: 'assistant',
    content: closing,
    contentType: 'text',
    contentSegments: [
      { type: 'tool_call', toolCallId: 'p1', order: 0 },
      { type: 'tool_call', toolCallId: 's1', order: 1 },
      { type: 'tool_call', toolCallId: 'b1', order: 2 },
      { type: 'text', content: closing, order: 3 },
      { type: 'tool_call', toolCallId: 'p2', order: 4 },
    ],
    reasoningProcesses: {},
    toolCallProcesses: {
      p1: plan('p1'),
      s1: send('s1', { text: 'Starting, checking the clock and re-reading margins.md.' }, POSTED),
      b1: bash('b1'),
      p2: plan('p2'),
    },
    ...extra,
  } as unknown as MessageRecord;
}

describe('the prose a reply that posted ends on', () => {
  const closingOf = (message: MessageRecord) => {
    const projection = projectMessageContent(message, { root: null, conversation: true });
    return { projection, text: projection.blocks.find((b) => b.type === 'text')! };
  };

  it.each([
    ['a long answer', CLOSING_ANSWER],
    ['a sign-off', 'Sent.'],
  ])('stays with the work, %s as much as any', (_, closing) => {
    const { projection, text } = closingOf(closesInProse(`c-${closing.length}`, closing));

    expect(projection.roles.get(text.key)).toBe('process');
    expect(projection.lastTextKey).toBeUndefined();
    expect(blockVisible(projection, text, 'collapsed', true)).toBe(false);
    expect(holdsAnswerText(projection, true)).toBe(false);
    expect(replyStartKey(projection, 'collapsed', true)).toBeUndefined();
  });

  it('is read in full under "See the work"', () => {
    const { projection, text } = closingOf(closesInProse('c-open', CLOSING_ANSWER));
    expect(blockVisible(projection, text, 'expanded', true)).toBe(true);
    expect((text as { segment: { content: string } }).segment.content).toBe(CLOSING_ANSWER);
  });

  it('never shows while the reply streams, so nothing lands when it ends', () => {
    const live = closingOf(closesInProse('c-live', CLOSING_ANSWER, { isStreaming: true }));
    const settled = closingOf(closesInProse('c-live', CLOSING_ANSWER));

    expect(blockVisible(live.projection, live.text, 'quiet', true)).toBe(false);
    expect(live.projection.roles.get(live.text.key)).toBe(settled.projection.roles.get(settled.text.key));
    expect(live.projection.lastTextKey).toBe(settled.projection.lastTextKey);
  });

  it('goes with the work from the moment a message is being written', () => {
    const message = {
      id: 'c-draft',
      role: 'assistant',
      content: '',
      contentType: 'text',
      isStreaming: true,
      contentSegments: [{ type: 'text', content: CLOSING_ANSWER, order: 0 }],
      reasoningProcesses: {},
      toolCallProcesses: {},
      callDrafts: { d1: { tool: 'send_message', text: 'Starting.', target: null, scan: { string: null, values: {} } } },
    } as unknown as MessageRecord;
    const { projection, text } = closingOf(message);

    expect(projection.blocks.some((b) => b.type === 'conversation_message')).toBe(true);
    expect(blockVisible(projection, text, 'quiet', true)).toBe(false);
  });

  it('is left out of what copy, the minimap and the file deck read', () => {
    expect(replyText(closesInProse('c-copy', CLOSING_ANSWER))).toBe('Starting, checking the clock and re-reading margins.md.');
    expect(replyText(closesInProse('c-copy-live', CLOSING_ANSWER, { isStreaming: true })))
      .toBe('Starting, checking the clock and re-reading margins.md.');
  });
});

describe('a reply that posted none', () => {
  it('keeps its final answer as the reply', () => {
    const message = {
      id: 'a3',
      role: 'assistant',
      content: 'Margins are flat.',
      contentType: 'text',
      contentSegments: [
        { type: 'tool_call', toolCallId: 'b1', order: 0 },
        { type: 'text', content: 'Margins are flat.', order: 1 },
      ],
      reasoningProcesses: {},
      toolCallProcesses: { b1: bash('b1') },
    } as unknown as MessageRecord;
    const projection = projectMessageContent(message, { root: null, conversation: true });
    const text = projection.blocks.find((b) => b.type === 'text')!;

    expect(projection.roles.get(text.key)).toBe('text');
    expect(projection.lastTextKey).toBe(text.key);
    expect(replyText(message)).toBe('Margins are flat.');
  });

  /** A narration line, some work, then the answer, none of it sent. */
  function unsent(id: string, extra: Record<string, unknown> = {}): MessageRecord {
    return {
      id,
      role: 'assistant',
      content: CLOSING_ANSWER,
      contentType: 'text',
      contentSegments: [
        { type: 'text', content: 'Pulling the numbers.', order: 0 },
        { type: 'tool_call', toolCallId: 'b1', order: 1 },
        { type: 'text', content: CLOSING_ANSWER, order: 2 },
      ],
      reasoningProcesses: {},
      toolCallProcesses: { b1: bash('b1') },
      ...extra,
    } as unknown as MessageRecord;
  }
  const shown = (message: MessageRecord, fold: 'quiet' | 'collapsed', conversation = true) => {
    const projection = projectMessageContent(message, { root: null, conversation });
    return projection.blocks.filter((b) => b.type === 'text').map((b) => ({
      role: projection.roles.get(b.key),
      shown: blockVisible(projection, b, fold, true),
    }));
  };

  it('shows each text while nothing follows it as it streams, and the answer once settled', () => {
    // Live: the narration went once work followed it; the answer, followed by
    // nothing yet, shows as it is written.
    expect(shown(unsent('n-live', { isStreaming: true }), 'quiet')).toEqual([
      { role: 'text', shown: false },
      { role: 'text', shown: true },
    ]);
    // Settled and shut: the text it ends on stands as its reply.
    expect(shown(unsent('n-done'), 'collapsed')).toEqual([
      { role: 'text', shown: false },
      { role: 'text', shown: true },
    ]);
    expect(replyText(unsent('n-done'))).toBe(`Pulling the numbers.${CLOSING_ANSWER}`);
  });

  it('reads the same where no message is sent: a bot set to one answer, a thread, the Chief of Staff', () => {
    expect(shown(unsent('n-one', { isStreaming: true }), 'quiet', false))
      .toEqual(shown(unsent('n-two', { isStreaming: true }), 'quiet', true));
    expect(shown(unsent('n-one'), 'collapsed', false)).toEqual(shown(unsent('n-two'), 'collapsed', true));
  });
});

describe('which calls are messages', () => {
  /** How a reply holding only `proc` reads it, and whether a bot's
   *  conversation, and a thread, draw it as a message. */
  const readOf = (proc: Record<string, unknown>, id = 'x') => {
    const message = {
      id: `m-${id}`, role: 'assistant', content: '', contentType: 'text',
      contentSegments: [{ type: 'tool_call', toolCallId: id, order: 0 }], reasoningProcesses: {}, toolCallProcesses: { [id]: proc },
    } as unknown as MessageRecord;
    const drawn = (conversation: boolean) => projectMessageContent(message, { root: null, conversation })
      .blocks.some((b) => b.type === 'conversation_message');
    return { state: replyPosts(message).sends[0]?.state ?? null, inBot: drawn(true), inThread: drawn(false) };
  };

  it('a posted one, wherever it is drawn', () => {
    expect(readOf(send('x', { text: 'Hi' }, POSTED))).toEqual({ state: 'confirmed', inBot: true, inThread: true });
  });

  it('an untargeted one still running only in a bot conversation', () => {
    expect(readOf({ ...send('y', { text: 'Hi' }), isInProgress: true }, 'y')).toEqual({ state: 'provisional', inBot: true, inThread: false });
  });

  it('never one whose call settled with no answer: a stop or a failure cut it off', () => {
    // A stop closes the call's row; a replay never opens it.
    const none = { state: null, inBot: false, inThread: false };
    expect(readOf({ ...send('y2', { text: 'Hi' }), isInProgress: false, isComplete: true }, 'y2')).toEqual(none);
    expect(readOf(send('y3', { text: 'Hi' }), 'y3')).toEqual(none);
  });

  it('never one sent to a chat app, or one the server refused', () => {
    const none = { state: null, inBot: false, inThread: false };
    expect(readOf(send('z1', { text: 'Hi', target: 'discord' }), 'z1')).toEqual(none);
    const refused = { content: 'status: failed\ncode: invalid_request' };
    expect(readOf(send('z2', { text: 'Hi' }, refused), 'z2')).toEqual(none);
    expect(readOf(send('z3', { text: '  ' }, POSTED), 'z3')).toEqual(none);
  });
});

describe('a message being written', () => {
  const ARGS = JSON.stringify({ text: 'Pulling the "10-Q" now…' });

  function stream(deltas: string[]) {
    let pending = {};
    let drafts: Record<string, CallDraft> = {};
    deltas.forEach((args, i) => {
      const chunk = { index: 0, name: i === 0 ? 'send_message' : null, args, id: 'call-9' };
      pending = addToolCallChunk(pending, chunk, 1);
      drafts = feedCallDraft(drafts, pending, chunk);
    });
    return { pending, drafts: drafts as Record<string, MessageDraft> };
  }

  it('reads the text as it arrives, decoded', () => {
    const half = stream([ARGS.slice(0, 15)]);
    expect('Pulling the "10-Q" now…'.startsWith(half.drafts['call-9'].text ?? '')).toBe(true);
    const whole = stream([ARGS.slice(0, 15), ARGS.slice(15)]);
    expect(whole.drafts['call-9'].text).toBe('Pulling the "10-Q" now…');
    expect(whole.drafts['call-9'].target).toBeNull();
  });

  it('draws as a message in a bot conversation, keyed as its call will be', () => {
    const { pending, drafts } = stream([ARGS]);
    const message = {
      id: 'a4',
      role: 'assistant',
      content: '',
      contentType: 'text',
      isStreaming: true,
      contentSegments: [],
      reasoningProcesses: {},
      toolCallProcesses: {},
      pendingToolCallChunks: pending,
      callDrafts: drafts,
    } as unknown as MessageRecord;

    const live = projectMessageContent(message, { root: null, conversation: true });
    const block = live.blocks.find((b) => b.type === 'conversation_message');
    expect(block).toMatchObject({ key: 'said-call-9', writing: true });
    // Not also as a preparing row.
    expect(live.blocks.some((b) => b.type === 'activity')).toBe(false);

    const elsewhere = projectMessageContent({ ...message, id: 'a5' } as MessageRecord, { root: null });
    expect(elsewhere.blocks.some((b) => b.type === 'conversation_message')).toBe(false);
  });

  it('is dropped once its call lands, or its model call ends with it unlanded', () => {
    const { pending, drafts } = stream([ARGS]);
    expect(landCallDraft(drafts, {}, { id: 'call-9', name: 'send_message' }, false)).toEqual({});
    expect(withoutPending({ pendingToolCallChunks: pending, callDrafts: drafts }).callDrafts).toEqual({});
  });

  it('shares the one draft map with a widget being drawn, each read by its tool', () => {
    let pending = {};
    let drafts: Record<string, CallDraft> = {};
    const chunks = [
      { index: 0, name: 'ShowWidget', args: '{"title": "Q3", "html": "<p>', id: 'call-w' },
      { index: 1, name: 'send_message', args: '{"text": "Drawing it', id: 'call-m' },
      { index: 0, name: null, args: 'hi</p>"}', id: 'call-w' },
    ];
    for (const chunk of chunks) {
      pending = addToolCallChunk(pending, chunk, 1);
      drafts = feedCallDraft(drafts, pending, chunk);
    }
    expect(drafts['call-w']).toMatchObject({ tool: 'ShowWidget', html: '<p>hi</p>', title: 'Q3' });
    expect(drafts['call-m']).toMatchObject({ tool: 'send_message', text: 'Drawing it', target: null });
    // The widget's call lands and keeps drawing; the message's is still pending.
    const landed = landCallDraft(drafts, { 1: (pending as Record<string, never>)[1] }, { id: 'call-w', name: 'ShowWidget', args: { html: '<p>hi</p>', title: 'Q3' } }, false);
    expect(landed['call-w']).toEqual({ tool: 'ShowWidget', html: '<p>hi</p>', title: 'Q3', argsLength: 9 });
    expect(landed['call-m']).toBe(drafts['call-m']);
  });
});

describe('who a reply speaks to (conversationVoice)', () => {
  const NOTHING_NEW = 'Nothing new, that was just my wait timer closing out.';

  function person(turnIndex: number, extra: Record<string, unknown> = {}): MessageRecord {
    return { id: `u${turnIndex}`, role: 'user', content: 'Check NVDA margins.', turnIndex, ...extra } as unknown as MessageRecord;
  }
  function wakeRow(turnIndex: number): MessageRecord {
    return {
      id: `history-wakeup-wake-${turnIndex}`, role: 'notification', content: '',
      wakeup: { source: 'wake', notices: [], turnIndex },
    } as unknown as MessageRecord;
  }
  function taskReport(turnIndex: number): MessageRecord {
    return person(turnIndex, {
      id: `r${turnIndex}`, content: '',
      provenance: { kind: 'task_report', taskId: 't1', displayId: 'Task-1', description: null, failed: false },
    });
  }
  /** A reply that only writes prose, or posts first when `posts`. */
  function reply(id: string, turnIndex: number, prose: string, extra: Record<string, unknown> = {}, posts?: string): MessageRecord {
    return {
      id, role: 'assistant', content: prose, contentType: 'text', turnIndex,
      contentSegments: [
        ...(posts ? [{ type: 'tool_call', toolCallId: `${id}-s`, order: 0 }] : []),
        { type: 'tool_call', toolCallId: `${id}-b`, order: 1 },
        { type: 'text', content: prose, order: 2 },
      ],
      reasoningProcesses: {},
      toolCallProcesses: {
        [`${id}-b`]: bash(`${id}-b`),
        ...(posts ? { [`${id}-s`]: send(`${id}-s`, { text: posts }, POSTED) } : {}),
      },
      ...extra,
    } as unknown as MessageRecord;
  }
  const voiceOf = (messages: MessageRecord[]) => conversationVoice(projectTurns(messages));
  /** How the reply's texts draw with the list's reading of it. */
  const drawn = (message: MessageRecord, messages: MessageRecord[], fold: 'quiet' | 'collapsed') => {
    const work = voiceOf(messages).workProse.has(message);
    const projection = projectMessageContent(message, { root: null, conversation: true }, undefined, work);
    return {
      roles: projection.blocks.filter((b) => b.type === 'text').map((b) => projection.roles.get(b.key)),
      shown: projection.blocks.filter((b) => b.type === 'text' && blockVisible(projection, b, fold, true)).length,
      lastTextKey: projection.lastTextKey,
      copy: replyText(message, voiceOf(messages).said),
    };
  };

  it.each([
    ['a wake', (t: number) => [wakeRow(t)]],
    ['a finished task\'s report', (t: number) => [taskReport(t)]],
    ['a restart\'s resume, which opens with nothing', () => []],
  ])('draws no bubble for %s that posted nothing, live or settled, and copies nothing', (_, opener) => {
    const before = [person(0), reply('a0', 0, 'Done.', {}, 'Margins are flat.')];
    const live = reply('a1', 1, NOTHING_NEW, { isStreaming: true });
    const settled = reply('a1', 1, NOTHING_NEW);
    const liveList = [...before, ...opener(1), live];
    const settledList = [...before, ...opener(1), settled];

    expect(voiceOf(liveList).workProse.has(live)).toBe(true);
    expect(voiceOf(settledList).silentTurns.has(1)).toBe(true);
    const liveDrawn = drawn(live, liveList, 'quiet');
    const settledDrawn = drawn(settled, settledList, 'collapsed');
    expect(liveDrawn).toEqual({ roles: ['process'], shown: 0, lastTextKey: undefined, copy: '' });
    expect(settledDrawn).toEqual(liveDrawn);
    // Still there under "See the work".
    const projection = projectMessageContent(settled, { root: null, conversation: true }, undefined, true);
    const text = projection.blocks.find((b) => b.type === 'text')!;
    expect(blockVisible(projection, text, 'expanded', true)).toBe(true);
  });

  it('draws a server-posted turn that posted as its message alone', () => {
    const posting = reply('a1', 1, NOTHING_NEW, {}, 'Both back: 74.8%.');
    const voice = voiceOf([person(0), reply('a0', 0, 'On it.'), taskReport(1), posting]);
    expect(voice.workProse.has(posting)).toBe(true);
    expect(voice.silentTurns.has(1)).toBe(false);
    expect(replyText(posting, voice.said)).toBe('Both back: 74.8%.');
  });

  it('keeps a resume after an approval with the turn it carries on, which posted', () => {
    const handedOff = 'Handed off to the Smoke test workspace\'s analyst. I\'ll send the number as soon as it lands.';
    const opener = reply('a0', 0, 'Handing this off.', {}, 'On it, handing this to your analyst.');
    const resume = reply('a1', 1, handedOff, { resumesPause: true });
    const messages = [person(0), opener, resume];

    expect(voiceOf(messages).workProse.has(resume)).toBe(true);
    expect(voiceOf(messages).silentTurns.has(1)).toBe(true);
    expect(drawn(resume, messages, 'collapsed')).toEqual({ roles: ['process'], shown: 0, lastTextKey: undefined, copy: '' });
    // Live, from its first frame.
    const live = reply('a1', 1, handedOff, { resumesPause: true, isStreaming: true });
    expect(drawn(live, [person(0), opener, live], 'quiet').shown).toBe(0);
  });

  it('keeps the fallback for a resume whose turn posted nothing, as for the turn itself', () => {
    const opener = reply('a0', 0, 'Which quarter do you mean?');
    const resume = reply('a1', 1, 'Q3 margins were flat.', { resumesPause: true });
    const messages = [person(0), opener, resume];

    expect(voiceOf(messages).workProse.size).toBe(0);
    expect(drawn(resume, messages, 'collapsed')).toMatchObject({ roles: ['text'], shown: 1, copy: 'Q3 margins were flat.' });
  });

  it('keeps the fallback for a person\'s turn that posted nothing, live and settled', () => {
    const live = reply('a0', 0, 'Margins are flat.', { isStreaming: true });
    const settled = reply('a0', 0, 'Margins are flat.');
    expect(voiceOf([person(0), live]).workProse.size).toBe(0);
    expect(drawn(live, [person(0), live], 'quiet')).toMatchObject({ roles: ['text'], shown: 1 });
    expect(drawn(settled, [person(0), settled], 'collapsed')).toMatchObject({ roles: ['text'], shown: 1, copy: 'Margins are flat.' });
  });

  it('keeps the prose of a server turn that stopped on a question to the person, once its end says so', () => {
    const asking = reply('a1', 1, 'Which account should I use?', { isStreaming: true });
    const before = [person(0), reply('a0', 0, 'Done.', {}, 'Margins are flat.'), wakeRow(1)];
    expect(voiceOf([...before, asking]).unposted.has(1)).toBe(true);
    // A pause is never stamped: its run_end, and its replay, say so.
    const paused = reply('a1', 1, 'Which account should I use?', { postedNothing: false });
    const voice = voiceOf([...before, paused]);
    expect(voice.unposted.has(1)).toBe(false);
    expect(voice.workProse.has(paused)).toBe(false);
  });

  it('takes an ended turn\'s verdict over a steer still waiting in it', () => {
    const steer = person(1, { id: 's1', content: 'Also check AMD.', steering: true });
    const before = [person(0), reply('a0', 0, 'Done.', {}, 'Margins are flat.'), wakeRow(1), steer];
    expect(voiceOf([...before, reply('a1', 1, NOTHING_NEW, { isStreaming: true })]).unposted.has(1)).toBe(false);
    expect(voiceOf([...before, reply('a1', 1, NOTHING_NEW, { postedNothing: true })]).unposted.has(1)).toBe(true);
  });

  it('reads "posted" over every reply of a turn, so a steer\'s continuation keeps it', () => {
    const first = reply('a0', 0, 'Pulling it.', {}, 'On it.');
    const continued = reply('a0b', 0, 'Margins are flat.', { isSteering: true });
    const voice = voiceOf([person(0), first, continued]);
    expect(voice.workProse.has(continued)).toBe(true);
    expect(voice.silentTurns.size).toBe(0);
  });
});

describe('planBotRows: a turn the server posted that posted nothing', () => {
    const at = new Date('2026-12-13T15:00:00Z');
  const person = { id: 'u0', role: 'user', content: 'Check NVDA.', turnIndex: 0, timestamp: at };
  const result = {
    id: 'a0', role: 'assistant', content: '', turnIndex: 0, timestamp: at,
    contentSegments: [{ type: 'tool_call', toolCallId: 's0', order: 0 }],
    reasoningProcesses: {},
    toolCallProcesses: { s0: { toolName: 'send_message', toolCall: { id: 's0', name: 'send_message', args: { text: 'Margin 74.8%.' } }, toolCallResult: POSTED } },
  };
  const notice = {
    id: 'r1', role: 'user', content: '', turnIndex: 1, timestamp: at,
    provenance: { kind: 'command_report', tool: 'Bash', description: 'Sleep', status: 'completed', failureReason: null, toolCallId: null },
  };
  const prose = (extra: Record<string, unknown> = {}) => ({
    id: 'a1', role: 'assistant', content: 'Nothing new.', turnIndex: 1, timestamp: at,
    contentSegments: [{ type: 'text', content: 'Nothing new.', order: 0 }], reasoningProcesses: {}, toolCallProcesses: {}, ...extra,
  });
  const widget = {
    id: 'a1', role: 'assistant', content: '', turnIndex: 1, timestamp: at,
    contentSegments: [{ type: 'html_widget', widgetId: 'w1', html: '<p>x</p>', title: 'Q3', order: 0 }, { type: 'text', content: 'Drew it.', order: 1 }],
    reasoningProcesses: {},
    toolCallProcesses: {},
  };

  /** A bot's chat's plan for `messages` with the turns in `running` still
   *  running, as MessageList makes it. */
  function planOf(messages: Record<string, unknown>[], running: number[] = []) {
    const visible = projectTurns(messages as unknown as MessageRecord[]);
    const voice = conversationVoice(visible);
    const items = visible.map((_, index) => ({ kind: 'entry' as const, index }));
    const entries = items.map((_, item) => ({ item }));
    const plan = planBotRows(entries, items, visible, {
      unposted: voice.unposted,
      leftOut: new Set([...voice.unposted].filter((turn) => !running.includes(turn))),
      tails: computeTurnTails(visible),
      retains: (i) => projectMessageContent(visible[i].message, { root: null, conversation: true }, undefined, voice.workProse.has(visible[i].message)).hasRetained,
      draws: () => true,
    });
    return { ids: plan.rows.map(({ entry }) => visible[(items[entry.item] as { index: number }).index].message.id as string), counted: plan.counted };
  }

  /** The ids of the rows a bot's chat draws for `messages`. */
  const rowsOf = (messages: Record<string, unknown>[], running: number[] = []): string[] => planOf(messages, running).ids;

  /** The messages the jump pill counts in a bot's chat, as MessageList says them. */
  const countedOf = (messages: Record<string, unknown>[], running: number[] = []): ReadonlySet<string> => planOf(messages, running).counted;

  it('plans no rows once settled: not its notice, not its reply', () => {
    expect(rowsOf([person, result, notice, prose()])).toEqual(['u0', 'a0']);
  });

  it('plans its reply alone while it runs, for the live bubble, and the same rows as before it once it ends', () => {
    const before = rowsOf([person, result]);
    expect(rowsOf([person, result, notice, prose({ isStreaming: true })], [1])).toEqual([...before, 'a1']);
    expect(rowsOf([person, result, notice, prose()])).toEqual(before);
  });

  it('plans only the widget of one that drew one', () => {
    expect(rowsOf([person, result, notice, widget])).toEqual(['u0', 'a0', 'a1']);
  });

  it('plans every row of one that posted', () => {
    const posted = { ...result, id: 'a1', turnIndex: 1 };
    expect(rowsOf([person, result, notice, posted])).toEqual(['u0', 'a0', 'r1', 'a1']);
  });

  it.each([
    ['a group chat', { type: 'thread_post', thread_id: 't-9', thread_title: 'Memory desk' }, true],
    ['a chat app', { type: 'message_delivery', status: 'sent', platform: 'feishu', files: [] }, true],
    ['a chat app that refused it', { type: 'message_delivery', status: 'failed', platform: 'feishu', files: [] }, false],
  ])('keeps one whose only message went to %s, if it went', (_, artifact, kept) => {
    const sent = prose({
      contentSegments: [{ type: 'tool_call', toolCallId: 's9', order: 0 }],
      toolCallProcesses: { s9: send('s9', { text: 'HBM is sold out.', target: 'x' }, { artifact, content: 'ok' }) },
    });
    const turns = projectTurns([person, result, notice, sent] as unknown as MessageRecord[]);
    expect(conversationVoice(turns).unposted.has(1)).toBe(!kept);
    expect(postedTurns(turns, true).has(1)).toBe(kept);
    // Any other view draws a pill for it, which a quiet ending may fold.
    expect(postedTurns(turns).has(1)).toBe(false);
  });

  it('keeps a resume after an approval with its turn: it is not the server\'s', () => {
    const resume = prose({ resumesPause: true });
    expect(rowsOf([person, result, resume])).toEqual(['u0', 'a0', 'a1']);
  });

  it('adds nothing to the jump pill\'s count for three that posted nothing, and what it adds today in a thread', () => {
    const silent = (turn: number) => [
      { ...notice, id: `r${turn}`, turnIndex: turn },
      prose({ id: `a${turn}`, turnIndex: turn }),
    ];
    const before = [person, result];
    const after = [...before, ...silent(1), ...silent(2), ...silent(3)];
    expect(newRowCount(after, before.length, countedOf(after))).toBe(0);
    expect(newRowCount(after, before.length, null)).toBe(after.length - before.length);
    // A turn that posts still counts, once for each row it draws.
    const posted = [...after, { ...result, id: 'a4', turnIndex: 4 }];
    expect(newRowCount(posted, before.length, countedOf(posted))).toBe(1);
  });

  it('counts the same rows while such a turn runs as once it ends: its live bubble is not news', () => {
    const running = [person, result, notice, prose({ isStreaming: true })];
    expect(rowsOf(running, [1])).toContain('a1');
    expect(countedOf(running, [1])).toEqual(countedOf([person, result, notice, prose()]));
    expect(countedOf(running, [1]).has('a1')).toBe(false);
  });
});
