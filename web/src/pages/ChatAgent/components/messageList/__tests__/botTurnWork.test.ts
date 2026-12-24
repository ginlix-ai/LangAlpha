// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { BotTurnCache, botFoldOf, planBotRows, planTurns, planUnder, threadFoldOf, type TurnFoldInfo, type TurnPlanInput } from '../botTurnWork';
import type { ShownPlan } from '../requestPlans';
import type { ProjectedMessage, TurnSpan } from '../turnProjection';
import type { MessageRecord } from '../types';

const fold = (over: Partial<TurnFoldInfo> = {}): TurnFoldInfo => ({
  rowPos: 0, startedAt: 1000, isLive: false, noAnswer: false, quietEnd: null, foldable: false, sentHere: false, ...over,
});
const settled = fold();
const row = (message: Record<string, unknown>, turnIndex: number | null): ProjectedMessage => ({ message: message as MessageRecord, turnIndex, rawIndex: 0 });
const PLAN: ShownPlan = { steps: [{ content: 'Pull the filings', status: 'completed' }], state: 'done' } as unknown as ShownPlan;

/** The visible rows `spans` describe: each opener a person's message, each
 *  reply an assistant bubble, any other row a notification with no turn.
 *  `extra` replaces a row outright. */
function rowsOf(spans: ReadonlyMap<number, TurnSpan>, extra: Record<number, ProjectedMessage> = {}): ProjectedMessage[] {
  const last = Math.max(...[...spans.values()].flatMap(({ opener, replies }) => [opener ?? -1, ...replies]), ...Object.keys(extra).map(Number));
  const rows = Array.from({ length: last + 1 }, (_, at) => row({ id: `n${at}`, role: 'notification' }, null));
  for (const [turn, { opener, replies }] of spans) {
    if (opener !== null) rows[opener] = row({ id: `u${opener}`, role: 'user' }, turn);
    for (const at of replies) rows[at] = row({ id: `a${at}`, role: 'assistant' }, turn);
  }
  for (const [at, row] of Object.entries(extra)) rows[Number(at)] = row;
  return rows;
}

function planOf(over: Partial<TurnPlanInput> & { spans: ReadonlyMap<number, TurnSpan> }, cache?: BotTurnCache) {
  return planTurns({
    bot: true,
    visible: rowsOf(over.spans),
    folds: new Map(),
    expanded: new Set(),
    running: new Set(),
    heads: new Map(),
    unposted: new Set(),
    silentTurns: new Set(),
    newestTurn: Math.max(...over.spans.keys()),
    waitingOnReader: false,
    ...over,
  }, cache);
}

const hasWork = (plan: ReturnType<typeof planTurns>, turn: number) => plan.view(turn).botTurn?.hasWork;

describe("a bot's turn has work to open", () => {
  it('opens a wake turn whose only work is the notices above its first reply', () => {
    // Turn 3 has no message; its head sits above its first reply, entry 5.
    const spans = new Map<number, TurnSpan>([[3, { opener: null, replies: [5, 6] }]]);
    const plan = planOf({ spans, folds: new Map([[3, settled]]), heads: new Map([[5, ['compaction']]]) });
    expect(hasWork(plan, 3)).toBe(true);
  });

  it('opens a turn whose head sits above its message', () => {
    const spans = new Map<number, TurnSpan>([[1, { opener: 2, replies: [3] }]]);
    expect(hasWork(planOf({ spans, folds: new Map([[1, settled]]), heads: new Map([[2, []]]) }), 1)).toBe(true);
  });

  it('opens a turn for what its fold or its message keeps, and none with nothing', () => {
    const spans = new Map<number, TurnSpan>([
      [1, { opener: 0, replies: [1] }],
      [2, { opener: 2, replies: [3] }],
      [3, { opener: 4, replies: [5] }],
      [4, { opener: 6, replies: [7] }],
    ]);
    const folds = new Map([[1, fold({ foldable: true })], [2, settled], [3, settled]]);
    const plan = planOf({ spans, folds, plans: new Map([['u2', PLAN]]) });
    expect([1, 2, 3, 4].map((turn) => hasWork(plan, turn))).toEqual([true, true, false, true]);
  });

  it('opens a turn for a report it took in while it ran, which the list draws shut with its work', () => {
    // A task's report steered into a turn that posted and did nothing else:
    // nothing to fold, so the report was shut with no way to open it.
    const spans = new Map<number, TurnSpan>([[1, { opener: 0, replies: [1, 3] }]]);
    const report = row({
      id: 'r2', role: 'user', steeringDelivered: true,
      provenance: { kind: 'task_report', description: 'Pull the filings', status: 'completed' },
    }, 1);
    const plan = planOf({ spans, visible: rowsOf(spans, { 2: report }), folds: new Map([[1, settled]]) });
    expect(hasWork(plan, 1)).toBe(true);
    expect(hasWork(planOf({ spans, folds: new Map([[1, settled]]) }), 1)).toBe(false);
  });

  it('leaves out a settled turn the server posted that posted nothing, and gives the line to the turn before', () => {
    const spans = new Map<number, TurnSpan>([[0, { opener: 0, replies: [1] }], [1, { opener: null, replies: [2] }]]);
    const plan = planOf({ spans, folds: new Map([[0, settled], [1, fold({ foldable: true })]]), unposted: new Set([1]) });
    expect([...plan.leftOut]).toEqual([1]);
    expect(hasWork(plan, 1)).toBe(false);
    expect(plan.view(0).botTurn?.latestTurn).toBe(true);
    // While it runs it is the newest drawn.
    const running = planOf({ spans, unposted: new Set([1]), running: new Set([1]) });
    expect(running.leftOut.size).toBe(0);
    expect(running.view(1).botTurn?.latestTurn).toBe(true);
    expect(running.view(0).botTurn?.latestTurn).toBe(false);
  });

  it('keeps a turn\'s foot the same object while it says the same', () => {
    const spans = new Map<number, TurnSpan>([[0, { opener: 0, replies: [1] }], [1, { opener: 2, replies: [3] }]]);
    const cache = new BotTurnCache();
    const before = planOf({ spans, currentSteps: [] }, cache);
    const after = planOf({ spans, currentSteps: [], running: new Set([1]) }, cache);
    expect(after.view(0).botTurn).toBe(before.view(0).botTurn);
    expect(after.view(1).botTurn).not.toBe(before.view(1).botTurn);
    expect(after.view(1).fold).toBe('quiet');
  });

  it('gives a reply with no turn a foot with nothing to open', () => {
    const plan = planOf({ spans: new Map([[0, { opener: 0, replies: [1] }]]) });
    expect(plan.view(null).botTurn).toMatchObject({ hasWork: false, latestTurn: false, planSteps: 0 });
  });
});

describe('a thread', () => {
  it('folds a turn under its row and draws no foot', () => {
    const spans = new Map<number, TurnSpan>([[0, { opener: 0, replies: [1] }]]);
    const info = fold({ foldable: true });
    const plan = planOf({ bot: false, spans, folds: new Map([[0, info]]), expanded: new Set([0]) });
    expect(plan.view(0)).toMatchObject({ fold: 'expanded', open: true, info, row: info, botTurn: null });
    expect(plan.view(null)).toMatchObject({ fold: 'unfolded', botTurn: null });
    expect(plan.leftOut.size).toBe(0);
  });

  it('leaves out a settled turn the server stamped, as a bot\'s chat does', () => {
    const spans = new Map<number, TurnSpan>([[0, { opener: 0, replies: [1] }]]);
    expect([...planOf({ bot: false, spans, unposted: new Set([0]) }).leftOut]).toEqual([0]);
    expect(planOf({ bot: false, spans, unposted: new Set([0]), running: new Set([0]) }).leftOut.size).toBe(0);
  });
});

describe('planUnder', () => {
  const plans = new Map([['m', PLAN]]);
  it('draws a request\'s plan under its message, and a report\'s only under one that began its own turn', () => {
    expect(planUnder({ id: 'm', role: 'user' }, plans)).toBe(PLAN);
    const agent = { kind: 'agent_message', from: 'x', text: 'hi' };
    expect(planUnder({ id: 'm', role: 'user', provenance: agent }, plans)).toBe(PLAN);
    expect(planUnder({ id: 'm', role: 'user', provenance: agent, steeringDelivered: true }, plans)).toBeUndefined();
    expect(planUnder({ id: 'm', role: 'notification' } as never, plans)).toBeUndefined();
  });
});

describe('planBotRows: rows that draw nothing', () => {
  // A turn across midnight, split by a steer: its first reply did only work,
  // so its folded turn leaves it empty.
  const day = (iso: string) => new Date(iso);
  const visible: ProjectedMessage[] = [
    row({ id: 'u0', role: 'user', timestamp: day('2026-12-12T23:59:00') }, 0),
    row({ id: 'a0', role: 'assistant', timestamp: day('2026-12-13T00:00:30') }, 0),
    row({ id: 's0', role: 'user', steeringDelivered: true, timestamp: day('2026-12-13T00:01:00') }, 0),
    row({ id: 'a1', role: 'assistant', timestamp: day('2026-12-13T00:02:00') }, 0),
  ];
  const items = visible.map((_, index) => ({ kind: 'entry' as const, index }));
  const entries = items.map((_, item) => ({ item }));
  const plan = (draws: (at: number) => boolean) => planBotRows(entries, items, visible, {
    unposted: new Set(), leftOut: new Set(), tails: [false, false, false, true], retains: () => false, draws,
  });

  it('keeps its place but opens no day and is not counted, so the day opens on the next row drawn', () => {
    const { rows, counted } = plan((at) => at !== 1);
    expect(rows.map(({ entry }) => entry.item)).toEqual([0, 1, 2, 3]);
    expect(rows.map(({ dividerAt }) => dividerAt !== null)).toEqual([true, false, true, false]);
    expect(rows[2].dividerAt).toBe(day('2026-12-13T00:01:00').getTime());
    expect([...counted]).toEqual(['u0', 's0', 'a1']);
  });

  it('starts a new group after five minutes of silence, measured from the reply', () => {
    const start = day('2026-12-13T10:00:00').getTime();
    const minute = 60_000;
    const messages = [0, 0, 6, 6].map((offset, i) => row({
      role: i % 2 ? 'assistant' : 'user', timestamp: new Date(start + offset * minute),
    }, Math.floor(i / 2)));
    const { rows } = planBotRows(entries, items, messages, {
      unposted: new Set(), leftOut: new Set(), tails: [false, true, false, true],
      turnEnds: new Map([[0, start + 2 * minute], [1, start + 11 * minute]]),
      retains: () => false, draws: () => true,
    });
    expect(rows.map(({ dividerAt }) => dividerAt)).toEqual([start, null, null, start + 11 * minute]);
  });

  it('keeps the later completion time when a steer follows a reply with a hidden continuation', () => {
    const start = day('2026-12-13T10:00:00').getTime();
    const at = (minutes: number) => new Date(start + minutes * 60_000);
    const messages = [
      row({ role: 'user', timestamp: at(0) }, 0),
      row({ role: 'assistant', timestamp: at(0) }, 0),
      row({ role: 'user', steeringDelivered: true, timestamp: at(5) }, 0),
      row({ role: 'user', timestamp: at(12) }, 1),
    ];
    const { rows } = planBotRows(entries, items, messages, {
      unposted: new Set(), leftOut: new Set(), tails: [false, true, false, false],
      turnEnds: new Map([[0, at(10).getTime()]]), retains: () => false, draws: () => true,
    });
    expect(rows.map(({ dividerAt }) => dividerAt)).toEqual([start, at(10).getTime(), null, null]);
  });

  it('keeps a call from a shared thread whose answer went there, timed as any row of the person\'s', () => {
    const start = day('2026-12-13T10:00:00').getTime();
    const at = (minutes: number) => new Date(start + minutes * 60_000);
    const mention = {
      kind: 'mention', threadId: 't1', threadHandle: 'tsmc-capex', threadTitle: null, workspaceId: 'w1',
      workspaceName: 'Semis coverage', postId: 'p1', senderName: 'Alan', text: 'What capex?',
    };
    const messages = [
      row({ id: 'u0', role: 'user', timestamp: at(0) }, 0),
      row({ id: 'a0', role: 'assistant', timestamp: at(0) }, 0),
      row({ id: 'm1', role: 'user', provenance: mention, timestamp: at(30) }, 1),
      row({ id: 'a1', role: 'assistant', timestamp: at(30) }, 1),
    ];
    const { rows, counted } = planBotRows(entries, items, messages, {
      unposted: new Set([1]), leftOut: new Set(), tails: [false, true, false, true],
      turnEnds: new Map([[0, at(1).getTime()], [1, at(31).getTime()]]), retains: () => false, draws: () => true,
    });
    // The reply stays mounted for a live bubble only, uncounted.
    expect(rows.map(({ entry }) => entry.item)).toEqual([0, 1, 2, 3]);
    expect(rows.map(({ dividerAt }) => dividerAt)).toEqual([start, null, at(30).getTime(), null]);
    expect([...counted]).toEqual(['u0', 'a0', 'm1']);
  });

  it('keeps another agent\'s message on a turn that drew nothing, begun with or taken in', () => {
    const start = day('2026-12-13T10:00:00').getTime();
    const at = (minutes: number) => new Date(start + minutes * 60_000);
    const agent = {
      kind: 'agent_message', threadId: 't-otto', workspaceId: null, workspaceName: null, senderKind: 'home', senderName: null,
      messageId: 'msg-1', text: 'Got it.',
    };
    const report = { kind: 'task_report', taskId: 'k1', displayId: 'k1', description: null, failed: false };
    const messages = [
      row({ id: 'u0', role: 'user', timestamp: at(0) }, 0),
      row({ id: 'a0', role: 'assistant', timestamp: at(0) }, 0),
      row({ id: 'm1', role: 'user', provenance: agent, timestamp: at(30) }, 1),
      row({ id: 'a1', role: 'assistant', timestamp: at(30) }, 1),
      row({ id: 'm2', role: 'user', provenance: agent, steeringDelivered: true, timestamp: at(40) }, 2),
      row({ id: 'r2', role: 'user', provenance: report, steeringDelivered: true, timestamp: at(41) }, 2),
      row({ id: 'a2', role: 'assistant', timestamp: at(41) }, 2),
    ];
    const all = messages.map((_, index) => ({ kind: 'entry' as const, index }));
    const { rows, counted } = planBotRows(all.map((_, item) => ({ item })), all, messages, {
      unposted: new Set([1, 2]), leftOut: new Set([1, 2]), tails: [false, true, false, true, false, false, true],
      turnEnds: new Map([[0, at(1).getTime()]]), retains: () => false, draws: () => true,
    });
    // The messages stand, timed and counted; the replies and a report go.
    expect(rows.map(({ entry }) => entry.item)).toEqual([0, 1, 2, 4]);
    expect(rows.map(({ dividerAt }) => dividerAt)).toEqual([start, null, at(30).getTime(), at(40).getTime()]);
    expect([...counted]).toEqual(['u0', 'a0', 'm1', 'm2']);
  });

  it('opens the day itself once its turn is open and it draws', () => {
    const { rows, counted } = plan(() => true);
    expect(rows.map(({ dividerAt }) => dividerAt !== null)).toEqual([true, true, false, false]);
    expect(counted.has('a0')).toBe(true);
  });
});

describe('botFoldOf and threadFoldOf', () => {
  const info = (over: Partial<{ isLive: boolean; foldable: boolean; noAnswer: boolean }>) => ({ isLive: false, foldable: true, noAnswer: false, ...over });

  it('keeps a bot turn shut while it runs and after, open on request', () => {
    expect(botFoldOf(info({ isLive: true }), false, true)).toBe('live');
    expect(botFoldOf(undefined, true, false)).toBe('quiet');
    expect(botFoldOf(info({}), false, false)).toBe('collapsed');
    expect(botFoldOf(undefined, false, true)).toBe('expanded');
    expect(botFoldOf(info({ foldable: false }), false, true)).toBe('unfolded');
  });

  it('folds a thread turn only under its row', () => {
    expect(threadFoldOf(undefined, true)).toBe('unfolded');
    expect(threadFoldOf(info({ isLive: true }), false)).toBe('live');
    expect(threadFoldOf(info({ noAnswer: true }), false)).toBe('process');
    expect(threadFoldOf(info({}), false)).toBe('collapsed');
    expect(threadFoldOf(info({}), true)).toBe('expanded');
  });
});
