import { describe, it, expect } from 'vitest';
import { planAgentMessageRuns, type PlannedItem } from '../agentMessageRuns';

type Row = { message: Record<string, unknown>; turnIndex: number | null };

const steered: Record<string, unknown> = {
  role: 'user',
  steeringDelivered: true,
  provenance: { kind: 'agent_message', threadId: 't', workspaceId: 'w', workspaceName: 'W', senderKind: 'workspace', senderName: null, messageId: 'm', text: 'hi' },
};
const boxed = { ...steered, steeringDelivered: false };
const work: Record<string, unknown> = { role: 'assistant' };

const row = (message: Record<string, unknown>, turnIndex: number | null = 1): Row => ({ message, turnIndex });
const entries = (rows: Row[]): PlannedItem[] => rows.map((_, index) => ({ kind: 'entry', index }));
const NONE = { dividerAt: -1, heads: new Map<number, unknown>(), isHidden: () => false };

describe('planAgentMessageRuns', () => {
  it('leaves a list with nothing to fold as one entry per item', () => {
    const rows = [row(work), row(steered), row(work)];
    expect(planAgentMessageRuns(entries(rows), rows, NONE)).toEqual([{ item: 0 }, { item: 1 }, { item: 2 }]);
  });

  it('folds adjacent steered messages of one turn into one entry at the first', () => {
    const rows = [row(work), row(steered), row(steered), row(steered), row(work)];
    expect(planAgentMessageRuns(entries(rows), rows, NONE)).toEqual([{ item: 0 }, { item: 1, run: [1, 2, 3] }, { item: 4 }]);
  });

  it('does not fold a message that began its own turn, or across turns', () => {
    const boxedRows = [row(steered), row(boxed)];
    expect(planAgentMessageRuns(entries(boxedRows), boxedRows, NONE).every((e) => !e.run)).toBe(true);
    const turns = [row(steered, 1), row(steered, 2)];
    expect(planAgentMessageRuns(entries(turns), turns, NONE).every((e) => !e.run)).toBe(true);
  });

  it('reads past a row that draws nothing, which keeps its own entry after the run', () => {
    const rows = [row(steered), row(work), row(steered), row(work)];
    const out = planAgentMessageRuns(entries(rows), rows, { ...NONE, isHidden: (at) => at === 1 });
    expect(out).toEqual([{ item: 0, run: [0, 2] }, { item: 1 }, { item: 3 }]);
  });

  it('stops at a row that draws something', () => {
    const rows = [row(steered), row(work), row(steered)];
    expect(planAgentMessageRuns(entries(rows), rows, NONE).map((e) => e.run)).toEqual([undefined, undefined, undefined]);
  });

  it('is parted by a fork\'s divider and by a head above a row', () => {
    const rows = [row(steered), row(steered), row(steered)];
    const divided = planAgentMessageRuns(entries(rows), rows, { ...NONE, dividerAt: 1 });
    expect(divided).toEqual([{ item: 0 }, { item: 1, run: [1, 2] }]);
    const headed = planAgentMessageRuns(entries(rows), rows, { ...NONE, heads: new Map([[2, []]]) });
    expect(headed).toEqual([{ item: 0, run: [0, 1] }, { item: 2 }]);
  });

  it('is parted by a quiet fold, which is not a row of the list', () => {
    const rows = [row(steered), row(steered)];
    const items: PlannedItem[] = [{ kind: 'entry', index: 0 }, { kind: 'quiet' }, { kind: 'entry', index: 1 }];
    expect(planAgentMessageRuns(items, rows, NONE)).toEqual([{ item: 0 }, { item: 1 }, { item: 2 }]);
  });
});
