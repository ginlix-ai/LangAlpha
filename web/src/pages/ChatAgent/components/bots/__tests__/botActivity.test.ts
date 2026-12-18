import { describe, expect, it } from 'vitest';
import i18n from '@/i18n';
import {
  activityKey,
  activityLabel,
  parseActivityKey,
  type BotActivity,
} from '../botActivity';
import { liveActivityKey, turnSteps } from '../botSteps';

type Loose = Record<string, unknown>;

/** What the bubble names for these replies: their newest live step. */
const turnActivityKey = (replies: Loose[]) => liveActivityKey(turnSteps(replies));

/** One assistant reply with the given calls in flight, in segment order. */
function reply(calls: { id?: string; order?: number; toolName: string; args?: Loose; inProgress?: boolean; result?: unknown }[]): Loose {
  const contentSegments: Loose[] = [];
  const toolCallProcesses: Record<string, Loose> = {};
  calls.forEach((c, i) => {
    const id = c.id ?? `call_${i}`;
    contentSegments.push({ type: 'tool_call', order: c.order ?? i + 1, toolCallId: id });
    toolCallProcesses[id] = {
      toolName: c.toolName,
      toolCall: { args: c.args ?? {} },
      isInProgress: c.inProgress ?? true,
      ...(c.result !== undefined ? { toolCallResult: c.result } : {}),
    };
  });
  return { contentSegments, toolCallProcesses };
}

const running = (toolName: string, args?: Loose) => turnActivityKey([reply([{ toolName, args }])]);

describe('liveActivityKey', () => {
  it('names a page read by its site, without www.', () => {
    expect(running('WebFetch', { url: 'https://www.youtube.com/watch?v=x' })).toBe('fetch|youtube.com');
  });

  it('names a page read with no usable address without a site', () => {
    expect(running('WebFetch', { url: 'not a url' })).toBe('fetch');
    expect(running('WebFetch', {})).toBe('fetch');
  });

  it('ignores a call that has settled', () => {
    expect(turnActivityKey([reply([{ toolName: 'WebSearch', result: 'ok' }])])).toBeNull();
    expect(turnActivityKey([reply([{ toolName: 'WebSearch', inProgress: false }])])).toBeNull();
  });

  it('names a thought still open, not a finished one', () => {
    const open = { contentSegments: [{ type: 'reasoning', order: 1, reasoningId: 'r' }], reasoningProcesses: { r: { isReasoning: true } } };
    const done = { contentSegments: [{ type: 'reasoning', order: 1, reasoningId: 'r' }], reasoningProcesses: { r: { isReasoning: false } } };
    expect(turnActivityKey([open])).toBe('think');
    expect(turnActivityKey([done])).toBeNull();
  });

  it('returns null for no replies', () => {
    expect(turnActivityKey([])).toBeNull();
    expect(turnActivityKey([{}])).toBeNull();
  });

  it.each(['send_message', 'TodoWrite', 'task', 'Task'])('does not name %s', (toolName) => {
    expect(running(toolName)).toBeNull();
  });

  it.each([
    ['TaskOutput', undefined, 'wait'],
    ['WebSearch', undefined, 'search'],
    ['ExecuteCode', undefined, 'code'],
    ['Bash', undefined, 'code'],
    ['Read', { file_path: 'notes/report.md' }, 'read'],
    ['Glob', undefined, 'files'],
    ['Grep', undefined, 'files'],
    ['SomeUnknownTool', undefined, 'generic'],
  ] as const)('names %s as %s', (toolName, args, key) => {
    expect(running(toolName, args as Loose | undefined)).toBe(key);
  });

  it('names a script or file still being written, ahead of an older running call', () => {
    const r: Loose = {
      ...reply([{ toolName: 'WebSearch', order: 5 }]),
      pendingToolCallChunks: { 0: { toolName: 'ExecuteCode' } },
    };
    expect(turnActivityKey([r])).toBe('compose');
    expect(turnActivityKey([{ ...r, pendingToolCallChunks: { 0: { toolName: 'Write' } } }])).toBe('edit');
  });

  it('says a message is being written while its call is still being written', () => {
    expect(turnActivityKey([{ pendingToolCallChunks: { 0: { toolName: 'send_message' } } }])).toBe('message');
  });

  it('ignores a pending call of a tool it does not name', () => {
    const r: Loose = { ...reply([{ toolName: 'WebSearch' }]), pendingToolCallChunks: { 0: { toolName: 'WebFetch' } } };
    expect(turnActivityKey([r])).toBe('search');
    expect(turnActivityKey([{ pendingToolCallChunks: { 0: { toolName: 'WebFetch' } } }])).toBeNull();
  });

  it('takes the highest order across replies and segment types', () => {
    const first: Loose = {
      contentSegments: [
        { type: 'reasoning', order: 1, reasoningId: 'r' },
        { type: 'tool_call', order: 4, toolCallId: 'a' },
      ],
      reasoningProcesses: { r: { isReasoning: true } },
      toolCallProcesses: { a: { toolName: 'WebSearch', toolCall: { args: {} }, isInProgress: true } },
    };
    const second: Loose = {
      contentSegments: [
        { type: 'tool_call', order: 2, toolCallId: 'b' },
        { type: 'reasoning', order: 3, reasoningId: 's' },
      ],
      reasoningProcesses: { s: { isReasoning: true } },
      toolCallProcesses: { b: { toolName: 'Bash', toolCall: { args: {} }, isInProgress: true } },
    };
    // The call at order 4 is the newest, though it sits in the older reply.
    expect(turnActivityKey([first, second])).toBe('search');
    // Without it, the thought at order 3 is newer than the call at order 2.
    expect(turnActivityKey([{ ...first, contentSegments: (first.contentSegments as Loose[]).slice(0, 1) }, second])).toBe('think');
  });
});

describe('activity keys', () => {
  it.each<BotActivity>([
    { kind: 'think' },
    { kind: 'code' },
    { kind: 'fetch' },
    { kind: 'fetch', site: 'youtube.com' },
  ])('round-trips %j', (activity) => {
    expect(parseActivityKey(activityKey(activity))).toEqual(activity);
  });

  it('reads no key as no activity', () => {
    expect(parseActivityKey(null)).toBeUndefined();
    expect(parseActivityKey(undefined)).toBeUndefined();
    expect(parseActivityKey('')).toBeUndefined();
  });
});

describe('activityLabel', () => {
  const t = i18n.t.bind(i18n);

  it('says the site a page read is on', () => {
    expect(activityLabel({ kind: 'fetch', site: 'youtube.com' }, t)).toBe('Reading youtube.com');
  });

  it('says a page read with no site plainly', () => {
    expect(activityLabel({ kind: 'fetch' }, t)).toBe('Reading a page');
  });

  it('says what each other kind is', () => {
    expect(activityLabel({ kind: 'think' }, t)).toBe('Thinking');
    expect(activityLabel({ kind: 'code' }, t)).toBe('Running code');
  });
});
