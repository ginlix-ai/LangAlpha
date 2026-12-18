import { describe, expect, it } from 'vitest';
import i18n from '@/i18n';
import type { PlanStep } from '@/types/chat';
import {
  hasDetail,
  planItemSince,
  resultText,
  stepDetail,
  stepMeta,
  stepSubject,
  stepVerb,
  turnSteps,
  liveActivityKey,
  type BotStep,
} from '../botSteps';

type Loose = Record<string, unknown>;

const t = i18n.t.bind(i18n);

interface CallSpec {
  id: string;
  order: number;
  toolName: string;
  args?: Loose;
  /** Defaults to running (no result). */
  result?: Loose;
  createdAt?: number;
  settledAt?: number;
  failed?: boolean;
}

interface ThoughtSpec {
  id: string;
  order: number;
  content?: string;
  live?: boolean;
  elapsedMs?: number;
}

/** One assistant reply built from thoughts and calls; segment order is each spec's `order`. */
function reply(parts: { thoughts?: ThoughtSpec[]; calls?: CallSpec[]; pending?: Record<string, Loose> } = {}): Loose {
  const contentSegments: Loose[] = [];
  const reasoningProcesses: Record<string, Loose> = {};
  const toolCallProcesses: Record<string, Loose> = {};
  for (const th of parts.thoughts ?? []) {
    contentSegments.push({ type: 'reasoning', order: th.order, reasoningId: th.id });
    reasoningProcesses[th.id] = { isReasoning: th.live === true, content: th.content ?? '', elapsedMs: th.elapsedMs };
  }
  for (const c of parts.calls ?? []) {
    contentSegments.push({ type: 'tool_call', order: c.order, toolCallId: c.id });
    toolCallProcesses[c.id] = {
      toolName: c.toolName,
      toolCall: { args: c.args ?? {} },
      isInProgress: !c.result,
      ...(c.result ? { toolCallResult: c.result } : {}),
      ...(c.createdAt !== undefined ? { _createdAt: c.createdAt } : {}),
      ...(c.settledAt !== undefined ? { _settledAt: c.settledAt } : {}),
      ...(c.failed ? { isFailed: true } : {}),
    };
  }
  return { contentSegments, reasoningProcesses, toolCallProcesses, ...(parts.pending ? { pendingToolCallChunks: parts.pending } : {}) };
}

/** A BotStep for a single call, built through turnSteps so its record shape is real. */
function callStep(spec: Omit<CallSpec, 'id' | 'order'>): BotStep {
  const [step] = turnSteps([reply({ calls: [{ id: 'c', order: 1, ...spec }] })]);
  if (!step) throw new Error('call produced no step');
  return step;
}

function thoughtStep(spec: Omit<ThoughtSpec, 'id' | 'order'>): BotStep {
  const [step] = turnSteps([reply({ thoughts: [{ id: 'th', order: 1, ...spec }] })]);
  if (!step) throw new Error('thought produced no step');
  return step;
}

const searchArtifact = (n: number, query = 'nvidia margins'): Loose => ({
  query,
  results: Array.from({ length: n }, (_, i) => ({ title: `Hit ${i + 1}`, url: `https://www.site${i + 1}.com/page` })),
});

describe('turnSteps', () => {
  it('lists thoughts and calls in event order, across replies', () => {
    const first = reply({
      thoughts: [{ id: 'th1', order: 1, content: 'plan the search' }],
      calls: [{ id: 'a', order: 4, toolName: 'WebSearch', result: { content: 'ok' } }],
    });
    const second = reply({
      calls: [{ id: 'b', order: 2, toolName: 'WebFetch', args: { url: 'https://x.com' }, result: { content: 'ok' } }],
      thoughts: [{ id: 'th2', order: 3, content: 'read it' }],
    });
    const steps = turnSteps([first, second]);
    expect(steps.map((s) => s.key)).toEqual(['th1', 'b', 'th2', 'a']);
    expect(steps.map((s) => s.kind)).toEqual(['think', 'fetch', 'think', 'search']);
    expect(steps.map((s) => s.order)).toEqual([1, 2, 3, 4]);
  });

  it('returns nothing for no replies or empty ones', () => {
    expect(turnSteps([])).toEqual([]);
    expect(turnSteps([{}])).toEqual([]);
  });

  it('skips a finished thought with nothing in it, but keeps a live one', () => {
    const steps = turnSteps([
      reply({
        thoughts: [
          { id: 'empty', order: 1, content: '' },
          { id: 'blank', order: 2, content: '  \n ' },
          { id: 'done', order: 3, content: 'real words' },
          { id: 'live', order: 4, content: '', live: true },
        ],
      }),
    ]);
    expect(steps.map((s) => s.key)).toEqual(['done', 'live']);
    expect(steps.map((s) => s.live)).toEqual([false, true]);
  });

  it('skips a segment whose record is missing', () => {
    const r: Loose = {
      contentSegments: [
        { type: 'reasoning', order: 1, reasoningId: 'gone' },
        { type: 'tool_call', order: 2, toolCallId: 'gone' },
      ],
    };
    expect(turnSteps([r])).toEqual([]);
  });

  it("skips the bot's own message tool and hidden calls", () => {
    const steps = turnSteps([
      reply({
        calls: [
          { id: 'msg', order: 1, toolName: 'send_message', args: { text: 'hi' } },
          { id: 'todo', order: 2, toolName: 'TodoWrite' },
          { id: 'task', order: 3, toolName: 'Task' },
          { id: 'ask', order: 4, toolName: 'AskUserQuestion' },
          { id: 'kept', order: 5, toolName: 'WebSearch' },
        ],
      }),
    ]);
    expect(steps.map((s) => s.key)).toEqual(['kept']);
  });

  it('marks a running call live and one with a result not', () => {
    const steps = turnSteps([
      reply({
        calls: [
          { id: 'run', order: 1, toolName: 'WebSearch' },
          { id: 'done', order: 2, toolName: 'WebSearch', result: { content: 'ok' } },
        ],
      }),
    ]);
    expect(steps.map((s) => s.live)).toEqual([true, false]);
  });

  it('treats a call that stopped without a result as not live', () => {
    const r = reply({ calls: [{ id: 'x', order: 1, toolName: 'WebSearch' }] });
    (r.toolCallProcesses as Record<string, Loose>).x.isInProgress = false;
    expect(turnSteps([r])[0].live).toBe(false);
  });

  it('adds a pending ExecuteCode chunk as a trailing live compose step', () => {
    const steps = turnSteps([
      reply({
        calls: [{ id: 'late', order: 9, toolName: 'WebSearch', result: { content: 'ok' } }],
        pending: { 0: { toolName: 'ExecuteCode', toolCallId: 'tc-1' } },
      }),
    ]);
    expect(steps).toHaveLength(2);
    const trailing = steps[1];
    expect(trailing).toMatchObject({ key: 'writing-tc-1', kind: 'compose', live: true, order: Infinity });
  });

  it('names a pending Write or Edit chunk an edit, keys it by index with no call id, and ignores other tools', () => {
    const steps = turnSteps([
      reply({
        pending: {
          0: { toolName: 'Write', toolCallId: null },
          1: { toolName: 'Edit', toolCallId: 'e1' },
          2: { toolName: 'Bash', toolCallId: 'b1' },
          3: { toolName: 'WebFetch', toolCallId: 'f1' },
        },
      }),
    ]);
    expect(steps.map((s) => [s.key, s.kind])).toEqual([
      ['writing-0', 'edit'],
      ['writing-e1', 'edit'],
      ['writing-b1', 'compose'],
    ]);
    expect(steps.every((s) => s.live)).toBe(true);
  });
});

describe('planItemSince', () => {
  const plan = (...statuses: PlanStep['status'][]): PlanStep[] => statuses.map((status, i) => ({ title: `Step ${i + 1}`, status }));

  it('is -Infinity with no snapshots', () => {
    expect(planItemSince([])).toBe(Number.NEGATIVE_INFINITY);
  });

  it('is -Infinity while the current item never changed', () => {
    expect(planItemSince([
      { order: 2, steps: plan('in_progress', 'pending') },
      { order: 5, steps: plan('in_progress', 'pending') },
    ])).toBe(Number.NEGATIVE_INFINITY);
  });

  it('is the order of the snapshot where the current item moved', () => {
    expect(planItemSince([
      { order: 2, steps: plan('in_progress', 'pending', 'pending') },
      { order: 7, steps: plan('completed', 'in_progress', 'pending') },
    ])).toBe(7);
  });

  it('moves when an update puts a new item where the current one stood', () => {
    expect(planItemSince([
      { order: 2, steps: [{ title: 'Gather filings', status: 'in_progress' }] },
      { order: 4, steps: [{ title: 'Gather filings', status: 'in_progress' }, { title: 'Check guidance', status: 'pending' }] },
      { order: 7, steps: [{ title: 'Write report', status: 'in_progress' }] },
    ])).toBe(7);
  });

  it('keeps the last item current once every item is done', () => {
    expect(planItemSince([
      { order: 2, steps: plan('completed', 'in_progress') },
      { order: 9, steps: plan('completed', 'completed') },
    ])).toBe(Number.NEGATIVE_INFINITY);
  });

  it('keeps the latest move when the item moves more than once', () => {
    expect(planItemSince([
      { order: 2, steps: plan('in_progress', 'pending', 'pending') },
      { order: 7, steps: plan('completed', 'in_progress', 'pending') },
      { order: 9, steps: plan('completed', 'in_progress', 'pending') },
      { order: 12, steps: plan('completed', 'completed', 'in_progress') },
    ])).toBe(12);
  });

  it('sorts unsorted snapshots by order and does not mutate the input', () => {
    const snapshots = [
      { order: 12, steps: plan('completed', 'completed', 'in_progress') },
      { order: 2, steps: plan('in_progress', 'pending', 'pending') },
      { order: 7, steps: plan('completed', 'in_progress', 'pending') },
    ];
    expect(planItemSince(snapshots)).toBe(12);
    expect(snapshots.map((s) => s.order)).toEqual([12, 2, 7]);
  });
});

describe('stepVerb', () => {
  it('says "Thinking" for a live thought', () => {
    expect(stepVerb(thoughtStep({ live: true }), t)).toBe('Thinking');
  });

  it('says how long a finished thought took, at least 1s', () => {
    expect(stepVerb(thoughtStep({ content: 'x', elapsedMs: 4200 }), t)).toBe('Thought for 4s');
    expect(stepVerb(thoughtStep({ content: 'x', elapsedMs: 200 }), t)).toBe('Thought for 1s');
  });

  it('says plain "Thought" with no elapsed time', () => {
    expect(stepVerb(thoughtStep({ content: 'x' }), t)).toBe('Thought');
    expect(stepVerb(thoughtStep({ content: 'x', elapsedMs: 0 }), t)).toBe('Thought');
  });

  it('uses the running or done phrase for a call by kind', () => {
    expect(stepVerb(callStep({ toolName: 'WebSearch' }), t)).toBe('Searching the web');
    expect(stepVerb(callStep({ toolName: 'WebSearch', result: { content: 'ok' } }), t)).toBe('Searched the web');
    expect(stepVerb(callStep({ toolName: 'ExecuteCode' }), t)).toBe('Running code');
    expect(stepVerb(callStep({ toolName: 'ExecuteCode', result: { content: 'ok' } }), t)).toBe('Ran code');
  });

  it('names a generic call by its tool', () => {
    expect(stepVerb(callStep({ toolName: 'SomeUnknownTool' }), t)).toBe('SomeUnknownTool');
  });
});

describe('stepSubject', () => {
  it('quotes a search query', () => {
    expect(stepSubject(callStep({ toolName: 'WebSearch', args: { query: 'nvidia margins' } }))).toBe('"nvidia margins"');
    expect(stepSubject(callStep({ toolName: 'WebSearch', args: {} }))).toBe('');
  });

  it('names a fetched site without www', () => {
    expect(stepSubject(callStep({ toolName: 'WebFetch', args: { url: 'https://www.youtube.com/watch?v=1' } }))).toBe('youtube.com');
    expect(stepSubject(callStep({ toolName: 'WebFetch', args: { url: 'nope' } }))).toBe('');
  });

  it('uses the description of a code call, never the code', () => {
    expect(stepSubject(callStep({ toolName: 'ExecuteCode', args: { description: 'Compute margins', code: 'print(1)' } }))).toBe('Compute margins');
    expect(stepSubject(callStep({ toolName: 'ExecuteCode', args: { code: 'print(1)' } }))).toBe('');
  });

  it('uses a glob pattern for a file search', () => {
    expect(stepSubject(callStep({ toolName: 'Glob', args: { pattern: '**/*.md' } }))).toBe('**/*.md');
  });

  it('names a read or edited file by its last path segment', () => {
    expect(stepSubject(callStep({ toolName: 'Read', args: { file_path: 'notes/report.md' } }))).toBe('report.md');
    expect(stepSubject(callStep({ toolName: 'Edit', args: { file_path: 'a/b/c.py' } }))).toBe('c.py');
  });

  it('is empty for a thought', () => {
    expect(stepSubject(thoughtStep({ content: 'x' }))).toBe('');
  });
});

describe('stepMeta', () => {
  it('is blank while the step is live', () => {
    expect(stepMeta(callStep({ toolName: 'WebSearch', createdAt: 1000, settledAt: 3000 }), t)).toBe('');
    expect(stepMeta(thoughtStep({ live: true }), t)).toBe('');
  });

  it('counts the results of a search with hits', () => {
    const step = callStep({ toolName: 'WebSearch', result: { content: 'x', artifact: searchArtifact(4) } });
    expect(stepMeta(step, t)).toBe('4 results');
    expect(stepMeta(callStep({ toolName: 'WebSearch', result: { content: 'x', artifact: searchArtifact(1) } }), t)).toBe('1 result');
  });

  it('falls back to the seconds a search took when it has no hits', () => {
    const step = callStep({ toolName: 'WebSearch', result: { content: 'x' }, createdAt: 1000, settledAt: 3500 });
    expect(stepMeta(step, t)).toBe('2.5s');
  });

  it('gives seconds from _createdAt and _settledAt: one decimal under 10s, whole after', () => {
    expect(stepMeta(callStep({ toolName: 'ExecuteCode', result: { content: 'x' }, createdAt: 0, settledAt: 1230 }), t)).toBe('1.2s');
    expect(stepMeta(callStep({ toolName: 'ExecuteCode', result: { content: 'x' }, createdAt: 0, settledAt: 12_600 }), t)).toBe('13s');
  });

  it('is blank for a finished call with no timestamps or a non-positive span', () => {
    expect(stepMeta(callStep({ toolName: 'ExecuteCode', result: { content: 'x' } }), t)).toBe('');
    expect(stepMeta(callStep({ toolName: 'ExecuteCode', result: { content: 'x' }, createdAt: 5, settledAt: 5 }), t)).toBe('');
  });

  it('is blank for a finished thought', () => {
    expect(stepMeta(thoughtStep({ content: 'x', elapsedMs: 3000 }), t)).toBe('');
  });
});

describe('resultText', () => {
  it('reads a string result as is', () => {
    expect(resultText(callStep({ toolName: 'Bash', result: { content: 'hello' } }))).toBe('hello');
  });

  it('joins a parts array, taking strings and text parts and blanking others', () => {
    const step = callStep({ toolName: 'Bash', result: { content: ['a', { type: 'text', text: 'b' }, { type: 'image' }] } });
    expect(resultText(step)).toBe('a\nb\n');
  });

  it('is empty with no result or an odd content', () => {
    expect(resultText(callStep({ toolName: 'Bash' }))).toBe('');
    expect(resultText(callStep({ toolName: 'Bash', result: { content: 7 } }))).toBe('');
  });
});

describe('stepDetail', () => {
  it('gives a thought its text, and nothing for a blank one', () => {
    expect(stepDetail(thoughtStep({ content: 'weigh the options' }))).toEqual({ type: 'thought', text: 'weigh the options' });
    expect(stepDetail(thoughtStep({ live: true, content: '  ' }))).toBeNull();
  });

  it('caps a search at 3 hits and counts the rest as more', () => {
    const detail = stepDetail(callStep({
      toolName: 'WebSearch',
      args: { query: 'fallback query' },
      result: { content: 'x', artifact: searchArtifact(5) },
    }));
    expect(detail).toEqual({
      type: 'search',
      query: 'nvidia margins',
      hits: [
        { title: 'Hit 1', domain: 'site1.com' },
        { title: 'Hit 2', domain: 'site2.com' },
        { title: 'Hit 3', domain: 'site3.com' },
      ],
      more: 2,
    });
  });

  it('shows a search with no more than 3 hits and more 0', () => {
    const detail = stepDetail(callStep({ toolName: 'WebSearch', result: { content: 'x', artifact: searchArtifact(2) } }));
    expect(detail).toMatchObject({ type: 'search', more: 0 });
    expect((detail as { hits: unknown[] }).hits).toHaveLength(2);
  });

  it('uses the call query for a running search with no artifact yet, and nothing when it has neither', () => {
    expect(stepDetail(callStep({ toolName: 'WebSearch', args: { query: 'q' } }))).toEqual({ type: 'search', query: 'q', hits: [], more: 0 });
    expect(stepDetail(callStep({ toolName: 'WebSearch' }))).toBeNull();
  });

  it('falls back to the domain when a hit has no title', () => {
    const artifact = { query: 'q', results: [{ url: 'https://www.only.com/x' }] };
    const detail = stepDetail(callStep({ toolName: 'WebSearch', result: { content: 'x', artifact } }));
    expect(detail).toMatchObject({ hits: [{ title: 'only.com', domain: 'only.com' }] });
  });

  it('keeps the last 6 output lines of a code call, flagged as a tail', () => {
    const output = Array.from({ length: 10 }, (_, i) => `line ${i + 1}`).join('\n') + '\n\n';
    const detail = stepDetail(callStep({ toolName: 'ExecuteCode', args: { description: 'Crunch' }, result: { content: output } }));
    expect(detail).toEqual({
      type: 'text',
      head: 'Crunch',
      body: ['line 5', 'line 6', 'line 7', 'line 8', 'line 9', 'line 10'].join('\n'),
      tail: true,
    });
  });

  it('does not flag a short code output as a tail', () => {
    const detail = stepDetail(callStep({ toolName: 'ExecuteCode', result: { content: 'a\nb' } }));
    expect(detail).toEqual({ type: 'text', head: '', body: 'a\nb', tail: false });
  });

  it('has no detail for a code call with no description and no output', () => {
    expect(stepDetail(callStep({ toolName: 'ExecuteCode' }))).toBeNull();
  });

  it('heads a fetch with its URL and clips the body to 600 characters', () => {
    const detail = stepDetail(callStep({
      toolName: 'WebFetch',
      args: { url: 'https://www.example.com/a' },
      result: { content: 'x'.repeat(2000) },
    }));
    expect(detail).not.toBeNull();
    const d = detail as { type: string; head: string; body: string };
    expect(d.type).toBe('text');
    expect(d.head).toBe('https://www.example.com/a');
    // 600 characters, then the ellipsis.
    expect(d.body.length).toBe(601);
    expect(d.body.endsWith('…')).toBe(true);
  });

  it('leaves a short fetch body whole, flattened from markdown', () => {
    const detail = stepDetail(callStep({
      toolName: 'WebFetch',
      args: { url: 'https://example.com' },
      result: { content: '# Title\n\nSome **bold** text' },
    }));
    expect(detail).toMatchObject({ type: 'text', head: 'https://example.com' });
    expect((detail as { body: string }).body).toContain('Title');
    expect((detail as { body: string }).body).not.toContain('**');
  });

  it('gives an edit its path and no body', () => {
    const detail = stepDetail(callStep({
      toolName: 'Edit',
      args: { file_path: 'notes/report.md' },
      result: { content: 'The file was edited successfully' },
    }));
    expect(detail).toEqual({ type: 'text', head: 'notes/report.md', body: '' });
  });

  it('heads a file search with its pattern', () => {
    const detail = stepDetail(callStep({ toolName: 'Glob', args: { pattern: '**/*.md' }, result: { content: 'a.md\nb.md' } }));
    expect(detail).toMatchObject({ type: 'text', head: '**/*.md' });
  });

  it('has no detail for a pending writing step', () => {
    const [step] = turnSteps([reply({ pending: { 0: { toolName: 'ExecuteCode', toolCallId: 't' } } })]);
    expect(stepDetail(step)).toBeNull();
  });
});

describe('a failed call', () => {
  it('says it failed rather than that it was done', () => {
    const step = callStep({ toolName: 'Edit', args: { file_path: 'notes/report.md' }, result: { content: 'Error: old_string not found' }, failed: true });
    expect(step.failed).toBe(true);
    expect(stepVerb(step, t)).toBe(t('bots:live.steps.edit.failed'));
    expect(stepVerb(step, t)).not.toBe(t('bots:live.steps.edit.done'));
  });

  it('shows why a failed edit failed', () => {
    const step = callStep({ toolName: 'Edit', args: { file_path: 'notes/report.md' }, result: { content: 'Error: old_string not found' }, failed: true });
    expect(stepDetail(step)).toEqual({ type: 'text', head: 'notes/report.md', body: 'Error: old_string not found' });
  });

  it('marks a tool named by itself as failed in its meta', () => {
    const step = callStep({ toolName: 'SomeUnknownTool', result: { content: 'boom' }, failed: true });
    expect(stepVerb(step, t)).toBe('SomeUnknownTool');
    expect(stepMeta(step, t)).toBe(t('bots:live.steps.failed'));
  });

  it('is not marked on a call that worked', () => {
    expect(callStep({ toolName: 'Edit', args: { file_path: 'a.md' }, result: { content: 'ok' } }).failed).toBeUndefined();
  });
});

describe('liveActivityKey', () => {
  it('names a message still being written, though the list leaves it out', () => {
    const steps = turnSteps([reply({ calls: [{ id: 'a', order: 1, toolName: 'WebSearch' }], pending: { 0: { toolName: 'send_message' } } })]);
    expect(steps.map((s) => s.kind)).toEqual(['search', 'message']);
    expect(liveActivityKey(steps)).toBe('message');
  });

  it('carries a page read\'s site into the key', () => {
    const steps = turnSteps([reply({ calls: [{ id: 'a', order: 1, toolName: 'WebFetch', args: { url: 'https://www.sec.gov/x' } }] })]);
    expect(liveActivityKey(steps)).toBe('fetch|sec.gov');
  });
});


describe('hasDetail', () => {
  it('agrees with stepDetail across kinds', () => {
    const cases: Omit<CallSpec, 'id' | 'order'>[] = [
      { toolName: 'SomeUnknownTool', args: { description: 'List workspaces' } },
      { toolName: 'SomeUnknownTool', args: { command: 'la workspaces list' } },
      { toolName: 'Edit', args: {}, result: { content: 'ok' } },
      { toolName: 'Edit', args: {}, result: { content: 'Error: no match' }, failed: true },
      { toolName: 'WebSearch', args: { query: 'q' } },
      { toolName: 'ExecuteCode', args: {}, result: { content: 'out' } },
      { toolName: 'Read', args: { file_path: 'a.md' } },
    ];
    for (const spec of cases) {
      const step = callStep(spec);
      expect(hasDetail(step), JSON.stringify(spec)).toBe(stepDetail(step) !== null);
    }
  });
});

describe('what the list leaves out and marks', () => {
  it('reads a memory path under the computer\'s own root as memory', () => {
    const [step] = turnSteps([reply({ calls: [
      { id: 'm', order: 1, toolName: 'Read', args: { file_path: '/srv/langalpha/.agents/user/memory/facts.md' }, result: { content: 'x' } },
    ] })], '/srv/langalpha');
    expect(step.kind).toBe('memory');
  });

  it('leaves out a read of the profile or automations README, as the transcript does', () => {
    const steps = turnSteps([reply({ calls: [
      { id: 'a', order: 1, toolName: 'Read', args: { file_path: '.agents/user/profile/README.md' }, result: { content: 'format' } },
      { id: 'b', order: 2, toolName: 'Read', args: { file_path: 'notes/report.md' }, result: { content: 'ok' } },
    ] })]);
    expect(steps.map((s) => s.key)).toEqual(['b']);
  });

  it('marks a failed fetch as failed and keeps a fetched page done', () => {
    const failed = callStep({
      toolName: 'WebFetch',
      args: { url: 'https://example.com/q3' },
      result: { content: '[blocked] Failed to fetch https://example.com/q3: forbidden', artifact: { url: 'https://example.com/q3', error: 'blocked' } },
    });
    expect(failed.failed).toBe(true);
    expect(stepVerb(failed, t)).toBe(t('bots:live.steps.fetch.failed'));
    const fetched = callStep({
      toolName: 'WebFetch',
      args: { url: 'https://example.com/q3' },
      result: { content: 'Revenue rose', artifact: { url: 'https://example.com/q3' } },
    });
    expect(fetched.failed).toBeUndefined();
  });

  it('marks code that exited nonzero as failed, a run that printed "Error rate" done', () => {
    const failed = callStep({ toolName: 'ExecuteCode', args: { code: 'x' }, result: { content: 'ERROR\nTraceback: boom', artifact: { stdout: '' } } });
    expect(failed.failed).toBe(true);
    const bash = callStep({ toolName: 'Bash', args: { command: 'false' }, result: { content: 'ERROR: exit 1', artifact: {} } });
    expect(bash.failed).toBe(true);
    const la = callStep({ toolName: 'Bash', args: { command: 'la workspaces list' }, result: { content: 'ERROR: not signed in', artifact: {} } });
    expect(la.failed).toBe(true);
    const ran = callStep({ toolName: 'ExecuteCode', args: { code: 'x' }, result: { content: 'Error rate: 0%', artifact: { stdout: '' } } });
    expect(ran.failed).toBeUndefined();
    const backgrounded = callStep({ toolName: 'Bash', args: { command: 'make' }, result: { content: 'ERROR: still running', artifact: { command_id: 'c1' } } });
    expect(backgrounded.failed).toBeUndefined();
  });

  it('marks a refused search as failed and shows why', () => {
    const step = callStep({
      toolName: 'WebSearch',
      args: { query: 'nvda margins' },
      result: { content: 'Search failed: rate limited', artifact: { error: 'rate limited', query: 'nvda margins' } },
    });
    expect(step.failed).toBe(true);
    expect(stepVerb(step, t)).toBe(t('bots:live.steps.search.failed'));
    expect(stepDetail(step)).toEqual({ type: 'text', head: 'nvda margins', body: 'Search failed: rate limited' });
    expect(hasDetail(step)).toBe(true);
  });
});
