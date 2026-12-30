/**
 * A thought can run with nothing to read: Claude sends its summary only once
 * the thinking is over. Its row stands while it runs, and one that closes
 * empty leaves none, as its replay has none.
 */
import { describe, expect, it } from 'vitest';
import { buildRenderBlocks } from '../buildRenderBlocks';
import type { ContentSegmentRecord } from '../types';

const SEGMENT: ContentSegmentRecord = { type: 'reasoning', reasoningId: 'r1', order: 0 };

const rows = (thought: Record<string, unknown>) =>
  JSON.stringify(buildRenderBlocks([SEGMENT], {
    reasoningProcesses: { r1: thought },
    toolCallProcesses: {},
    isStreaming: true,
  }));

describe('buildRenderBlocks: a thought with nothing to read', () => {
  it('stands, with its count, while it runs', () => {
    expect(rows({ content: '', isReasoning: true, _startedAt: 1, tokens: 1300 })).toContain('"reasoningTokens":1300');
  });

  it('leaves no row once it closes empty', () => {
    expect(rows({ content: '\n', isReasoning: false, reasoningComplete: true, elapsedMs: 900 })).not.toContain('r1');
  });

  it('keeps the row of one that closes with a summary', () => {
    expect(rows({ content: 'Checked.', isReasoning: false, reasoningComplete: true, elapsedMs: 900 })).toContain('r1');
  });
});
