// @vitest-environment node
/**
 * A reply streams its images as sandbox paths, and the agent rewrites charts
 * in place: a later turn that rebuilt one showed the earlier turn's picture,
 * or the earlier turn showed the later one's. The run's `run_end` says where
 * each path was captured, and the turn's bubbles keep that copy, as a reload
 * of the turn shows it.
 */
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { buildStream, liveBubble } from './streamHarness';

function setup() {
  const { process, bubble } = buildStream({
    live: 'live',
    messages: [
      liveBubble('earlier', { isStreaming: false, turnIndex: 2 }),
      { id: 'ask', role: 'user', content: 'fix the title', turnIndex: 3 },
      liveBubble('dropped', { isStreaming: false, turnIndex: 3 }),
      liveBubble('live', { turnIndex: 3 }),
    ],
  });
  return { process, captured: (id: string) => bubble(id).capturedImages };
}

const IMAGES = { 'charts/drop_cn.png': 'https://cdn.example/response-images/t/0e2d/drop_cn.png' };

describe('live: where a run\'s images were captured', () => {
  it('pins them on every bubble of the run\'s turn, and only that turn', () => {
    const { process, captured } = setup();

    process({ event: 'run_end', thread_id: 'thread-1', run_id: 'run-1', outcome: 'completed', images: IMAGES } as SSEEvent);

    expect(captured('live')).toEqual(IMAGES);
    // A steer left the start of the reply in a bubble of its own.
    expect(captured('dropped')).toEqual(IMAGES);
    // An earlier turn showed its own copy of the same path.
    expect(captured('earlier')).toBeUndefined();
  });

  it('pins nothing for a run that captured nothing', () => {
    const { process, captured } = setup();

    process({ event: 'run_end', thread_id: 'thread-1', run_id: 'run-1', outcome: 'completed' } as SSEEvent);

    expect(captured('live')).toBeUndefined();
  });
});
