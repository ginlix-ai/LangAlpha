// @vitest-environment node
/**
 * A server older than this view ends a turn at its time limit with two frames:
 * `timeout_error`, which the view draws as the turn's card, and then the same
 * stop again as an internal error. A turn has one failure, so the second frame
 * adds no banner over the card.
 */
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { buildStream } from './streamHarness';

const PROSE = 'Bond yields rose';
const timeLimit = { event: 'error', error: 'Turn timed out after 21600 seconds', type: 'timeout_error' } as SSEEvent;
const internal = { event: 'error', error: 'Stream ended unexpectedly', error_kind: 'internal' } as SSEEvent;

describe('live: a turn framed as failed twice', () => {
  it('shows the time limit on the turn and no banner for the internal frame after it', () => {
    const { process, bubble, rt } = buildStream();
    process({ event: 'message_chunk', content_type: 'text', content: PROSE } as SSEEvent);

    process(timeLimit);
    process(internal);

    expect(rt.setMessageError.mock.calls).toEqual([[null]]);
    expect(bubble()).toMatchObject({ error: true, isStreaming: false, content: PROSE });
  });

  it('still banners an internal frame that is the turn\'s only failure', () => {
    const { process, banner } = buildStream();
    process({ event: 'message_chunk', content_type: 'text', content: PROSE } as SSEEvent);

    process(internal);

    expect(banner()).toMatchObject({ kind: 'internal' });
  });
});
