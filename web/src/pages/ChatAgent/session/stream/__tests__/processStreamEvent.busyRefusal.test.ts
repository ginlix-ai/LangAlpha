// @vitest-environment node
/**
 * A send refused because the chat was busy arrives as an `admission_conflict`
 * frame whose words are the server's, written for the CLI ("use /reconnect
 * ... or /cancel"). Its failed reply says why in the view's words instead,
 * keyed by the code, and reads as a notice, since its Retry sends it again.
 */
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { buildStream } from './streamHarness';

const refusal = (code: string, error: string) => ({
  event: 'error', thread_id: 'thread-1', type: 'workflow_error', error_type: 'admission_conflict', code, error,
} as SSEEvent);

const CLI_WORDS = 'The turn is still running. Wait a moment, then retry — or use /reconnect to continue streaming, or /cancel to stop it.';

describe('live: a send refused because the chat was busy', () => {
  it.each([
    ['running', 'chatView:chat.busyRunningSend'],
    ['stopping', 'chatView:chat.busyStopping'],
    ['compacting', 'chatView:chat.busyCompacting'],
  ])('says the chat was %s in its own words, as a notice', (code, key) => {
    const { process, bubble } = buildStream();

    process(refusal(code, CLI_WORDS));

    expect(bubble()).toMatchObject({ error: true, content: '', structuredError: { message: key, kind: 'notice' } });
  });

  it('keeps the server\'s words for a refusal that is not about a busy chat', () => {
    const { process, bubble } = buildStream();

    process(refusal('turn_conflict', 'A concurrent request already wrote a different query at this turn; refresh the thread and resend.'));

    expect(bubble().content).toBe('');
    expect(bubble().structuredError).toEqual({ message: 'A concurrent request already wrote a different query at this turn; refresh the thread and resend.' });
  });
});
