// @vitest-environment node
/**
 * The approval card reads a hand-off's model and effort off its proposal, so
 * the live interrupt has to carry both there, or a costly level is approved
 * unseen.
 */
import { describe, it, expect } from 'vitest';
import type { AssistantMessage } from '@/types/chat';

import { projectLiveInterrupt } from '../fromLiveEvent';
import type { SSEEvent } from '../../types';
import { bubble, buildLive } from './liveInterruptHarness';

describe('a hand-off asking for approval', () => {
  // Stored threads, and a server of the current release, send `ptc_agent`.
  it.each(['delegate_to_analyst', 'ptc_agent'])('reads %s as a hand-off card carrying its model and effort', (type) => {
    const { rt, refs, read } = buildLive([bubble('a-1')]);
    const destination = { model: 'deepseek-flash', effort: 'low' };
    const event = {
      type: 'interrupt',
      interrupt_id: 'int-1',
      action_requests: [{ type, question: 'Q', thread_id: 'thread-a', thread_settings: destination, model: 'gpt-6.1-terra', effort: 'max' }],
    } as unknown as SSEEvent;

    projectLiveInterrupt(rt, event, 'a-1', refs);

    const message = read()[0] as AssistantMessage;
    expect(message.contentSegments).toMatchObject([{ type: 'delegate_to_analyst', proposalId: 'int-1' }]);
    expect(message.analystProposals?.['int-1']).toMatchObject({ status: 'pending', destination, model: 'gpt-6.1-terra', effort: 'max' });
    expect(message.analystProposals?.['int-1']?.thread_id).toBeUndefined();
  });
});
