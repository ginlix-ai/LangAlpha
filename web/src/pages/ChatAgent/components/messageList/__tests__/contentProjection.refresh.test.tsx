/**
 * A projection rebuilt for the clock (a live row's exposure running out) is
 * built from everything the first one was, so in a bot's chat a reply whose
 * prose is work stays work and is never drawn as a reply bubble.
 */
import { describe, expect, it, vi } from 'vitest';
import { render } from '@testing-library/react';
import { TranscriptDisplayContext, DEFAULT_TRANSCRIPT_DISPLAY } from '@/lib/transcriptDisplay';
import { MessageActionsProvider } from '../MessageActionsContext';
import { MessageContentSegments } from '../MessageContentSegments';
import { projectMessageContent, refreshProjection } from '../contentProjection';
import type { MessageRecord } from '../types';

vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: () => false }));

const segments = [{ type: 'text', content: 'Nothing new, that was my timer.', order: 0 }];
const message = {
  id: 'a-work', role: 'assistant', content: segments[0].content, contentType: 'text',
  contentSegments: segments, reasoningProcesses: {}, toolCallProcesses: {},
} as unknown as MessageRecord;

describe('a projection rebuilt for the clock', () => {
  it('reads prose as work when it was built to', () => {
    const built = projectMessageContent(message, { root: null, conversation: true }, undefined, true);
    const refreshed = refreshProjection({ ...built, nextExpiry: 1 }, 2);
    const text = refreshed.blocks.find((b) => b.type === 'text')!;
    expect(refreshed.proseIsWork).toBe(true);
    expect(refreshed.roles.get(text.key)).toBe('process');
  });

  it("keeps a bot's working prose out of a reply bubble", () => {
    const built = projectMessageContent(message, { root: null, conversation: true }, undefined, true);
    const { container } = render(
      <MessageActionsProvider actions={{}}>
        <TranscriptDisplayContext value={{ ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { sendsMessages: true, name: 'Kit' } }}>
          <MessageContentSegments
            contentProjection={{ ...built, nextExpiry: 1 }}
            toolCallProcesses={{}}
            subagentTasks={{}}
          />
        </TranscriptDisplayContext>
      </MessageActionsProvider>,
    );
    expect(container.textContent).toContain('Nothing new');
    expect(container.querySelector('[data-bot-bubble]')).toBeNull();
  });
});
