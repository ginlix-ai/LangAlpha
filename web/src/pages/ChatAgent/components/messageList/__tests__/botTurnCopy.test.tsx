/**
 * Copy on a bot's turn copies what the turn said: its posted messages in
 * order, whichever of its replies posted them. A steer splits a turn into
 * replies, and the one Copy sits on may hold only working prose.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, within } from '@testing-library/react';
import MessageList from '../../MessageList';
import { MessageActionsProvider } from '../MessageActionsContext';
import { TranscriptDisplayContext, DEFAULT_TRANSCRIPT_DISPLAY } from '@/lib/transcriptDisplay';
import { renderWithProviders } from '@/test/utils';
import type { MessageRecord } from '../types';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

const writeText = vi.fn().mockResolvedValue(undefined);
beforeEach(() => {
  writeText.mockClear();
  Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText } });
});

const AT = new Date('2026-12-13T12:00:00Z');
const POSTED = { artifact: { type: 'conversation_message' }, content: 'status: sent' };

const send = (id: string, text: string) => ({
  toolName: 'send_message', toolCall: { id, name: 'send_message', args: { text } }, toolCallResult: POSTED,
});

function reply(id: string, prose: string, posts: string[], extra: Record<string, unknown> = {}): MessageRecord {
  return {
    id, role: 'assistant', content: prose, contentType: 'text', turnIndex: 0, timestamp: AT, isStreaming: false,
    completedAt: AT.toISOString(),
    contentSegments: [
      ...posts.map((_, i) => ({ type: 'tool_call', toolCallId: `${id}-s${i}`, order: i })),
      { type: 'text', content: prose, order: posts.length },
    ],
    reasoningProcesses: {},
    toolCallProcesses: Object.fromEntries(posts.map((text, i) => [`${id}-s${i}`, send(`${id}-s${i}`, text)])),
    ...extra,
  } as unknown as MessageRecord;
}

describe("Copy on a bot's turn", () => {
  it('copies the messages an earlier reply of the turn posted, when the last holds only working prose', () => {
    const messages = [
      { id: 'u0', role: 'user', content: 'Check NVDA margins.', contentType: 'text', turnIndex: 0, timestamp: AT } as MessageRecord,
      reply('a0', 'Pulling it.', ['On it.', 'Margins are flat.']),
      reply('a0b', 'Checked the steer, nothing changes.', [], { isSteering: true }),
    ];
    const { container } = renderWithProviders(
      <MessageActionsProvider actions={{}}>
        <TranscriptDisplayContext value={{ ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { sendsMessages: true, name: 'Kit' } }}>
          <MessageList messages={messages} />
        </TranscriptDisplayContext>
      </MessageActionsProvider>,
    );
    const tail = container.querySelector<HTMLElement>('[data-message-id="a0b"]')!;
    fireEvent.click(within(tail).getByTitle('Copy message'));
    expect(writeText).toHaveBeenCalledWith('On it.\n\nMargins are flat.');
  });
});
