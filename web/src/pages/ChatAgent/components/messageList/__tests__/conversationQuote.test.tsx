/**
 * A bot's message that quotes an earlier one of its own chat: the quote read
 * off the result's artifact, drawn over the message's bubble as the group
 * chat draws one, and pressed to go to the original where the host can jump.
 * Where the jump lands is useFocusTurn's (its tests).
 */
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import MessageList from '../../MessageList';
import { MessageActionsProvider } from '../MessageActionsContext';
import { TranscriptDisplayContext, DEFAULT_TRANSCRIPT_DISPLAY, type TranscriptDisplay } from '@/lib/transcriptDisplay';
import { renderWithProviders } from '@/test/utils';
import { readConversationQuote, readPosts } from '../conversationMessage';
import type { MessageRecord, ToolCallProcessRecord } from '../types';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

const AT = new Date('2026-12-13T12:00:00Z');

const person = (id: string, turnIndex: number, content: string) => ({
  id, role: 'user', content, contentType: 'text', turnIndex, timestamp: AT,
}) as unknown as MessageRecord;

/** A reply that posted message `number`, its call `call`, quoting `quote`. */
function posting(id: string, turnIndex: number, call: string, number: number, text: string, quote?: Record<string, unknown>): MessageRecord {
  return {
    id, role: 'assistant', content: '', contentType: 'text', turnIndex, timestamp: AT, isStreaming: false,
    completedAt: AT.toISOString(),
    contentSegments: [{ type: 'tool_call', toolCallId: call, order: 0 }],
    reasoningProcesses: {},
    toolCallProcesses: {
      [call]: {
        toolName: 'send_message',
        toolCall: { id: call, name: 'send_message', args: { text, quote: quote ? 'kit-6204#1' : undefined } },
        toolCallResult: { artifact: { type: 'conversation_message', number, quote }, content: 'status: sent' },
      },
    },
  } as unknown as MessageRecord;
}

describe('reading a quote', () => {
  it('takes the quote off a posted message\'s artifact', () => {
    expect(readConversationQuote({ type: 'conversation_message', quote: { number: 12, author: 'bot', text: 'Hi', turn_index: 4, request_key: null } }))
      .toEqual({ number: 12, author: 'bot', text: 'Hi', turn_index: 4, request_key: null });
    expect(readConversationQuote({ type: 'conversation_message', quote: { number: 3, author: 'user', text: 'Yo', turn_index: null, request_key: 'rk-1' } }))
      .toEqual({ number: 3, author: 'user', text: 'Yo', turn_index: null, request_key: 'rk-1' });
    expect(readConversationQuote({ type: 'conversation_message' })).toBeNull();
    expect(readConversationQuote({ type: 'conversation_message', quote: { number: 1, author: 'someone', text: 'x' } })).toBeNull();
  });

  it('carries it on the confirmed post, and leaves the words without it', () => {
    const reply = posting('a1', 1, 'c2', 2, 'Still flat.', { number: 1, author: 'bot', text: 'Margins are flat.', turn_index: 0, request_key: null });
    const posts = readPosts(
      reply.contentSegments as never,
      reply.toolCallProcesses as Record<string, ToolCallProcessRecord>,
      undefined,
    );
    expect(posts.sends[0].quote).toMatchObject({ author: 'bot', number: 1 });
    expect(posts.said).toEqual(['Still flat.']);
  });
});

const BOT: TranscriptDisplay = { ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { sendsMessages: true, name: 'Kit' } };

function chat(messages: MessageRecord[], onOpenQuoted?: (quote: unknown) => void, display: TranscriptDisplay = BOT) {
  return (
    <MessageActionsProvider actions={onOpenQuoted ? { onOpenQuoted } : {}}>
      <TranscriptDisplayContext value={display}>
        <MessageList messages={messages} />
      </TranscriptDisplayContext>
    </MessageActionsProvider>
  );
}

describe('the quote in a bot\'s chat', () => {
  const thread = (quote: Record<string, unknown>) => [
    person('u0', 0, 'How are **margins**?'),
    posting('a0', 0, 'c1', 1, 'Margins are flat.'),
    person('u1', 1, 'Still?'),
    posting('a1', 1, 'c2', 2, 'Yes, still flat.', quote),
  ];
  const ofPerson = { number: 1, author: 'user', text: 'How are **margins**?', turn_index: 0, request_key: null };
  const ofBot = { number: 1, author: 'bot', text: 'Margins are flat.', turn_index: 0, request_key: null };

  it('draws over the bubble it belongs to, naming the person "You", and never prints the address', () => {
    const { container } = renderWithProviders(chat(thread(ofPerson)));
    const quote = screen.getByTestId('post-quote');
    expect(screen.getByTestId('post-quote-name').textContent).toBe('You');
    expect(quote.textContent).toContain('How are margins?');
    const said = container.querySelector('[data-said="said-c2"]')!;
    expect(said.contains(quote)).toBe(true);
    expect(said.querySelector('[data-bot-bubble]')!.textContent).toBe('Yes, still flat.');
    expect(container.textContent).not.toContain('kit-6204');
  });

  it('names the bot, and a press hands the host the quote', () => {
    const open = vi.fn();
    renderWithProviders(chat(thread(ofBot), open));
    expect(screen.getByTestId('post-quote-name').textContent).toBe('Kit');
    fireEvent.click(screen.getByRole('button', { name: /Kit/ }));
    expect(open).toHaveBeenCalledWith(expect.objectContaining({ author: 'bot', number: 1, turn_index: 0 }));
  });

  it('is plain text where the host cannot jump', () => {
    renderWithProviders(chat(thread(ofBot)));
    expect(screen.getByTestId('post-quote').tagName).toBe('DIV');
  });

  it('names no one outside a bot\'s chat (a share)', () => {
    renderWithProviders(chat(thread(ofBot), undefined, DEFAULT_TRANSCRIPT_DISPLAY));
    expect(screen.queryByTestId('post-quote-name')).toBeNull();
    expect(screen.getByTestId('post-quote').tagName).toBe('DIV');
  });
});
