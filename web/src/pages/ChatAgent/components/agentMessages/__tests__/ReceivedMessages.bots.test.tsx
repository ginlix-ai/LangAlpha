/**
 * A message a bot's conversation sent is captioned by the bot's name, with
 * its face in place of the robot glyph; the grouped rows name it the same
 * way. Any other sender keeps its caption.
 */
import { describe, expect, it } from 'vitest';
import { fireEvent, screen, within } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { AgentMessageBot } from '@/types/chat';
import { botsClient, makeBot } from '../../bots/__tests__/fixtures';
import type { AgentMessage } from '../../messageList/messagePredicates';
import { ReceivedMessageBox } from '../ReceivedMessageBox';
import { ReceivedMessageRun } from '../ReceivedMessages';

const RIO: AgentMessageBot = { botId: 'b-rio', name: 'Rio', handle: 'rio' };

const message = (over: Partial<AgentMessage> = {}): AgentMessage => ({
  kind: 'agent_message', threadId: 't-rio', workspaceId: null, workspaceName: null,
  senderKind: 'home', senderName: null, messageId: 'm-1', text: 'Pulled the filings.', ...over,
});

describe('a message from a bot', () => {
  it('is captioned by the bot with its face', async () => {
    renderWithProviders(<ReceivedMessageBox provenance={message({ senderBot: RIO })} readOnly />);
    expect(screen.getByText('Rio sent a message')).toBeInTheDocument();
    expect(await screen.findByTestId('bot-avatar')).toBeInTheDocument();
  });

  it('folds to its caption like any other, with its face, and opens to the way to its chat', async () => {
    renderWithProviders(<ReceivedMessageBox provenance={message({ senderBot: RIO })} />);
    const caption = screen.getByRole('button', { name: 'Rio sent a message' });
    expect(caption).toHaveAttribute('aria-expanded', 'false');
    expect(await within(caption).findByTestId('bot-avatar')).toBeInTheDocument();
    expect(screen.queryByText('Pulled the filings.')).toBeNull();
    expect(screen.queryByRole('button', { name: "Open Rio's chat" })).toBeNull();
    fireEvent.click(caption);
    expect(screen.getByTestId('agent-message-text')).toHaveTextContent('Pulled the filings.');
    expect(screen.getByRole('button', { name: "Open Rio's chat" })).toBeInTheDocument();
  });

  it('takes its look from the bots list', async () => {
    renderWithProviders(<ReceivedMessageBox provenance={message({ senderBot: RIO })} readOnly />, {
      queryClient: botsClient({ bots: [makeBot({ bot_id: 'b-rio', name: 'Rio', handle: 'rio', settings: { avatar: { kind: 'photo', url: 'https://example.com/rio.png' } } })] }),
    });
    expect(await screen.findByTestId('bot-avatar')).toHaveAttribute('data-look', 'photo');
  });

  it('is named as the bots list has it now, after a rename', async () => {
    renderWithProviders(<ReceivedMessageBox provenance={message({ senderBot: RIO })} readOnly />, {
      queryClient: botsClient({ bots: [makeBot({ bot_id: 'b-rio', name: 'Nova', handle: 'nova', thread_id: 't-rio' })] }),
    });
    expect(screen.getByText('Nova sent a message')).toBeInTheDocument();
    expect(screen.queryByText('Rio sent a message')).toBeNull();
    expect(await screen.findByTestId('bot-avatar')).toBeInTheDocument();
  });

  it('is found by its thread on a message saved before messages named their bot', async () => {
    renderWithProviders(<ReceivedMessageBox provenance={message({ workspaceName: 'Semis', senderKind: 'workspace' })} readOnly />, {
      queryClient: botsClient({ bots: [makeBot({ name: 'Rio', handle: 'rio', thread_id: 't-rio' })] }),
    });
    expect(screen.getByText('Rio sent a message')).toBeInTheDocument();
    expect(await screen.findByTestId('bot-avatar')).toBeInTheDocument();
  });

  it('leaves any other sender as it was', () => {
    renderWithProviders(<ReceivedMessageBox provenance={message({ workspaceName: 'Semis', senderKind: 'workspace' })} readOnly />);
    expect(screen.getByText('Semis sent a message')).toBeInTheDocument();
    expect(screen.queryByTestId('bot-avatar')).toBeNull();
    expect(screen.queryByTestId('bot-avatar-pending')).toBeNull();
  });

  it('names the bot in a run of steered messages', () => {
    const members = [
      { id: 'r1', provenance: message({ senderBot: RIO, messageId: 'm-1' }) },
      { id: 'r2', provenance: message({ messageId: 'm-2' }) },
    ];
    renderWithProviders(<ReceivedMessageRun members={members} readOnly />, {
      queryClient: botsClient({ bots: [makeBot({ bot_id: 'b-rio', name: 'Rio', handle: 'rio', thread_id: 't-rio' })] }),
    });
    expect(screen.getByText('Rio sent 2 messages')).toBeInTheDocument();
  });
});
