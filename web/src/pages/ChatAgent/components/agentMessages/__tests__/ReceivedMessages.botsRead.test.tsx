/**
 * A received message reads the bots list itself, so a bot's face shows on a
 * cold cache with nothing else mounted that reads it; a share's reader asks
 * the server for nothing, neither the flags nor the list.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { listBots } from '@/api/bots';
import { getFeatures } from '@/api/features';
import { makeBot } from '../../bots/__tests__/fixtures';
import type { AgentMessage } from '../../messageList/messagePredicates';
import { ReceivedMessageBox } from '../ReceivedMessageBox';

vi.mock('@/api/bots', async (orig) => ({ ...(await orig<Record<string, unknown>>()), listBots: vi.fn() }));
vi.mock('@/api/features', async (orig) => ({ ...(await orig<Record<string, unknown>>()), getFeatures: vi.fn() }));

const bots = vi.mocked(listBots);
const features = vi.mocked(getFeatures);

// Saved before messages named their bot, so only the list can say it is Rio's.
const message: AgentMessage = {
  kind: 'agent_message', threadId: 't-rio', workspaceId: null, workspaceName: 'Semis',
  senderKind: 'workspace', senderName: null, messageId: 'm-1', text: 'Pulled the filings.',
};

beforeEach(() => {
  bots.mockReset();
  features.mockReset();
  features.mockResolvedValue({ features: [{ key: 'bots', enabled: true }] } as Awaited<ReturnType<typeof getFeatures>>);
  bots.mockResolvedValue([makeBot({ bot_id: 'b-rio', name: 'Rio', handle: 'rio', thread_id: 't-rio', settings: { avatar: { kind: 'photo', url: 'https://example.com/rio.png' } } })]);
});

describe('the bots a received message reads', () => {
  it('are asked for on a cold cache, so the bot shows with its face', async () => {
    renderWithProviders(<ReceivedMessageBox provenance={message} />);
    expect(await screen.findByText('Rio sent a message')).toBeInTheDocument();
    expect(await screen.findByTestId('bot-avatar')).toHaveAttribute('data-look', 'photo');
    expect(bots).toHaveBeenCalled();
  });

  it('are never asked for in a share', async () => {
    renderWithProviders(<ReceivedMessageBox provenance={message} readOnly />);
    expect(screen.getByText('Semis sent a message')).toBeInTheDocument();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(features).not.toHaveBeenCalled();
    expect(bots).not.toHaveBeenCalled();
    expect(screen.queryByTestId('bot-avatar')).toBeNull();
  });
});
