/** In a bot's own chat the bar counts all the bot has used, the run going in
 *  the chat included. */
import { expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import type { BotUsage } from '../../../utils/api';
import type { TokenUsage } from '../../../session/tokenUsage';
import { ComposerStatusBar } from '../ComposerStatusBar';

const usage: BotUsage = {
  bot_id: 'b1',
  name: 'Mira',
  tokens: { cached: 0, cache_write: 0, input: 5000, output: 1000, total: 6000 },
  charged_credits: 0,
  model_credits: 0,
  credits_per_usd: 1000,
  models: [],
  tools: { charged_credits: 0, services: [] },
  data_calls: [],
  computers: [],
  conversation: { tokens: 1000, charged_credits: 0, own_value_usd: 0, billing_types: [] },
  handed_off: { tokens: 5000, charged_credits: 0, own_value_usd: 0, billing_types: [], thread_count: 1, threads: [], deleted: { thread_count: 0, tokens: 0, charged_credits: 0, own_value_usd: 0, billing_types: [] } },
};
const { getBotUsage, getThreadUsage } = vi.hoisted(() => ({ getBotUsage: vi.fn(), getThreadUsage: vi.fn() }));
vi.mock('../../../utils/api', async (original) => ({ ...(await original<object>()), getBotUsage, getThreadUsage }));
vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true }));

it('leaves a chat off screen alone until it is shown again', async () => {
  getBotUsage.mockClear().mockResolvedValue(usage);
  const client = new QueryClient();
  const bar = (active: boolean) => (
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <ComposerStatusBar
          computer={null} starting={false} threadId="11111111-1111-4111-8111-111111111111" botId="b1"
          tokenUsage={null} running={false} active={active}
        />
      </MemoryRouter>
    </QueryClientProvider>
  );
  const { rerender } = render(bar(true));
  await screen.findByText('6K tokens');
  rerender(bar(false));
  await client.invalidateQueries({ queryKey: queryKeys.threads.botUsageAll() });
  expect(getBotUsage).toHaveBeenCalledTimes(1);
  rerender(bar(true));
  await waitFor(() => expect(getBotUsage).toHaveBeenCalledTimes(2));
});

it('counts the threads the bot started, and links to the bot on the usage page', async () => {
  getBotUsage.mockResolvedValue(usage);
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter>
        <ComposerStatusBar
          computer={null}
          starting={false}
          threadId="11111111-1111-4111-8111-111111111111"
          botId="b1"
          // The run going has taken the chat past the server's 1,000.
          tokenUsage={{ totalInput: 1800, totalOutput: 200 } as TokenUsage}
          running
        />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  await userEvent.click(await screen.findByText('7K tokens'));
  expect(await screen.findByText('Everything Mira has used')).toBeInTheDocument();
  expect(screen.getByRole('link', { name: 'Details in Usage' })).toHaveAttribute('href', '/account/usage?bot=b1');
  expect(getBotUsage).toHaveBeenCalledWith('b1');
  expect(getThreadUsage).not.toHaveBeenCalled();
});
