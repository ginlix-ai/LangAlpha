/**
 * The usage popover's figures: what was charged here reads apart from what the
 * user's own keys and plans served, and the computer's time sits beside them.
 */
import { describe, expect, it, vi } from 'vitest';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { BotUsage, ThreadUsage } from '../../../utils/api';
import { Popover } from '@/components/ui/popover';
import { ThreadUsagePanel } from '../ThreadUsagePanel';

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true }));

const USAGE: ThreadUsage = {
  tokens: { cached: 800, cache_write: 100, input: 100, output: 200, total: 1200 },
  charged_credits: 6,
  model_credits: 2,
  credits_per_usd: 1000,
  models: [
    { model: 'plan-model', billing_type: 'oauth', tokens: 700, list_value_usd: 19.44, charged_credits: 0 },
    { model: 'key-model', billing_type: 'byok', tokens: 300, list_value_usd: 0.56, charged_credits: 0 },
    { model: 'their-model', billing_type: 'member', tokens: 150, list_value_usd: 0, charged_credits: 0 },
    { model: 'hosted-model', billing_type: 'platform', tokens: 50, list_value_usd: 0.002, charged_credits: 2 },
  ],
  tools: { charged_credits: 4, services: [{ name: 'tavily_search', kind: 'search', count: 3 }] },
  data_calls: [],
  computers: [{ resource_tier: 'xlarge', seconds: 5400 }, { resource_tier: 'standard', seconds: 1200 }],
  subagents: [],
};

function renderPanel(usage: ThreadUsage | BotUsage, detailsUrl: string | null = null) {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <Popover open>
        <ThreadUsagePanel usage={usage} detailsUrl={detailsUrl} running={false} failed={false} onRetry={() => {}} />
      </Popover>
    </QueryClientProvider>,
  );
}

/** Each row's cells as read, the info mark's unseen copy left out. */
const rows = (table = screen.getAllByRole('table')[0]) => within(table).getAllByRole('row').slice(1).map((row) => {
  const copy = row.cloneNode(true) as HTMLElement;
  copy.querySelectorAll('.sr-only').forEach((n) => n.remove());
  return [...copy.children].map((cell) => cell.textContent);
});

describe('ThreadUsagePanel', () => {
  it('lists what was charged first, then what the user paid for, then what others and the computer used', () => {
    renderPanel(USAGE);
    expect(rows()).toEqual([
      ['Hosted Model', '50', '2 credits'],
      ['Plan ModelSubscription', '700', '≈ $19.44'],
      ['Key ModelYour key', '300', '≈ $0.56'],
      ['Their ModelOther members', '150', ''],
      ['Web search and fetch', '3 calls', '4 credits'],
      ['Web searches 3'],
      ['ComputerExtra Large', '1.5 hr'],
      ['ComputerSmall', '20 min'],
    ]);
  });

  it('heads with the tokens and the charge, what the user\'s own accounts served apart from it', () => {
    renderPanel(USAGE);
    expect(screen.getByText('1.2K tokens')).toBeInTheDocument();
    expect(screen.getByText('80% cache hit')).toBeInTheDocument();
    expect(screen.getByText('6 credits')).toBeInTheDocument();
    expect(screen.getByText('Your subscription and API key')).toBeInTheDocument();
    expect(screen.getByText('≈ $20.00 at API prices')).toBeInTheDocument();
    expect(screen.getByText('Separate from your credits')).toBeInTheDocument();
  });

  it('names no estimate where the deployment served everything', () => {
    renderPanel({ ...USAGE, models: USAGE.models.filter((m) => m.billing_type === 'platform') });
    expect(screen.queryByText(/at API prices/)).toBeNull();
  });

  it('names the subscription alone where nothing was charged here', () => {
    renderPanel({
      ...USAGE,
      charged_credits: 0,
      models: USAGE.models.filter((m) => m.billing_type === 'oauth'),
      tools: { charged_credits: 0, services: [] },
    });
    expect(screen.queryByText(/credits/)).toBeNull();
    expect(screen.getByText('Your subscription')).toBeInTheDocument();
    expect(screen.getByText('≈ $19.44 at API prices')).toBeInTheDocument();
  });

  it('names the sites a channel vendor was paid to read', () => {
    renderPanel({
      ...USAGE,
      data_calls: [{
        vendor: 'monid',
        label: 'Monid',
        charged_credits: 5.5,
        calls: [
          { tool: 'x.search', site: 'x', count: 3 },
          { tool: 'reddit.search', site: 'reddit', count: 2 },
          { tool: 'reddit.comments', site: 'reddit', count: 2 },
          { tool: 'newsite.feed', site: 'newsite', count: 1 },
          // Written before the ledger named channels.
          { tool: 'run_channel', site: null, count: 1 },
        ],
      }],
    });
    expect(rows()).toContainEqual(['Monid', '9 calls', '5.5 credits']);
    expect(rows()).toContainEqual(['Reddit 4 · X 3 · newsite 1 · Channel runs 1']);
  });

  it('lists web calls that cost nothing', () => {
    renderPanel({ ...USAGE, tools: { charged_credits: 0, services: [{ name: 'searxng_search', kind: 'search', count: 2 }] } });
    expect(rows()).toContainEqual(['Web search and fetch', '2 calls', '0 credits']);
  });

  it('reads from a server that does not send computer time', () => {
    renderPanel({ ...USAGE, computers: undefined });
    expect(screen.getByRole('table')).not.toHaveTextContent('Computer');
  });

  it('keeps to a line for each thing used where the usage page has the rest', () => {
    renderPanel({
      ...USAGE,
      models: [
        ...USAGE.models,
        { model: 'fifth-model', billing_type: 'member', tokens: 20, list_value_usd: 0, charged_credits: 0 },
      ],
      subagents: [
        { task_id: 'a', description: 'Read filings', subagent_type: 'research', tokens: 500, charged_credits: 0, list_value_usd: 1.4, billing_types: ['oauth'] },
      ],
    }, '/account/usage?thread=t1');
    expect(rows()).toEqual([
      ['Hosted Model', '50', '2 credits'],
      ['Plan ModelSubscription', '700', '≈ $19.44'],
      ['Key ModelYour key', '300', '≈ $0.56'],
      ['2 more models', '170', ''],
      ['Web search and fetch', '3 calls', '4 credits'],
      ['Computer', '1.8 hr'],
    ]);
    expect(screen.queryByRole('button', { name: /subagent/ })).toBeNull();
    expect(screen.getByRole('link', { name: 'Details in Usage' })).toHaveAttribute('href', '/account/usage?thread=t1');
  });

  it('folds the subagents, and prices one on the user\'s own plan as an estimate', async () => {
    renderPanel({
      ...USAGE,
      subagents: [
        { task_id: 'a', description: 'Read filings', subagent_type: 'research', tokens: 500, charged_credits: 0, list_value_usd: 1.4, billing_types: ['oauth'] },
        { task_id: 'b', description: 'Backtest', subagent_type: 'quant', tokens: 40, charged_credits: 1.5, list_value_usd: 0.1, billing_types: ['platform'] },
        { task_id: 'c', description: 'Theirs', subagent_type: 'quant', tokens: 30, charged_credits: 0, list_value_usd: 0, billing_types: [] },
      ],
    });
    const fold = screen.getByRole('button', { name: /3 subagents/ });
    expect(fold).toHaveTextContent('570 of the total');
    expect(screen.queryByText('Read filings')).toBeNull();
    await userEvent.click(fold);
    expect(rows(screen.getAllByRole('table')[1])).toEqual([
      ['Read filings', '500', '≈ $1.40'],
      ['research · Your plan'],
      ['Backtest', '40', '1.5 credits'],
      ['quant · LangAlpha credits'],
      ['Theirs', '30', ''],
      ['quant'],
    ]);
  });
});

describe('ThreadUsagePanel in a bot\'s chat', () => {
  const { subagents: _, ...totals } = USAGE;
  const BOT: BotUsage = {
    ...totals,
    bot_id: 'b1',
    name: 'Mira',
    conversation: { tokens: 200, charged_credits: 6, own_value_usd: 0, billing_types: ['platform'] },
    handed_off: {
      tokens: 1050,
      charged_credits: 7,
      own_value_usd: 20,
      billing_types: ['byok', 'oauth', 'platform'],
      thread_count: 3,
      deleted: { thread_count: 1, tokens: 50, charged_credits: 3, own_value_usd: 0, billing_types: ['platform'] },
      threads: [
        { thread_id: 't1', title: 'Chip capex', tokens: 900, charged_credits: 0, own_value_usd: 20, billing_types: ['oauth'] },
        { thread_id: 't2', title: null, tokens: 100, charged_credits: 4, own_value_usd: 0, billing_types: ['platform'] },
      ],
    },
  };

  it('opens on the bot\'s total and how it splits between the chat and its threads', () => {
    renderPanel(BOT, '/account/usage?bot=b1');
    expect(screen.getByText('Everything Mira has used')).toBeInTheDocument();
    expect(screen.getByText('1.2K tokens')).toBeInTheDocument();
    expect(rows().slice(0, 3)).toEqual([
      ['This chat', '200', '6 credits'],
      ['3 threads it started', '1.1K', '7 credits'],
      ['Your subscription and API key: ≈\u00a0$20.00 at API prices'],
    ]);
    expect(screen.queryByRole('button', { name: /By thread/ })).toBeNull();
  });

  it('names each thread and whose account ran it where there is no usage page to', async () => {
    renderPanel(BOT);
    await userEvent.click(screen.getByRole('button', { name: /By thread/ }));
    expect(rows(screen.getAllByRole('table')[1])).toEqual([
      ['Chip capex', '900', '0 credits'],
      ['Your subscription: ≈\u00a0$20.00 at API prices'],
      ['Untitled thread', '100', '4 credits'],
      ['1 deleted thread', '50', '3 credits'],
    ]);
  });

  it('has no split for a bot that has handed nothing off', () => {
    renderPanel({ ...BOT, handed_off: { ...BOT.handed_off, thread_count: 0, threads: [] } });
    expect(screen.queryByText('This chat')).toBeNull();
    expect(screen.queryByRole('button', { name: /By thread/ })).toBeNull();
  });
});
