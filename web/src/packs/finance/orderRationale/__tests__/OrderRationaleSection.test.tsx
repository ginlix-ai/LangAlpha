/** The rule for real money and the one for paper are two answers: one is saved without the other. */
import { beforeEach, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import type { TradingPermission } from '@/types/api';

vi.mock('@/api/tradingPermission', () => ({ getTradingPermission: vi.fn(), updateTradingPermission: vi.fn() }));
const toast = vi.fn();
vi.mock('@/components/ui/use-toast', () => ({ useToast: () => ({ toast }) }));

import { getTradingPermission, updateTradingPermission } from '@/api/tradingPermission';
import { OrderRationaleSection } from '../OrderRationaleSection';

const stored = (over: Partial<TradingPermission> = {}): TradingPermission => ({
  level: 'approve_each', paper_level: 'autonomous', rationale_rule: 'optional', paper_rationale_rule: 'optional',
  agreement_version: 1, agreed_at: null, updated_at: null, ...over,
});
const pick = (money: string, rule: string) => within(screen.getByRole('group', { name: money })).getByRole('button', { name: rule });

beforeEach(() => {
  vi.resetAllMocks();
  vi.mocked(getTradingPermission).mockResolvedValue(stored());
});

it('saves the rule for one kind of money and says what it does', async () => {
  vi.mocked(updateTradingPermission).mockResolvedValue(stored({ rationale_rule: 'required' }));
  renderWithProviders(<OrderRationaleSection />);
  await screen.findByRole('heading', { name: 'Order rationale' });
  fireEvent.click(pick('Live', 'Required'));
  expect(await screen.findByText("A new order without a written reason isn't sent.")).toBeInTheDocument();
  await waitFor(() => expect(updateTradingPermission).toHaveBeenCalledWith({ rationale_rule: 'required' }));
  expect(pick('Live', 'Required')).toHaveAttribute('aria-pressed', 'true');
  expect(pick('Paper', 'Optional')).toHaveAttribute('aria-pressed', 'true');
});

it('goes back to the stored rule when the server refuses', async () => {
  vi.mocked(updateTradingPermission).mockRejectedValue(new Error('500'));
  renderWithProviders(<OrderRationaleSection />);
  await screen.findByRole('heading', { name: 'Order rationale' });
  fireEvent.click(pick('Paper', 'Off'));
  await waitFor(() => expect(toast).toHaveBeenCalled());
  await waitFor(() => expect(pick('Paper', 'Optional')).toHaveAttribute('aria-pressed', 'true'));
});

it('keeps every pick made while another is saving, in the order picked', async () => {
  const sent: object[] = [];
  const answer: (() => void)[] = [];
  let kept = stored();
  vi.mocked(updateTradingPermission).mockImplementation((body) => new Promise((resolve) => {
    sent.push(body);
    answer.push(() => { kept = { ...kept, ...body } as TradingPermission; resolve(kept); });
  }));
  renderWithProviders(<OrderRationaleSection />);
  await screen.findByRole('heading', { name: 'Order rationale' });
  fireEvent.click(pick('Live', 'Required'));
  fireEvent.click(pick('Paper', 'Off'));
  fireEvent.click(pick('Live', 'Off'));
  await waitFor(() => expect(pick('Live', 'Off')).toHaveAttribute('aria-pressed', 'true'));
  expect(pick('Paper', 'Off')).toHaveAttribute('aria-pressed', 'true');
  for (const n of [0, 1, 2]) {
    await waitFor(() => expect(answer).toHaveLength(n + 1));
    answer[n]();
  }
  await waitFor(() => expect(kept).toMatchObject({ rationale_rule: 'off', paper_rationale_rule: 'off' }));
  expect(sent).toEqual([{ rationale_rule: 'required' }, { paper_rationale_rule: 'off' }, { rationale_rule: 'off' }]);
  expect(pick('Live', 'Off')).toHaveAttribute('aria-pressed', 'true');
});

it('is not drawn on a server that keeps no reason', async () => {
  vi.mocked(getTradingPermission).mockResolvedValue(stored({ rationale_rule: undefined, paper_rationale_rule: undefined }));
  const { container } = renderWithProviders(<OrderRationaleSection />);
  await waitFor(() => expect(getTradingPermission).toHaveBeenCalled());
  await new Promise((r) => setTimeout(r));
  expect(container.querySelector('section')).toBeNull();
});
