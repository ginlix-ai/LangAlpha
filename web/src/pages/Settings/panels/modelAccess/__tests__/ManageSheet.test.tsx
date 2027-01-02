/**
 * The deployment's own key has no row of the user's, so removing it would
 * delete nothing and the row would come straight back: the sheet offers no
 * removal for it.
 */
import { describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { ConfiguredProvider } from '@/hooks/useConfiguredProviders';

vi.mock('@/components/modelAccess/useModelPicker', () => ({
  useModelPicker: () => ({ loading: false, saving: false }),
}));
vi.mock('@/components/modelAccess/ModelPicker', () => ({ ModelPickerList: () => null }));

vi.mock('@/components/modelAccess/SubscriptionSummary', () => ({ SubscriptionSummary: () => null }));
vi.mock('../ChatGPTComputer', () => ({ ChatGPTComputer: () => <span>Computer picker</span> }));

import { ManageSheet } from '../ManageSheet';

const key = (masked_key: string): ConfiguredProvider => ({
  provider: 'deepseek', display_name: 'DeepSeek', access_type: 'api_key', masked_key,
});

function removeButton(p: ConfiguredProvider) {
  renderWithProviders(
    <ManageSheet p={p} option={null} configured={[p]} onClose={() => {}} onRemove={() => {}} />,
  );
  return screen.queryByRole('button', { name: 'Remove key' });
}

describe('ManageSheet', () => {
  it.each([
    ['codex-oauth', true, true],
    ['codex-oauth', false, false],
    ['grok-oauth', true, false],
  ] as const)('shows the computer picker for %s with subscriptions allowed = %s: %s', (provider, allowed, shown) => {
    const p: ConfiguredProvider = { provider, display_name: provider, access_type: 'oauth' };
    renderWithProviders(
      <ManageSheet p={p} option={null} configured={[p]} allowChatGPTRelay={allowed} onClose={vi.fn()} onRemove={vi.fn()} />,
    );
    expect(!!screen.queryByText('Computer picker')).toBe(shown);
  });

  it('offers to remove a key the user saved', () => {
    expect(removeButton(key('sk-...7e48'))).not.toBeNull();
  });

  it("offers no removal for the deployment's own key", () => {
    expect(removeButton(key('(server)'))).toBeNull();
  });
});
