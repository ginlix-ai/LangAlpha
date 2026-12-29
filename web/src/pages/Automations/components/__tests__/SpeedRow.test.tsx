/** The line under an automation's speed says what will run: the account's own
 *  setting where the automation names none, and the model it runs on. */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import type { Speed } from '@/types/api';
import SpeedRow from '../SpeedRow';

const h = vi.hoisted(() => ({ model_preference: {} as Record<string, unknown> }));

vi.mock('@/hooks/usePreferences', () => ({
  usePreferences: () => ({ preferences: { model_preference: h.model_preference }, isLoaded: true }),
}));
vi.mock('@/hooks/useSlotDefaultModels', () => ({ useDefaultModel: () => 'both' }));
vi.mock('@/hooks/useTierAllows', () => ({ useTierAllows: () => () => true }));
vi.mock('@/hooks/useAllModels', () => ({
  useAllModels: () => ({
    metadata: {
      both: { display_name: 'M Both', fast: { cost: 2.5 }, flex: { input_cost: 0.5 } },
      quick: { display_name: 'M Quick', fast: { cost: 2 } },
    },
    payers: { both: 'own_key', quick: 'subscription:codex-oauth' },
  }),
}));

beforeEach(() => { h.model_preference = {}; });

const readout = (value: Speed | null, llmModel: string | null = null) => {
  const { container } = render(<SpeedRow value={value} onChange={vi.fn()} llmModel={llmModel} />);
  return container.querySelector('.automation-form-readout')?.textContent;
};

describe('SpeedRow', () => {
  it.each<[Speed | null, string | null, Record<string, unknown>, string]>([
    [null, null, {}, 'Your setting for automations: Standard.'],
    [null, null, { automation_speed: 'flex' }, 'Your setting for automations: Flex. Can take minutes longer.'],
    ['flex', null, {}, '0.5× input price on M Both. Can take minutes longer.'],
    [null, 'quick', { automation_speed: 'flex' }, 'Your setting for automations: Flex. M Quick has no Flex, so it runs at Standard.'],
    // Same as chat: the model's own speed, over the account's.
    [null, 'quick', { automation_speed: 'chat', speed: 'flex', profiles: { quick: { speed: 'fast' } } },
      'Your setting for automations: Same as chat (Fast). 2× usage on M Quick.'],
    ['standard', null, { automation_speed: 'fast' }, 'Always Standard, whatever Settings says.'],
    ['fast', null, {}, '2.5× price on M Both.'],
    ['flex', 'quick', {}, 'M Quick has no Flex, so it runs at Standard.'],
  ])('at %s on %s with %o', (value, model, prefs, line) => {
    h.model_preference = prefs;
    expect(readout(value, model)).toBe(line);
  });

  it('hands back null for From Settings', () => {
    const onChange = vi.fn();
    render(<SpeedRow value="fast" onChange={onChange} llmModel={null} />);
    fireEvent.click(screen.getByText('From Settings'));
    expect(onChange).toHaveBeenLastCalledWith(null);
    fireEvent.click(screen.getByText('Flex'));
    expect(onChange).toHaveBeenLastCalledWith('flex');
  });
});
