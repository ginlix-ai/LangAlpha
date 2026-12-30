/**
 * The account's speed for each kind of run: picking the one the server runs
 * unset deletes the key, and the line under the title claims only what the
 * default model's metadata says.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, within } from '@testing-library/react';
import type { ModelMetadataEntry } from '@/hooks/useFilteredModels';
import { SpeedSettings } from '../SpeedSettings';

const h = vi.hoisted(() => ({
  preferences: {} as Record<string, unknown>,
  meta: undefined as ModelMetadataEntry | undefined,
  background: undefined as ModelMetadataEntry | undefined,
  tier: 0,
  mutate: vi.fn(),
}));

vi.mock('@/hooks/usePreferences', () => ({ usePreferences: () => ({ preferences: h.preferences, isLoaded: true }) }));
vi.mock('@/hooks/useUpdatePreferences', () => ({ useUpdatePreferences: () => ({ mutate: h.mutate }) }));
vi.mock('@/hooks/useSlotDefaultModels', () => ({
  useDefaultModel: () => 'm1',
  useSlotDefaultModels: () => ({ default: 'm1', background: h.background ? 'm2' : 'm1' }),
}));
vi.mock('@/hooks/useTierAllows', () => ({ useTierAllows: () => (min: number) => h.tier >= min }));
vi.mock('@/hooks/useAllModels', () => ({
  useAllModels: () => ({ metadata: { ...(h.meta && { m1: h.meta }), ...(h.background && { m2: h.background }) }, payers: { m1: 'credits' } }),
}));

beforeEach(() => {
  h.preferences = {};
  h.meta = undefined;
  h.background = undefined;
  h.tier = 0;
  h.mutate.mockClear();
});

const row = (name: string) => within(screen.getByRole('group', { name }));
const pressed = (name: string) =>
  row(name).getAllByRole('button').filter((b) => b.getAttribute('aria-pressed') === 'true').map((b) => b.textContent);

describe('SpeedSettings', () => {
  it('offers each kind its own speeds, on what the server runs unset', () => {
    render(<SpeedSettings />);
    const options = (name: string) => row(name).getAllByRole('button').map((b) => b.textContent);
    expect(options('Chat')).toEqual(['Flex', 'Standard', 'Fast']);
    expect(options('Wakeups')).toEqual(['Same as chat', 'Flex', 'Standard', 'Fast']);
    expect(options('Automations')).toEqual(['Same as chat', 'Flex', 'Standard', 'Fast']);
    expect(options('Background work')).toEqual(['Flex', 'Standard']);
    expect(['Chat', 'Wakeups', 'Automations', 'Background work'].flatMap(pressed))
      .toEqual(['Standard', 'Same as chat', 'Standard', 'Standard']);
  });

  it('says when the model background work runs on has no Flex', () => {
    h.meta = { flex: { cost: 0.5 } } as ModelMetadataEntry;
    h.background = { display_name: 'Small' } as ModelMetadataEntry;
    const { rerender } = render(<SpeedSettings />);
    expect(screen.queryByText(/Small has no Flex/)).toBeNull();
    h.preferences = { model_preference: { background_speed: 'flex' } };
    rerender(<SpeedSettings />);
    expect(screen.getByText(/Small has no Flex/)).toBeInTheDocument();
  });

  it.each([
    ['Chat', 'speed', 'Fast', 'fast', 'Standard'],
    ['Wakeups', 'wakeup_speed', 'Standard', 'standard', 'Same as chat'],
    ['Automations', 'automation_speed', 'Same as chat', 'chat', 'Standard'],
    ['Background work', 'background_speed', 'Flex', 'flex', 'Standard'],
  ])('%s stores a pick, and deletes the key for its default', (name, field, pick, value, unset) => {
    h.preferences = { model_preference: { [field]: value } };
    render(<SpeedSettings />);
    expect(pressed(name)).toEqual([pick]);
    fireEvent.click(row(name).getByText(pick));
    expect(h.mutate).toHaveBeenLastCalledWith({ model_preference: { [field]: value } });
    fireEvent.click(row(name).getByText(unset));
    expect(h.mutate).toHaveBeenLastCalledWith({ model_preference: { [field]: null } });
  });

  const GENERAL = 'Fast answers sooner and costs more. Flex costs less and can take minutes longer.';
  it.each<[string, ModelMetadataEntry | undefined, string]>([
    ['a model with both', { display_name: 'M One', fast: { cost: 2.5 }, flex: { input_cost: 0.5 } },
      'On M One, Fast is 2.5× credits and Flex is 0.5× input price.'],
    ['a model without Flex', { display_name: 'M One', fast: { cost: 2 } },
      'On M One, Fast is 2× credits. It has no Flex, so work set to Flex runs at Standard.'],
    ['a speed of no stated cost', { display_name: 'M One', fast: {} },
      'M One has no Flex, so work set to Flex runs at Standard.'],
    ['a model with neither', { display_name: 'M One' },
      'M One has neither, so its work runs at Standard whatever you pick here.'],
    ['a speed off the plan', { display_name: 'M One', fast: { cost: 2, tier: 1 }, flex: { cost: 0.5 } },
      'On M One, Flex is 0.5× credits. Fast on M One needs a higher plan. Until then, work set to Fast runs at Standard.'],
    ['a model not read yet', undefined, ''],
  ])('says what is known of %s', (_case, meta, line) => {
    h.meta = meta;
    render(<SpeedSettings />);
    expect(screen.getByText(GENERAL).textContent).toBe(GENERAL + line);
  });
});
