import { render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { describe, it, expect, vi } from 'vitest';
import { PerModelMatrix } from '../PerModelMatrix';
import { queryKeys } from '@/lib/queryKeys';
import type { ModelMetadataEntry } from '@/hooks/useFilteredModels';

/**
 * A tuning cell has to name what "Default" resolves to, and it reads that off
 * the preferences cache the same way the server reads the stored row. These pin
 * the three layers in order: the model's own answer, the account value that
 * outranks it, and the fail-safe when neither declares one.
 */

vi.mock('@/api/user', () => ({
  getPreferences: vi.fn(async () => ({})),
  updatePreferences: vi.fn(async () => ({})),
}));

const profilesCatalog = {
  aggressive: { token_threshold: 100000 },
  moderate: { token_threshold: 130000 },
  extended: { token_threshold: 200000 },
  economy: { token_threshold: 250000 },
  relaxed: { token_threshold: 300000 },
  spacious: { token_threshold: 400000 },
  expansive: { token_threshold: 500000 },
  maximal: { token_threshold: 750000 },
};

const metadata: Record<string, ModelMetadataEntry> = {
  'wide-model': { provider: 'p', compaction_profile: 'relaxed' },
  'narrow-model': { provider: 'p', compaction_profile: 'moderate' },
  'unknown-window': { provider: 'p' },
  'lean-model': { provider: 'p', prompt_guidance: 'lean' },
  'native-claude': { provider: 'p', native_compaction: 'anthropic' },
  'native-gpt': { provider: 'p', native_compaction: 'openai' },
  'quick-model': { provider: 'p', fast: { cost: 2.5 } },
  'three-speeds': { provider: 'p', fast: { cost: 2.5 }, flex: { input_cost: 0.5 } },
};

/** A row only appears for a model that already carries some override, so give
 *  each one an unrelated setting and leave the cell under test inheriting. */
const PROFILES = Object.fromEntries(
  Object.keys(metadata).map((m) => [m, { reasoning_effort: 'high' }]),
);

function renderMatrix(
  account: Record<string, unknown> = {},
  over: {
    validModelNames?: Set<string>;
    profiles?: Record<string, Record<string, unknown>>;
    providerCompaction?: boolean;
  } = {},
) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: Infinity } },
  });
  queryClient.setQueryData(queryKeys.user.preferences(), {
    model_preference: { ...account, profiles: { ...PROFILES, ...over.profiles } },
  });
  queryClient.setQueryData(queryKeys.features.list(), { features: [
    { key: 'provider_compaction', enabled: over.providerCompaction ?? true },
  ] });
  return render(
    <QueryClientProvider client={queryClient}>
      <PerModelMatrix
        metadata={metadata}
        validModelNames={over.validModelNames ?? new Set(Object.keys(metadata))}
        compactionProfiles={profilesCatalog}
      />
    </QueryClientProvider>,
  );
}

/** The placeholder option (value "") is the "what do I get if I leave this
 *  alone" surface; the other options are the override list and always present. */
const inheritedLabel = (model: string, column: string) => {
  const cell = screen.getByLabelText(`${model} ${column}`) as HTMLSelectElement;
  return [...cell.options].find((o) => o.value === '')?.textContent ?? '';
};

describe('PerModelMatrix context cell', () => {
  it('names the preset each model derives, rather than a bare Default', () => {
    renderMatrix();
    expect(inheritedLabel('wide-model', 'Context')).toBe('Default (Relaxed)');
    expect(inheritedLabel('narrow-model', 'Context')).toBe('Default (Moderate)');
  });

  it('stays a bare Default when the model declares no window', () => {
    renderMatrix();
    expect(inheritedLabel('unknown-window', 'Context')).toBe('Default');
  });

  it('lets the account default outrank what the model derives', () => {
    renderMatrix({ compaction_profile: 'aggressive' });
    expect(inheritedLabel('wide-model', 'Context')).toBe('Default (Aggressive)');
  });
});

describe('PerModelMatrix guidance cell', () => {
  it('names the level the model declares for itself', () => {
    renderMatrix();
    expect(inheritedLabel('lean-model', 'Guidance')).toBe('Default (Concise)');
  });

  it('falls back to the server fail-safe when nobody declares one', () => {
    renderMatrix();
    expect(inheritedLabel('wide-model', 'Guidance')).toBe('Default (Thorough)');
  });

  it('lets the account default outrank the model declaration', () => {
    renderMatrix({ prompt_guidance: 'lean' });
    expect(inheritedLabel('wide-model', 'Guidance')).toBe('Default (Concise)');
  });
});

describe('PerModelMatrix speed cell', () => {
  const options = (model: string) =>
    [...(screen.getByLabelText(`${model} Speed`) as HTMLSelectElement).options].map((o) => o.textContent);

  it('lists the speeds the model has, with what each costs before it is picked', () => {
    renderMatrix({ speed: 'fast' });
    expect(options('quick-model')).toEqual(['Default (Fast · 2.5×)', 'Standard', 'Fast · 2.5×']);
    expect(options('three-speeds')).toEqual(['Default (Fast · 2.5×)', 'Flex · 0.5× input price', 'Standard', 'Fast · 2.5×']);
    expect(screen.queryByLabelText('wide-model Speed')).toBeNull();
  });

  it('names Standard as the default where the model lacks the speed chats run', () => {
    renderMatrix({ speed: 'flex' });
    expect(options('quick-model')[0]).toBe('Default (Standard)');
    expect(options('three-speeds')[0]).toBe('Default (Flex · 0.5× input price)');
  });

  it('keeps a stored speed the model lacks on the list, so it can be cleared', () => {
    renderMatrix({}, { profiles: { 'wide-model': { speed: 'fast' } } });
    expect(options('wide-model')).toEqual(['Default (Standard)', 'Fast']);
  });
});

describe('PerModelMatrix rows', () => {
  it('keeps an unreachable profile on screen, inert but resettable', () => {
    // Hiding it left overrides the user could neither see nor clear, and
    // nothing scrubs them: the server sweep only fires on an unresolvable
    // *selected* model, so a profile on its own never reaches it. They are
    // live again the moment the model is, which is why the row cannot just
    // disappear. Its cells have no ladder to offer, so it states that and
    // keeps only the reset.
    renderMatrix({}, { validModelNames: new Set(['wide-model']) });
    expect(screen.getByText('wide-model')).toBeTruthy();
    expect(screen.getByText('narrow-model')).toBeTruthy();
    expect(screen.getByLabelText('Remove overrides narrow-model')).toBeTruthy();
    expect(screen.queryByLabelText('narrow-model Effort')).toBeNull();
    // The reachable row still renders its controls.
    expect(screen.getByLabelText('wide-model Effort')).toBeTruthy();
  });
});

describe('PerModelMatrix provider compaction cell', () => {
  const column = 'Provider compaction';

  it('appears only for a model whose provider can compact for it', () => {
    renderMatrix();
    expect(screen.getByLabelText(`native-claude ${column}`)).toBeTruthy();
    expect(screen.getByLabelText(`native-gpt ${column}`)).toBeTruthy();
    expect(screen.queryByLabelText(`wide-model ${column}`)).toBeNull();
  });

  it('names the default: on for every provider', () => {
    renderMatrix();
    expect(inheritedLabel('native-claude', column)).toBe('Default (On)');
    expect(inheritedLabel('native-gpt', column)).toBe('Default (On)');
  });

  it('lets the account value outrank the default', () => {
    renderMatrix({ native_compaction: false });
    expect(inheritedLabel('native-gpt', column)).toBe('Default (Off)');
  });

  it('shows the per-model choice over both', () => {
    renderMatrix(
      { native_compaction: true },
      { profiles: { 'native-claude': { native_compaction: false } } },
    );
    expect((screen.getByLabelText(`native-claude ${column}`) as HTMLSelectElement).value).toBe('off');
  });

  it('is hidden while the provider_compaction feature is off', () => {
    renderMatrix({}, { providerCompaction: false });
    expect(screen.queryByText(column)).toBeNull();
    expect(screen.queryByLabelText(`native-claude ${column}`)).toBeNull();
    expect(screen.queryByText(/Claude summarizes the conversation itself/)).toBeNull();
  });

  it('states the trade-off of each provider a reachable row takes, once', () => {
    renderMatrix({}, { validModelNames: new Set(['native-claude', 'wide-model']) });
    expect(screen.getByText(/Claude summarizes the conversation itself/)).toBeTruthy();
    expect(screen.queryByText(/OpenAI compacts the conversation/)).toBeNull();
  });
});
