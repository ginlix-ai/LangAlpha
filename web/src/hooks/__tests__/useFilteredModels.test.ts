import { describe, it, expect } from 'vitest';
import {
  filterModelsByAccess,
  filterByPlatformTier,
  augmentPlatformWithLocal,
  buildConfiguredTypeMap,
  buildConfiguredSet,
  buildVisibleModels,
  dropMissingModels,
  gatewaySlug,
  planKeyHolders,
  withCustomModels,
} from '../useFilteredModels';
import type { ModelMetadataEntry } from '../useFilteredModels';
import { CLAUDE_CODE_CONNECTION } from '@/lib/claudeCode';
import type { ConfiguredProvider } from '../useConfiguredProviders';
import type { ProviderModelsData } from '@/components/model/types';
import type { PlatformModelsResponse } from '@/types/platform';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeProviderMap(
  entries: Record<string, string[]>,
): Record<string, ProviderModelsData> {
  const out: Record<string, ProviderModelsData> = {};
  for (const [key, models] of Object.entries(entries)) {
    out[key] = { models, display_name: key };
  }
  return out;
}

function makeConfigured(
  providers: ConfiguredProvider[],
): { configuredSet: Set<string>; configuredTypeMap: Map<string, string> } {
  return {
    configuredSet: new Set(providers.map((p) => p.provider)),
    configuredTypeMap: buildConfiguredTypeMap(providers),
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('filterModelsByAccess', () => {
  it('includes models with a direct provider match', () => {
    const providerMap = makeProviderMap({
      openai: ['gpt-4o', 'gpt-4o-mini'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', access_type: 'api_key' },
      'gpt-4o-mini': { provider: 'openai', access_type: 'api_key' },
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'openai', display_name: 'OpenAI', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    expect(result.openai?.models).toEqual(['gpt-4o', 'gpt-4o-mini']);
  });

  it('includes groupKey fallback when access_type matches and no own key required', () => {
    // DeepInfra models grouped under openrouter — same api_key, shares credentials
    const providerMap = makeProviderMap({
      openrouter: ['deepinfra-model-1'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'deepinfra-model-1': { provider: 'deepinfra', access_type: 'api_key' },
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'openrouter', display_name: 'OpenRouter', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    expect(result.openrouter?.models).toEqual(['deepinfra-model-1']);
  });

  it('excludes groupKey fallback when access_type differs (OAuth leak)', () => {
    // codex-oauth models grouped under openai — user only has api_key for openai
    const providerMap = makeProviderMap({
      openai: ['gpt-4o', 'gpt-5.4-oauth'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', access_type: 'api_key' },
      'gpt-5.4-oauth': { provider: 'codex-oauth', access_type: 'oauth' },
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'openai', display_name: 'OpenAI', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    // gpt-4o should be included (direct match), gpt-5.4-oauth excluded (different access_type)
    expect(result.openai?.models).toEqual(['gpt-4o']);
  });

  it('returns empty map when configuredSet is empty (zero keys = zero models)', () => {
    const providerMap = makeProviderMap({
      openai: ['gpt-4o'],
      anthropic: ['claude-sonnet'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai' },
      'claude-sonnet': { provider: 'anthropic' },
    };
    const configuredSet = new Set<string>();
    const configuredTypeMap = new Map<string, string>();

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    // Zero configured providers = zero visible models
    expect(Object.keys(result)).toEqual([]);
  });

  it('excludes models with no metadata entry', () => {
    const providerMap = makeProviderMap({
      openai: ['gpt-4o', 'unknown-model'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', access_type: 'api_key' },
      // 'unknown-model' has no metadata
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'openai', display_name: 'OpenAI', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    expect(result.openai?.models).toEqual(['gpt-4o']);
  });

  it('excludes groupKey fallback when access_type differs (coding_plan leak)', () => {
    // dashscope-coding models grouped under dashscope — user only has api_key
    const providerMap = makeProviderMap({
      dashscope: ['qwen3-turbo', 'qwen3.5-plus-coding'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'qwen3-turbo': { provider: 'dashscope', access_type: 'api_key' },
      'qwen3.5-plus-coding': { provider: 'dashscope-coding', access_type: 'coding_plan' },
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'dashscope', display_name: 'DashScope', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    expect(result.dashscope?.models).toEqual(['qwen3-turbo']);
  });

  it('excludes groupKey fallback when variant requires own key (regional variant)', () => {
    // z-ai-cn models grouped under z-ai — both api_key but different env_key
    const providerMap = makeProviderMap({
      'z-ai': ['glm-5.1', 'glm-5-turbo-cn'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'glm-5.1': { provider: 'z-ai', access_type: 'api_key' },
      'glm-5-turbo-cn': { provider: 'z-ai-cn', access_type: 'api_key', requires_own_key: 'true' },
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'z-ai', display_name: 'Zhipu AI', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    // glm-5.1 included (direct match), glm-5-turbo-cn excluded (requires own key)
    expect(result['z-ai']?.models).toEqual(['glm-5.1']);
  });

  it('includes model when metadata is missing access_type (defaults to api_key)', () => {
    const providerMap = makeProviderMap({
      openai: ['gpt-4o'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai' }, // no access_type field
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'openai', display_name: 'OpenAI', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    // Should include — access_type defaults to 'api_key', matches configured type
    expect(result.openai?.models).toEqual(['gpt-4o']);
  });

  it('always includes custom models (is_custom_model bypass)', () => {
    const providerMap = makeProviderMap({
      openai: ['gpt-4o'],
      'my-ollama': ['my-llama'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai' },
      'my-llama': { provider: 'my-ollama', is_custom_model: true },
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'openai', display_name: 'OpenAI', access_type: 'api_key' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    expect(result.openai?.models).toEqual(['gpt-4o']);
    expect(result['my-ollama']?.models).toEqual(['my-llama']);
  });

  it('custom models pass even with empty configuredSet', () => {
    const providerMap = makeProviderMap({
      openai: ['gpt-4o'],
      'my-ollama': ['my-llama'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai' },
      'my-llama': { provider: 'my-ollama', is_custom_model: true },
    };
    const configuredSet = new Set<string>();
    const configuredTypeMap = new Map<string, string>();

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    // Only custom model passes — no configured providers
    expect(result.openai).toBeUndefined();
    expect(result['my-ollama']?.models).toEqual(['my-llama']);
  });

  it('includes coding_plan model when coding_plan provider is configured', () => {
    const providerMap = makeProviderMap({
      dashscope: ['qwen3-turbo'],
      'dashscope-coding': ['qwen3.5-plus-coding'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'qwen3-turbo': { provider: 'dashscope', access_type: 'api_key' },
      'qwen3.5-plus-coding': { provider: 'dashscope-coding', access_type: 'coding_plan' },
    };
    const { configuredSet, configuredTypeMap } = makeConfigured([
      { provider: 'dashscope-coding', display_name: 'DashScope Coding', access_type: 'coding_plan' },
    ]);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);

    expect(result['dashscope-coding']?.models).toEqual(['qwen3.5-plus-coding']);
    expect(result.dashscope).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------
// filterByPlatformTier
// ---------------------------------------------------------------------------

function makePlatform(overrides: Partial<PlatformModelsResponse> = {}): PlatformModelsResponse {
  return {
    model_tier: 0,
    byok_providers: [],
    oauth_providers: [],
    ...overrides,
  };
}

describe('filterByPlatformTier', () => {
  it('passes all models through when platform is null', () => {
    const providerMap = makeProviderMap({ openai: ['gpt-4o'] });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', tier: 2 },
    };

    const result = filterByPlatformTier(providerMap, metadata, null);

    expect(result.openai?.models).toEqual(['gpt-4o']);
  });

  it('includes model when user tier >= model tier', () => {
    const providerMap = makeProviderMap({ openai: ['gpt-4o'] });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', tier: 1 },
    };

    const result = filterByPlatformTier(providerMap, metadata, makePlatform({ model_tier: 1 }));

    expect(result.openai?.models).toEqual(['gpt-4o']);
  });

  it('excludes model when user tier < model tier (locked)', () => {
    const providerMap = makeProviderMap({ openai: ['gpt-4o'] });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', tier: 2 },
    };

    const result = filterByPlatformTier(providerMap, metadata, makePlatform({ model_tier: 0 }));

    expect(result.openai).toBeUndefined();
  });

  it('includes model when user has BYOK for provider (regardless of tier)', () => {
    const providerMap = makeProviderMap({ openai: ['gpt-4o'] });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', tier: 2 },
    };

    const result = filterByPlatformTier(
      providerMap, metadata,
      makePlatform({ model_tier: 0, byok_providers: ['openai'] }),
    );

    expect(result.openai?.models).toEqual(['gpt-4o']);
  });

  it('includes model when user has OAuth for provider (regardless of tier)', () => {
    const providerMap = makeProviderMap({ anthropic: ['claude-sonnet'] });
    const metadata: Record<string, ModelMetadataEntry> = {
      'claude-sonnet': { provider: 'anthropic', tier: 2 },
    };

    const result = filterByPlatformTier(
      providerMap, metadata,
      makePlatform({ model_tier: 0, oauth_providers: ['anthropic'] }),
    );

    expect(result.anthropic?.models).toEqual(['claude-sonnet']);
  });

  it('excludes model with no tier and no BYOK/OAuth', () => {
    const providerMap = makeProviderMap({ openai: ['gpt-4o'] });
    const metadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai' }, // no tier field
    };

    const result = filterByPlatformTier(providerMap, metadata, makePlatform({ model_tier: 0 }));

    expect(result.openai).toBeUndefined();
  });

  it('always includes custom models (is_custom_model bypass)', () => {
    const providerMap = makeProviderMap({ 'my-ollama': ['my-llama'] });
    const metadata: Record<string, ModelMetadataEntry> = {
      'my-llama': { provider: 'my-ollama', is_custom_model: true },
    };

    const result = filterByPlatformTier(providerMap, metadata, makePlatform({ model_tier: 0 }));

    expect(result['my-ollama']?.models).toEqual(['my-llama']);
  });
});

// ---------------------------------------------------------------------------
// augmentPlatformWithLocal
// ---------------------------------------------------------------------------

describe('augmentPlatformWithLocal', () => {
  it('merges BYOK providers without duplicates', () => {
    const platform = makePlatform({ byok_providers: ['openai'] });
    const providers: ConfiguredProvider[] = [
      { provider: 'openai', display_name: 'OpenAI', access_type: 'api_key' },
      { provider: 'anthropic', display_name: 'Anthropic', access_type: 'api_key' },
    ];

    const result = augmentPlatformWithLocal(platform, providers, true);

    expect(result.byok_providers).toEqual(['openai', 'anthropic']);
    expect(result.oauth_providers).toEqual([]);
  });

  it('merges OAuth providers without duplicates', () => {
    const platform = makePlatform({ oauth_providers: ['codex-oauth'] });
    const providers: ConfiguredProvider[] = [
      { provider: 'codex-oauth', display_name: 'Codex', access_type: 'oauth' },
      { provider: 'grok-oauth', display_name: 'Grok', access_type: 'oauth' },
    ];

    const result = augmentPlatformWithLocal(platform, providers, true);

    expect(result.oauth_providers).toEqual(['codex-oauth', 'grok-oauth']);
  });

  it('adds no stored key while the BYOK switch is off, and OAuth connections still', () => {
    const platform = makePlatform();
    const providers: ConfiguredProvider[] = [
      { provider: 'anthropic', display_name: 'Anthropic', access_type: 'api_key' },
      { provider: 'codex-oauth', display_name: 'Codex', access_type: 'oauth' },
    ];

    const result = augmentPlatformWithLocal(platform, providers, false);

    expect(result.byok_providers).toEqual([]);
    expect(result.oauth_providers).toEqual(['codex-oauth']);
  });

  it('returns unchanged platform when no local providers', () => {
    const platform = makePlatform({ byok_providers: ['openai'], oauth_providers: ['codex-oauth'] });

    const result = augmentPlatformWithLocal(platform, [], true);

    expect(result.byok_providers).toEqual(['openai']);
    expect(result.oauth_providers).toEqual(['codex-oauth']);
  });
});

// ---------------------------------------------------------------------------
// buildVisibleModels
// ---------------------------------------------------------------------------

describe('buildVisibleModels', () => {
  it('OSS mode: filters by configured providers, custom models pass', () => {
    const rawApiModels = {
      openai: { models: ['gpt-4o'], display_name: 'OpenAI' },
      anthropic: { models: ['claude-sonnet'], display_name: 'Anthropic' },
    };
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai' },
      'claude-sonnet': { provider: 'anthropic' },
    };
    const customModels = [{ name: 'my-llama', model_id: 'my-llama', provider: 'ollama' }];
    const configuredProviders: ConfiguredProvider[] = [
      { provider: 'openai', display_name: 'OpenAI', access_type: 'api_key' },
    ];

    const result = buildVisibleModels(rawApiModels, rawMetadata, customModels, {}, null, configuredProviders);

    // openai passes (configured), anthropic filtered out, custom model passes
    expect(result.models.openai?.models).toEqual(['gpt-4o']);
    expect(result.models.anthropic).toBeUndefined();
    expect(result.models.ollama?.models).toEqual(['my-llama']);
    expect(result.metadata['my-llama']?.is_custom_model).toBe(true);
    expect(result.validModelNames).toEqual(new Set(['gpt-4o', 'my-llama']));
    // rawModels has all models (pre-filter)
    expect(result.rawModels.anthropic?.models).toEqual(['claude-sonnet']);
  });

  it('an empty reasoning block does not strand the entry\'s flat ladder', () => {
    // `{}` is truthy, so this side read the block as the whole declaration and
    // showed no effort selector for a model whose flat keys declare one. The
    // server reads the same entry through `reasoning_block`; the two have to
    // agree on what an empty block means or the UI offers a different ladder
    // than the turn runs.
    const customModels = [
      {
        name: 'my-gpt',
        model_id: 'gpt-4o',
        provider: 'openai',
        reasoning: {},
        reasoning_efforts: ['low', 'high'],
        reasoning_effort_default: 'high',
      },
    ];

    const result = buildVisibleModels({}, {}, customModels, {}, null, []);

    expect(result.metadata['my-gpt']?.reasoning_efforts).toEqual(['low', 'high']);
    expect(result.metadata['my-gpt']?.reasoning_effort_default).toBe('high');
  });

  it('variant bypass: parent-catalog model starred under variant shows under variant group', () => {
    // User has ``z-ai-coding`` configured (access_type=coding_plan). They
    // starred ``glm-5.1`` (a parent-catalog model, provider=z-ai) under the
    // variant in ModelPickStep, which writes ``{name:'glm-5.1', provider:
    // 'z-ai-coding'}`` to custom_models. The variant group must list it.
    //
    // Before the ``customPairs`` fix the variant entry was dropped by the
    // access_type mismatch (metadata.access_type='api_key' vs variant's
    // 'coding_plan'), so the user saw an empty group.
    const rawApiModels = {
      'z-ai': { models: ['glm-5.1', 'glm-5-turbo', 'glm-5v-turbo'], display_name: 'Zhipu AI' },
    };
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'glm-5.1': { provider: 'z-ai', access_type: 'api_key' },
      'glm-5-turbo': { provider: 'z-ai', access_type: 'api_key' },
      'glm-5v-turbo': { provider: 'z-ai', access_type: 'api_key' },
    };
    const customModels = [
      { name: 'glm-5.1', model_id: 'glm-5.1', provider: 'z-ai-coding' },
      { name: 'glm-5-turbo', model_id: 'glm-5-turbo', provider: 'z-ai-coding' },
    ];
    const configuredProviders: ConfiguredProvider[] = [
      { provider: 'z-ai-coding', display_name: 'Zhipu AI', access_type: 'coding_plan' },
    ];

    const result = buildVisibleModels(rawApiModels, rawMetadata, customModels, {}, null, configuredProviders);

    expect(result.models['z-ai-coding']?.models?.sort()).toEqual(['glm-5.1', 'glm-5-turbo'].sort());
    // Parent group stays hidden — the user didn't configure z-ai itself.
    expect(result.models['z-ai']).toBeUndefined();
    expect(result.validModelNames.has('glm-5.1')).toBe(true);
    expect(result.validModelNames.has('glm-5-turbo')).toBe(true);
    // Unstarred parent model stays gone.
    expect(result.validModelNames.has('glm-5v-turbo')).toBe(false);
  });

  it('shadow hide: a custom_models entry shadowing a built-in name removes the built-in from other groups', () => {
    // The runtime resolver's classify_model returns CUSTOM first whenever a
    // user's custom_models entry shares a name with a built-in
    // (src/server/handlers/chat/llm_config.py:455-483). The built-in path
    // becomes unreachable, so showing the built-in row in the picker is
    // misleading. This test pins the UI behavior: the shadowed row is
    // dropped from the parent group, and only the custom-pair owner shows.
    const rawApiModels = {
      'parent-prov': { models: ['model-shared', 'model-other'], display_name: 'Parent' },
    };
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'model-shared': { provider: 'parent-prov', tier: 1 },
      'model-other': { provider: 'parent-prov' },
    };
    const customModels = [
      { name: 'model-shared', model_id: 'model-shared', provider: 'byok-variant' },
    ];
    const platform = makePlatform({
      model_tier: 1,
      byok_providers: ['byok-variant'],
    });

    const result = buildVisibleModels(rawApiModels, rawMetadata, customModels, {}, platform, []);

    // model-shared must NOT appear under its parent group — the custom
    // shadow makes that row functionally unreachable.
    expect(result.models['parent-prov']?.models ?? []).not.toContain('model-shared');
    // model-shared lives only under the custom-pair owner.
    expect(result.models['byok-variant']?.models).toEqual(['model-shared']);
    // rawModels keeps the pre-shadow snapshot so ModelPickStep still shows
    // the built-in under the parent catalog when configuring it directly.
    expect(result.rawModels['parent-prov']?.models).toContain('model-shared');
    // customPairs is exposed so the badge map can render "byok" instead
    // of "platform" for shadowing rows.
    expect(result.customPairs.has('byok-variant::model-shared')).toBe(true);
  });

  it('a shadowing custom entry is labeled by its own name, not the built-in it shadows', () => {
    // The custom form's name is the label its author typed, and the entry may
    // route to a different model_id than the built-in whose name it took, so
    // the built-in's display_name must not follow it. What the model declares
    // about itself still carries over.
    const rawApiModels = {
      'parent-prov': { models: ['model-shared', 'model-other'], display_name: 'Parent' },
    };
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'model-shared': { provider: 'parent-prov', display_name: 'Model Shared', prompt_guidance: 'lean' },
      'model-other': { provider: 'parent-prov', display_name: 'Model Other' },
    };
    const customModels = [
      { name: 'model-shared', model_id: 'another-upstream-model', provider: 'byok-variant' },
    ];

    const result = buildVisibleModels(rawApiModels, rawMetadata, customModels, {}, null, []);

    expect(result.metadata['model-shared'].display_name).toBeUndefined();
    expect(result.metadata['model-shared'].prompt_guidance).toBe('lean');
    expect(result.metadata['model-other'].display_name).toBe('Model Other');
    // The API payload the metadata was copied from keeps its label.
    expect(rawMetadata['model-shared'].display_name).toBe('Model Shared');
  });

  it('a shadowing custom entry offers no provider compaction', () => {
    // The server compacts natively only on a client carrying the manifest's
    // own request settings, which a custom entry never inherits, so the
    // settings must not offer a choice that does nothing.
    const rawApiModels = { 'parent-prov': { models: ['model-shared'], display_name: 'Parent' } };
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'model-shared': { provider: 'parent-prov', native_compaction: 'anthropic', fast: { cost: 2.5 }, prompt_guidance: 'lean' },
    };
    const customModels = [{ name: 'model-shared', model_id: 'model-shared', provider: 'byok-variant' }];

    const result = buildVisibleModels(rawApiModels, rawMetadata, customModels, {}, null, []);

    expect(result.metadata['model-shared'].native_compaction).toBeUndefined();
    expect(result.metadata['model-shared'].fast).toBeUndefined();
    expect(result.metadata['model-shared'].prompt_guidance).toBe('lean');
  });

  it("keeps a shadowed model's list price only on the provider it is the price of", () => {
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'model-shared': { provider: 'parent-prov', pricing: { input: 2, output: 10 }, task_cost_estimate: 1 },
    };
    const on = (provider: string) =>
      withCustomModels(rawMetadata, [{ name: 'model-shared', model_id: 'model-shared', provider }], () => undefined)['model-shared'];

    expect(on('byok-variant').pricing).toBeUndefined();
    expect(on('byok-variant').task_cost_estimate).toBeUndefined();
    expect(on('parent-prov').pricing).toEqual({ input: 2, output: 10 });
    expect(on('parent-prov').task_cost_estimate).toBe(1);
  });

  it("keeps a shadowed model's measured cost per task only on the provider it was measured on", () => {
    const measured = { medium: { value: 1.4, measured: true } };
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'model-shared': { provider: 'parent-prov', task_cost: measured },
    };
    const on = (provider: string) =>
      withCustomModels(rawMetadata, [{ name: 'model-shared', model_id: 'model-shared', provider }], () => undefined)['model-shared'];

    expect(on('byok-variant').task_cost).toBeUndefined();
    expect(on('parent-prov').task_cost).toEqual(measured);
  });

  it("keeps no cost of a shadowed model for another model id on its provider", () => {
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'model-shared': {
        provider: 'parent-prov',
        pricing: { input: 2, output: 10 },
        task_cost: { medium: { value: 1.4, measured: true } },
        task_cost_estimate: 1,
      },
    };
    const entry = withCustomModels(
      rawMetadata,
      [{ name: 'model-shared', model_id: 'another-model', provider: 'parent-prov' }],
      () => undefined,
    )['model-shared'];

    expect(entry.pricing).toBeUndefined();
    expect(entry.task_cost).toBeUndefined();
    expect(entry.task_cost_estimate).toBeUndefined();
  });

  it('takes no speed from the built-in it shadows, and has Fast on the ChatGPT sign-in', () => {
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'model-shared': { provider: 'parent-prov', fast: { cost: 2.5 }, flex: { cost: 0.5 } },
    };
    const entry = (sdk: string) => withCustomModels(
      rawMetadata, [{ name: 'model-shared', model_id: 'model-shared', provider: 'parent-prov' }], () => sdk,
    )['model-shared'];
    expect(entry('openai')).not.toHaveProperty('fast');
    expect(entry('openai')).not.toHaveProperty('flex');
    // What it spends of the plan is not known, so none is claimed.
    expect(entry('codex')).toMatchObject({ fast: {} });
    expect(entry('codex').fast).toEqual({});
    expect(entry('codex')).not.toHaveProperty('flex');
  });

  it('platform mode: filters by tier, custom models pass', () => {
    const rawApiModels = {
      openai: { models: ['gpt-4o', 'gpt-4o-mini'], display_name: 'OpenAI' },
    };
    const rawMetadata: Record<string, ModelMetadataEntry> = {
      'gpt-4o': { provider: 'openai', tier: 2 },
      'gpt-4o-mini': { provider: 'openai', tier: 0 },
    };
    const customModels = [{ name: 'my-model', model_id: 'my-model', provider: 'custom-prov' }];
    const platform = makePlatform({ model_tier: 0 });

    const result = buildVisibleModels(rawApiModels, rawMetadata, customModels, {}, platform, []);

    // gpt-4o locked (tier 2 > user tier 0), gpt-4o-mini accessible
    expect(result.models.openai?.models).toEqual(['gpt-4o-mini']);
    expect(result.models['custom-prov']?.models).toEqual(['my-model']);
    expect(result.validModelNames.has('gpt-4o')).toBe(false);
    expect(result.validModelNames.has('gpt-4o-mini')).toBe(true);
    expect(result.validModelNames.has('my-model')).toBe(true);
  });
});

describe('withCustomModels on a gateway pick', () => {
  const raw: Record<string, ModelMetadataEntry> = {
    'glm-5.3': { provider: 'z-ai', prompt_guidance: 'lean', compaction_profile: 'expansive', display_name: 'GLM 5.3' },
  };
  const gateway = { routes: ['gw', 'gw-chat'], models: { 'glm-5-3': 'glm-5.3' }, borrows: { gw: ['glm-5.3'] } };
  const pick = { name: 'gw/glm-5.3', model_id: 'z-ai/glm-5.3:free', provider: 'gw-chat' };

  it('reads an id as the server does', () => {
    expect(gatewaySlug('anthropic/claude-sonnet-5.5:beta')).toBe('claude-sonnet-5-5');
    expect(gatewaySlug('GLM-5.3')).toBe('glm-5-3');
    expect(gatewaySlug('accounts/fireworks/models/kimi-k3p1-pro')).toBe('kimi-k3-1-pro');
    expect(gatewaySlug('deepseek-pro')).toBe('deepseek-pro');
  });

  it("takes the matched built-in's tuning defaults, on its own provider", () => {
    const entry = withCustomModels(raw, [pick], () => 'glm', gateway)[pick.name];
    expect(entry).toMatchObject({ provider: 'gw-chat', is_custom_model: true, prompt_guidance: 'lean', compaction_profile: 'expansive' });
    expect(entry.display_name).toBeUndefined();
  });

  it("takes the built-in's effort ladder only on a route the server says carries it", () => {
    const meta = { 'glm-5.3': { ...raw['glm-5.3'], reasoning_efforts: ['low', 'high'], reasoning_effort_default: 'high' } };
    const on = (provider: string) => withCustomModels(meta, [{ ...pick, provider }], () => 'glm', gateway)[pick.name];
    expect(on('gw')).toMatchObject({ reasoning_efforts: ['low', 'high'], reasoning_effort_default: 'high' });
    expect(on('gw-chat').reasoning_efforts).toBeUndefined();
  });

  it('leaves an entry on any other provider, and one declaring its own, as they are', () => {
    const own = withCustomModels(raw, [{ ...pick, provider: 'other' }], () => 'openai', gateway)[pick.name];
    expect(own.prompt_guidance).toBeUndefined();
    const declared = withCustomModels(raw, [{ ...pick, prompt_guidance: 'detailed' }], () => 'glm', gateway)[pick.name];
    expect(declared.prompt_guidance).toBe('detailed');
  });
});

// ---------------------------------------------------------------------------
// Variant isolation — configuring a coding-plan variant does NOT unlock the
// parent brand's catalog. Variant keys and endpoints are distinct from the
// parent's, so promoting the brand would show models the backend can't route.
// ---------------------------------------------------------------------------

describe('variant isolation (no brand_key promotion)', () => {
  it('buildConfiguredSet excludes brand_key for variant entries', () => {
    const set = buildConfiguredSet([
      {
        provider: 'z-ai-coding',
        display_name: 'Zhipu AI',
        access_type: 'coding_plan',
        brand_key: 'z-ai',
      },
    ]);
    expect(set.has('z-ai-coding')).toBe(true);
    expect(set.has('z-ai')).toBe(false);
  });

  it('buildConfiguredTypeMap does not register brand_key', () => {
    const map = buildConfiguredTypeMap([
      {
        provider: 'z-ai-coding',
        display_name: 'Zhipu AI',
        access_type: 'coding_plan',
        brand_key: 'z-ai',
      },
    ]);
    expect(map.get('z-ai-coding')).toBe('coding_plan');
    expect(map.has('z-ai')).toBe(false);
  });

  it('filterModelsByAccess hides the parent brand catalog when only a variant is configured', () => {
    const providerMap = makeProviderMap({
      'z-ai': ['glm-5.1', 'glm-5v-turbo'],
    });
    const metadata: Record<string, ModelMetadataEntry> = {
      'glm-5.1': { provider: 'z-ai', access_type: 'api_key' },
      'glm-5v-turbo': { provider: 'z-ai', access_type: 'api_key' },
    };
    const providers: ConfiguredProvider[] = [
      {
        provider: 'z-ai-coding',
        display_name: 'Zhipu AI',
        access_type: 'coding_plan',
        brand_key: 'z-ai',
      },
    ];
    const configuredSet = buildConfiguredSet(providers);
    const configuredTypeMap = buildConfiguredTypeMap(providers);

    const result = filterModelsByAccess(providerMap, metadata, configuredSet, configuredTypeMap);
    // Only z-ai-coding is configured. Brand models (provider=z-ai) must not
    // appear — the user has no z-ai key and the coding-plan key routes to a
    // different endpoint.
    expect(result['z-ai']).toBeUndefined();
  });

  it('augmentPlatformWithLocal does not promote brand_key', () => {
    const platform: PlatformModelsResponse = {
      tier: 0,
      model_tier: 0,
      byok_providers: [],
      oauth_providers: [],
    } as unknown as PlatformModelsResponse;
    const augmented = augmentPlatformWithLocal(platform, [
      {
        provider: 'z-ai-coding',
        display_name: 'Zhipu AI',
        access_type: 'coding_plan',
        brand_key: 'z-ai',
      },
    ], true);
    expect(augmented.byok_providers).toContain('z-ai-coding');
    expect(augmented.byok_providers).not.toContain('z-ai');
  });
});

// ---------------------------------------------------------------------------
// oauth_plans gate (buildVisibleModels step 3b)
// ---------------------------------------------------------------------------

describe('oauth_plans gate', () => {
  const rawApiModels = {
    openai: { models: ['gpt-5.3-codex-spark-oauth', 'gpt-5.6-sol-oauth'], display_name: 'OpenAI' },
  };
  const rawMetadata: Record<string, ModelMetadataEntry> = {
    'gpt-5.3-codex-spark-oauth': {
      provider: 'codex-oauth',
      access_type: 'oauth',
      oauth_plans: ['pro', 'prolite'],
    },
    'gpt-5.6-sol-oauth': { provider: 'codex-oauth', access_type: 'oauth' },
  };
  const codexConnected = (planType: string | null): ConfiguredProvider[] => [
    {
      provider: 'codex-oauth',
      display_name: 'ChatGPT Codex',
      access_type: 'oauth',
      plan_type: planType,
    },
  ];

  it('hides a plan-gated model when the connected plan is not allowed', () => {
    const result = buildVisibleModels(rawApiModels, rawMetadata, [], {}, null, codexConnected('team'));
    expect(result.models.openai?.models).toEqual(['gpt-5.6-sol-oauth']);
  });

  it('keeps a plan-gated model when the connected plan is allowed (case-insensitive)', () => {
    const result = buildVisibleModels(rawApiModels, rawMetadata, [], {}, null, codexConnected('Prolite'));
    expect(result.models.openai?.models).toEqual(['gpt-5.3-codex-spark-oauth', 'gpt-5.6-sol-oauth']);
  });

  it('fails open when the connected plan is unknown', () => {
    const result = buildVisibleModels(rawApiModels, rawMetadata, [], {}, null, codexConnected(null));
    expect(result.models.openai?.models).toEqual(['gpt-5.3-codex-spark-oauth', 'gpt-5.6-sol-oauth']);
  });

  it('applies the gate in platform mode too', () => {
    const platform = {
      tier: 0,
      model_tier: 0,
      byok_providers: [],
      oauth_providers: ['codex-oauth'],
    } as unknown as PlatformModelsResponse;
    const result = buildVisibleModels(rawApiModels, rawMetadata, [], {}, platform, codexConnected('team'));
    expect(result.models.openai?.models).toEqual(['gpt-5.6-sol-oauth']);
  });
});

// ---------------------------------------------------------------------------
// Claude Code — listed only while the server runs it for the user
// ---------------------------------------------------------------------------

describe('Claude Code models', () => {
  const rawApiModels = {
    anthropic: { models: ['claude-x'], display_name: 'Anthropic' },
    'claude-code': { models: ['claude-x-code'], display_name: 'Claude Code' },
  };
  const rawMetadata: Record<string, ModelMetadataEntry> = {
    'claude-x': { provider: 'anthropic', access_type: 'api_key', tier: 0 },
    'claude-x-code': { provider: 'claude-code', sdk: 'claude-code', access_type: 'oauth' },
  };
  const anthropicKey: ConfiguredProvider = { provider: 'anthropic', display_name: 'Anthropic', access_type: 'api_key' };
  const platform = { tier: 0, model_tier: 0, byok_providers: [], oauth_providers: [] } as unknown as PlatformModelsResponse;

  // Listed or not, each stays in the catalog: a thread may hold one, and only
  // the server says whether it can run now.
  it('lists none while the server does not run Claude Code for the user, but keeps them in the catalog', () => {
    for (const plan of [null, platform]) {
      const result = buildVisibleModels(rawApiModels, rawMetadata, [], {}, plan, [anthropicKey]);
      expect(result.models.anthropic?.models).toEqual(['claude-x']);
      expect(result.models['claude-code']?.models ?? []).toEqual([]);
      expect(result.validModelNames.has('claude-x-code')).toBe(false);
      expect(result.rawModels['claude-code']?.models).toEqual(['claude-x-code']);
    }
  });

  // Listed, it counts as a connection of its own: no key or sign-in of the
  // user's is asked for.
  it('lists them as a provider of their own while it does, through either access filter', () => {
    for (const plan of [null, platform]) {
      const access = [anthropicKey, CLAUDE_CODE_CONNECTION];
      const result = buildVisibleModels(rawApiModels, rawMetadata, [], {}, plan && augmentPlatformWithLocal(plan, access, false), access);
      expect(result.models.anthropic?.models).toEqual(['claude-x']);
      expect(result.models['claude-code']?.models).toEqual(['claude-x-code']);
    }
  });
});

// ---------------------------------------------------------------------------
// dropMissingModels — a connection's own list hides what it cannot run
// ---------------------------------------------------------------------------

describe('dropMissingModels', () => {
  const metadata: Record<string, ModelMetadataEntry> = {
    'gpt-a': { provider: 'codex-oauth', access_type: 'oauth' },
    'gpt-spark': { provider: 'codex-oauth', access_type: 'oauth' },
    'sonnet': { provider: 'anthropic', access_type: 'api_key' },
    'mine': { provider: 'codex-oauth', is_custom_model: true },
  };
  const map = makeProviderMap({ 'codex-oauth': ['gpt-a', 'gpt-spark', 'mine'], anthropic: ['sonnet'] });

  it('hides the missing models of a provider whose list was read', () => {
    const out = dropMissingModels(map, metadata, new Map([['codex-oauth', new Set(['gpt-spark'])]]));
    expect(out['codex-oauth'].models).toEqual(['gpt-a', 'mine']);
    expect(out.anthropic.models).toEqual(['sonnet']);
  });

  it('changes nothing when no list was read (fail open)', () => {
    expect(dropMissingModels(map, metadata, new Map())).toBe(map);
  });

  it("keeps a model the user added, and a group-scoped custom pair, whatever the list says", () => {
    const missing = new Map([['codex-oauth', new Set(['mine', 'gpt-a'])]]);
    const pairs = new Set(['codex-oauth::gpt-a']);
    expect(dropMissingModels(map, metadata, missing, pairs)['codex-oauth'].models).toEqual(['gpt-a', 'gpt-spark', 'mine']);
  });

  it('runs inside buildVisibleModels, after the custom merge', () => {
    const configured = [{ provider: 'codex-oauth', display_name: 'ChatGPT', access_type: 'oauth' as const }];
    const result = buildVisibleModels(
      { 'codex-oauth': { models: ['gpt-a', 'gpt-spark'] } },
      metadata,
      [],
      {},
      null,
      configured,
      new Map([['codex-oauth', new Set(['gpt-spark'])]]),
    );
    expect(result.models['codex-oauth'].models).toEqual(['gpt-a']);
    // The pre-filter snapshot still carries it, for the screens that list the whole manifest.
    expect(result.rawModels['codex-oauth'].models).toContain('gpt-spark');
  });

  it("drops a brand's model picked under a plan once the plan's own list stops serving it", () => {
    // The pick is saved as an entry naming the plan, only so the plan's key
    // runs it; it is the same model, so the plan's list still decides. One the
    // user described under the same name, as another model, stays theirs.
    const meta: Record<string, ModelMetadataEntry> = { 'glm-x': { provider: 'z-ai', model_id: 'glm-x' } };
    const configured = [{ provider: 'z-ai-coding', display_name: 'GLM Coding', access_type: 'coding_plan' as const }];
    const missing = new Map([['z-ai-coding', new Set(['glm-x'])]]);
    const build = (model_id: string) => buildVisibleModels(
      {}, meta, [{ name: 'glm-x', model_id, provider: 'z-ai-coding' }], {}, null, configured, missing,
    );
    expect(build('glm-x').models['z-ai-coding']?.models ?? []).toEqual([]);
    expect(build('glm-x-house').models['z-ai-coding']?.models).toEqual(['glm-x']);
  });
});

describe('planKeyHolders', () => {
  const cn = { provider: 'plan-cn', display_name: 'Plan', access_type: 'coding_plan' as const };
  const brandKey = { provider: 'brand', display_name: 'Brand', access_type: 'api_key' as const };
  const candidates = {
    plan: { slugs: ['plan', 'plan-cn'], shared: ['plan-cn'] },
    'brand-x': { slugs: ['brand-x', 'brand'], shared: ['brand'] },
    'plan-cn': { slugs: ['plan-cn', 'plan'], shared: ['plan'] },
  };

  it("maps a plan slug to the connection holding the plan's key under another slug", () => {
    expect([...planKeyHolders([cn, brandKey], candidates)]).toEqual([['plan', cn]]);
  });

  it('maps nothing the user holds a key under itself', () => {
    const intl = { ...cn, provider: 'plan' };
    expect(planKeyHolders([cn, intl], candidates).size).toBe(0);
  });
});
