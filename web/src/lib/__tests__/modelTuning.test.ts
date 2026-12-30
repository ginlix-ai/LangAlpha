// @vitest-environment node
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { describe, expect, it } from 'vitest';

import i18n from '@/i18n';
import { EFFORT_ORDER, TUNING_FIELDS, offeredSpeeds, offersPersistent, persistentClosed, turnModelsOf, resolveEffort, resolveTuning, resolveTuningField, runSpeed, speedCostText, speedOffPlan } from '@/lib/modelTuning';
import type { ModelProfile, TuningField } from '@/lib/modelTuning';
import type { Speed } from '@/types/api';

/**
 * `resolveEffort` mirrors `ModelConfig.resolve_reasoning_effort`, which decides
 * the level the server actually runs. Nothing but this file stops the two from
 * drifting, so both read one table: change the rule on either side and the
 * other's suite fails, instead of the UI quietly naming a level that is not
 * what the request uses.
 */
type ClampContract = {
  levels: string[];
  cases: { ladder: string[]; requested: string; expected: string | null }[];
};

const FIXTURES = resolve(dirname(fileURLToPath(import.meta.url)), '__fixtures__');
const read = <T,>(name: string): T => JSON.parse(readFileSync(resolve(FIXTURES, name), 'utf-8'));

const contract: ClampContract = read('reasoning_clamp.json');

describe('resolveEffort honors the shared clamp contract', () => {
  it('orders levels the same way REASONING_LEVELS does', () => {
    expect([...EFFORT_ORDER]).toEqual(contract.levels);
  });

  it.each(contract.cases)(
    'ladder [$ladder] asked for $requested runs $expected',
    ({ ladder, requested, expected }) => {
      expect(resolveEffort(requested, ladder)).toBe(expected);
    },
  );
});

/**
 * `resolveTuningField` mirrors `resolve_tuning_field`, which decides whose
 * value a turn runs. Same story as the clamp above: the two read one table, so
 * a change on either side fails the other's suite rather than leaving the
 * composer naming a setting the server will not use.
 */
type PrecedenceContract = {
  fields: TuningField[];
  cases: {
    name: string;
    account: ModelProfile;
    profile: ModelProfile;
    field: TuningField;
    expected: unknown;
  }[];
};

const precedence: PrecedenceContract = read('tuning_precedence.json');

describe('resolveTuningField honors the shared precedence contract', () => {
  it('covers the same fields Tuning declares', () => {
    expect([...TUNING_FIELDS].sort()).toEqual([...precedence.fields].sort());
  });

  it.each(precedence.cases)('$name', ({ account, profile, field, expected }) => {
    expect(resolveTuningField(account, profile, field) ?? null).toEqual(expected);
  });
});

describe('resolveTuning layers the manifest under the two stored ones', () => {
  const meta = {
    reasoning_efforts: ['low', 'high'],
    reasoning_effort_default: 'low',
    prompt_guidance: 'lean',
    compaction_profile: 'relaxed',
  };

  it('names what the model itself declares when neither layer has a value', () => {
    const { inherited } = resolveTuning({}, {}, meta);
    expect(inherited).toEqual({
      prompt_guidance: 'lean',
      compaction_profile: 'relaxed',
      reasoning_effort: 'low',
      speed: 'standard',
      native_compaction: null,
    });
  });

  it('clamps the account level into the ladder the model actually offers', () => {
    expect(resolveTuning({ reasoning_effort: 'medium' }, {}, meta).inherited.reasoning_effort)
      .toBe('low');
  });

  it('reads an empty account level as unset rather than as a level to clamp', () => {
    // resolveEffort('') returns null, which used to swallow the manifest default.
    expect(resolveTuning({ reasoning_effort: '' }, {}, meta).inherited.reasoning_effort)
      .toBe('low');
  });

  it('offers only levels the vocabulary can name', () => {
    expect(resolveTuning({}, {}, { reasoning_efforts: ['low', 'ludicrous'] }).efforts)
      .toEqual(['low']);
  });

  it('falls back to the detailed guidance the server uses when nobody declares one', () => {
    expect(resolveTuning({}, {}, {}).inherited.prompt_guidance).toBe('detailed');
  });

  // resolve_prompt_guidance reads the deployment pin before the manifest row, so
  // a pinned deployment that labelled "Default" with the declaration would name
  // a level no turn ever runs.
  it('lets the deployment pin outrank what the model declares', () => {
    expect(resolveTuning({}, {}, meta, 'detailed').inherited.prompt_guidance).toBe('detailed');
    expect(resolveTuning({}, {}, meta, null).inherited.prompt_guidance).toBe('lean');
    expect(resolveTuning({}, {}, meta, 'auto').inherited.prompt_guidance).toBe('lean');
  });

  it('keeps the account value above the pin', () => {
    expect(resolveTuning({ prompt_guidance: 'lean' }, {}, {}, 'detailed').inherited.prompt_guidance)
      .toBe('lean');
  });

  it('runs the override, then the account value, then the inherited one', () => {
    expect(resolveTuning({ reasoning_effort: 'high' }, { reasoning_effort: 'low' }, meta)
      .effective.reasoning_effort).toBe('low');
    expect(resolveTuning({ reasoning_effort: 'high' }, {}, meta)
      .effective.reasoning_effort).toBe('high');
    expect(resolveTuning({}, {}, meta).effective.reasoning_effort).toBe('low');
  });

  // Mirrors `apply_compaction`: on wherever it is offered until someone turns
  // it off, and a model whose provider cannot compact has nothing to choose.
  it('keeps provider compaction on until someone turns it off', () => {
    expect(resolveTuning({}, {}, { native_compaction: 'anthropic' }).effective.native_compaction).toBe(true);
    expect(resolveTuning({}, {}, { native_compaction: 'openai' }).effective.native_compaction).toBe(true);
    expect(resolveTuning({ native_compaction: false }, {}, { native_compaction: 'openai' })
      .effective.native_compaction).toBe(false);
    expect(resolveTuning({ native_compaction: false }, { native_compaction: true }, { native_compaction: 'openai' })
      .effective.native_compaction).toBe(true);
  });

  it('has no provider compaction to resolve where the provider offers none', () => {
    const { inherited, effective } = resolveTuning({ native_compaction: true }, { native_compaction: true }, meta);
    expect(inherited.native_compaction).toBeNull();
    expect(effective.native_compaction).toBeNull();
  });
});

describe('persistentClosed follows the hosted API\'s rule', () => {
  const hosted = { reasoning_persistent: 'hosted' };
  it('stays open on a new thread and on one that only ran persistent', () => {
    expect(persistentClosed('astra', hosted, [])).toBe(false);
    expect(persistentClosed('astra', hosted, [{ id: 'astra', effort: 'persistent' }])).toBe(false);
  });
  it('closes once a turn ran another level or model, whatever is picked now', () => {
    expect(persistentClosed('astra', hosted, [{ id: 'astra', effort: 'persistent' }, { id: 'astra', effort: 'medium' }])).toBe(true);
    expect(persistentClosed('astra', hosted, [{ id: 'other', effort: 'persistent' }])).toBe(true);
  });
  it('never closes where the model runs the mode on the client', () => {
    expect(persistentClosed('astra', { reasoning_persistent: 'client' }, [{ id: 'astra', effort: 'medium' }])).toBe(false);
  });
});

describe('offersPersistent', () => {
  it('needs the model to declare it and someone other than credits to pay', () => {
    expect(offersPersistent({ reasoning_persistent: 'hosted' }, 'own_key')).toBe(true);
    expect(offersPersistent({ reasoning_persistent: 'client' }, undefined)).toBe(true);
    expect(offersPersistent({ reasoning_persistent: 'hosted' }, 'credits')).toBe(false);
    expect(offersPersistent({}, 'own_key')).toBe(false);
  });
});

describe('turnModelsOf', () => {
  it('reads what each reply ran, skipping the rest', () => {
    const astra = { id: 'gpt-6.3-astra', effort: 'medium' };
    expect(turnModelsOf([
      { role: 'user' },
      { role: 'assistant', turnModel: astra },
      { role: 'assistant' },
      { role: 'notification', turnModel: { id: 'x', effort: 'low' } },
    ])).toEqual([astra]);
  });
});

describe('the speeds of a model', () => {
  const three = { flex: { input_cost: 0.5 }, fast: { cost: 2.5 } };

  it('are the ones its metadata holds, cheapest first, and none to choose with Standard alone', () => {
    expect([three, { fast: {} }, { flex: { cost: 0.5 } }, {}, undefined].map(offeredSpeeds)).toEqual([
      ['flex', 'standard', 'fast'], ['standard', 'fast'], ['flex', 'standard'], [], [],
    ]);
  });

  it('run Standard where the model lacks the one chosen', () => {
    const ran = (meta: Parameters<typeof runSpeed>[0]) => (['flex', 'standard', 'fast'] as Speed[]).map((s) => runSpeed(meta, s));
    expect(ran(three)).toEqual(['flex', 'standard', 'fast']);
    expect(ran({ fast: {} })).toEqual(['standard', 'standard', 'fast']);
    expect(ran(undefined)).toEqual(['standard', 'standard', 'standard']);
  });

  it.each([
    ['own_key', 'fast', '2.5× price'],
    ['credits', 'fast', '2.5× credits'],
    ['subscription:codex-oauth', 'fast', '2.5× usage'],
    ['credits', 'flex', '0.5× input price'],
    ['own_key', 'standard', undefined],
    // What a cheaper input saves of a plan's usage, nobody states.
    ['subscription:fireworks-nexus', 'flex', undefined],
  ] as const)('cost a turn paid by %s at %s: %s', (payer, speed, text) => {
    expect(speedCostText(i18n.t, three, speed, payer, 'en-US')).toBe(text);
  });

  it('claim no cost the metadata does not state, and round none that it does', () => {
    expect(speedCostText(i18n.t, { fast: {} }, 'fast', 'own_key', 'en-US')).toBeUndefined();
    expect(speedCostText(i18n.t, { flex: { cost: 0.25 } }, 'flex', 'own_key', 'en-US')).toBe('0.25× price');
  });

  it('ask the plan, each on its own tier, only where credits pay', () => {
    const tiered = { flex: { tier: 0 }, fast: { tier: 1 } };
    const onPlan = (tier: number) => (min: number) => tier >= min;
    expect(speedOffPlan(tiered, 'fast', 'credits', onPlan(0))).toBe(true);
    expect(speedOffPlan(tiered, 'flex', 'credits', onPlan(-1))).toBe(true);
    expect(speedOffPlan(tiered, 'flex', 'credits', onPlan(0))).toBe(false);
    expect(speedOffPlan(tiered, 'fast', 'own_key', onPlan(0))).toBe(false);
    expect(speedOffPlan({ fast: { cost: 2 } }, 'fast', 'credits', onPlan(-1))).toBe(false);
  });
});
