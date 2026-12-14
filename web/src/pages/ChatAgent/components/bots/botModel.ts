/**
 * What a bot's model control offers: the composer's model picker over the
 * models a bot can run, with the person's default marked and picking it
 * following the default again. Its model and effort are its conversation's,
 * the same setting its composer shows; null follows the default.
 */
import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import type { ModelListProps, ModelRowStatus } from '@/components/ui/chat-input.modelPicker';
import type { ModelTuning } from '@/components/ui/chat-input.modelTuning';
import { useAllModels } from '@/hooks/useAllModels';
import { useFavoriteModels } from '@/hooks/useFavoriteModels';
import { useEffectiveTuning } from '@/hooks/useModelProfile';
import { useProviderCatalog } from '@/hooks/useProviderCatalog';
import { useTurnDefaultModel } from '@/hooks/useTurnModels';
import { catalogBrandOf, modelGroups } from '@/lib/modelGroups';
import { resolveEffort } from '@/lib/modelTuning';

export interface BotModelChoice {
  model: string | null;
  effort: string | null;
}

/**
 * The picker's list and tuning for a bot's model. `inHome` is a bot working
 * across workspaces, whose conversation is a Chief of Staff turn and may
 * start on another default than the account's.
 */
export function useBotModelMenu(value: BotModelChoice, onChange: (next: BotModelChoice) => void, inHome: boolean) {
  const { t } = useTranslation();
  // Claude Code's models are left out (`slotModels`): whether one runs
  // depends on the computer and sign-in its turn lands on, which the
  // composer works out.
  const { models, slotModels, metadata, payers, isLoading, taskCostBaseline } = useAllModels();
  const defaultModel = useTurnDefaultModel(inHome);
  const favorites = useFavoriteModels();
  const { entryFor } = useProviderCatalog();
  const shown = value.model ?? defaultModel;

  const groups = useMemo(() => modelGroups({
    models: slotModels,
    payers,
    brandOf: catalogBrandOf(entryFor, models),
  }), [slotModels, models, payers, entryFor]);
  const offered = new Set(Object.values(slotModels).flatMap((g) => g.models ?? []));
  const starred = favorites.models.filter((m) => offered.has(m));
  // The default and the current pick sit under the favorites, so the way
  // back to the default is always on the first tab.
  const recent = [...new Set([defaultModel, value.model])]
    .filter((m): m is string => !!m && offered.has(m) && !starred.includes(m));

  // The level the model runs when the bot names none: what Settings gives
  // it, clamped onto its ladder, as the composer's "Default" is.
  const { efforts, effective } = useEffectiveTuning(shown);
  const defaultEffort = effective.reasoning_effort && efforts.length > 0
    ? resolveEffort(effective.reasoning_effort, efforts)
    : effective.reasoning_effort;
  const reasoningEffort = value.effort ? resolveEffort(value.effort, efforts) ?? value.effort : defaultEffort;

  const ladderOf = (m: string | null): readonly string[] => {
    const runs = m ?? defaultModel;
    return runs ? metadata[runs]?.reasoning_efforts ?? [] : [];
  };

  const list: ModelListProps = {
    selectedModel: shown,
    metadata,
    payers,
    groups,
    favorites: starred,
    recent,
    onToggleFavorite: (m, on) => (on ? favorites.add(m) : favorites.remove(m)),
    rowStatus: (m): ModelRowStatus => (m === defaultModel ? { tag: t('bots:model.default') } : {}),
    taskCostBaseline,
  };
  const tuning: ModelTuning = {
    reasoningEffort,
    defaultEffort,
    // The picker names null for the level Settings gives, so the bot keeps
    // following it.
    onReasoningEffortChange: (effort) => onChange({ model: value.model, effort }),
    fastMode: null,
  };
  return {
    list,
    tuning,
    loading: isLoading,
    /** Picking the default follows it again; an effort the new model does
     *  not offer goes back to its default, as the composer's does. */
    pick: (m: string) => {
      const model = m === defaultModel ? null : m;
      onChange({ model, effort: value.effort && ladderOf(model).includes(value.effort) ? value.effort : null });
    },
    /** Whether the model shown has levels, so the trigger names one. */
    hasLevels: efforts.length > 0,
  };
}
