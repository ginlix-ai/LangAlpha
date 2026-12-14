import { useAllModels } from './useAllModels';
import { usePreferences } from './usePreferences';
import { slotDefaultModel, modelPrefs, type ModelSlot } from '@/lib/modelPreferences';
import { isPlatformMode } from '@/config/hostMode';
import { useAccount } from './useAccount';
import { allowedDefault } from '@/lib/accountRules';

/**
 * The account's default model for each slot, as the composer, the
 * thread model controls and a default change all read it.
 *
 * `null` until the preference is read: before that the server may run a
 * stored model this client cannot name, and claiming the deployment default
 * in its place would send that model, and its tuning, by mistake. A read that
 * found no preferences row (a reset deletes it) is known, and runs the
 * deployment's defaults.
 */
export function useSlotDefaultModels(): Record<ModelSlot, string | null> {
  const { preferences, isLoaded } = usePreferences();
  const { systemDefaults } = useAllModels();
  if (!isLoaded) return { default: null, background: null };
  const prefs = modelPrefs(preferences);
  return {
    default: slotDefaultModel(prefs, systemDefaults, 'default'),
    background: slotDefaultModel(prefs, systemDefaults, 'background'),
  };
}

/**
 * Changing the default replaces the saved slot. Starting a thread uses
 * the effective model, which may differ after a downgrade or policy change.
 * Until the catalog and plan are known, leave that choice to the server.
 */
export function useAccountDefaultModels() {
  const saved = useSlotDefaultModels().default;
  const { offPlanModels, systemDefaults, platform, rawApiResponse, isLoading, validModelNames, metadata } = useAllModels();
  const { policy } = useAccount();
  if (saved === null || isLoading || (isPlatformMode && !(platform && rawApiResponse))) {
    return { saved, effective: null };
  }
  const onPlan = offPlanModels.has(saved) ? systemDefaults?.default_model ?? null : saved;
  // One a rule refuses is not what a turn runs: the server takes the first
  // model the allow-list names that the user can reach.
  const effective = allowedDefault(policy, onPlan, (m) => validModelNames.has(m), metadata, systemDefaults?.default_model ?? null);
  return { saved, effective };
}

export function useDefaultModel(): string | null {
  return useAccountDefaultModels().effective;
}
