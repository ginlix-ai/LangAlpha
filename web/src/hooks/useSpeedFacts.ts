import { useTranslation } from 'react-i18next';
import { modelLabel } from '@/lib/modelLabel';
import { speedCostText, speedOffPlan, speedOffer } from '@/lib/modelTuning';
import type { Speed } from '@/types/api';
import { useAllModels } from './useAllModels';
import { useLocale } from './useLocale';
import { useTierAllows } from './useTierAllows';

/** What picking a speed gets on one model: `lacks` and `offPlan` both run at
 *  Standard, and `cost` is absent where nothing states one. */
export interface SpeedFact {
  lacks: boolean;
  offPlan: boolean;
  cost?: string;
}

export interface SpeedFacts {
  /** The model's name, for the sentence the facts go in. */
  model: string;
  flex: SpeedFact;
  fast: SpeedFact;
}

/**
 * What Flex and Fast mean on `model` for whoever pays for it here, for copy
 * that explains them away from the model picker. Null while the catalog does
 * not hold the model, when nothing can be claimed of it.
 */
export function useSpeedFacts(model: string | null | undefined): SpeedFacts | null {
  const { t } = useTranslation();
  const locale = useLocale();
  const { metadata, payers } = useAllModels();
  const tierAllows = useTierAllows();
  const meta = model ? metadata[model] : undefined;
  if (!model || !meta) return null;
  const payer = payers[model];
  const fact = (speed: Speed): SpeedFact => ({
    lacks: !speedOffer(meta, speed),
    offPlan: speedOffPlan(meta, speed, payer, tierAllows),
    cost: speedCostText(t, meta, speed, payer, locale),
  });
  return { model: modelLabel(model, metadata), flex: fact('flex'), fast: fact('fast') };
}
