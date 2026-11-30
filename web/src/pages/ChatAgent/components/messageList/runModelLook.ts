import { useTranslation } from 'react-i18next';
import { getModelDisplayName } from '@/components/ui/chat-input.helpers';
import { useModelMetadata } from '@/hooks/useModelName';
import { effortLabelFor } from '@/lib/effortLabels';
import { llmProviderArt, nameBesideMark } from '@/lib/providerArt';
import type { RunModel } from '@/types/chat';

/** How a run's model reads wherever it is named: its display name, the mark
 *  the model menu draws for it (the catalog's own provider, so a Claude Code
 *  row's is Claude Code's, not the API's, else the run's), the name without
 *  the brand word that mark stands for, its effort, and all of it as a screen
 *  reader hears it. */
export function useRunModelLook(model: RunModel): {
  provider: string;
  shown: string;
  effort: string | null;
  marked: boolean;
  spoken: string;
} {
  const { t } = useTranslation();
  const metadata = useModelMetadata();
  const name = getModelDisplayName(model.id, metadata);
  const provider = metadata?.[model.id]?.provider ?? model.provider;
  const effort = effortLabelFor(t, model.effort ?? null);
  return {
    provider,
    shown: nameBesideMark(name, provider).shown,
    effort,
    marked: !!llmProviderArt(provider),
    spoken: effort ? t('chat.runModel.withEffort', { model: name, effort }) : name,
  };
}
