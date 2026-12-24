import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { ChevronDown } from 'lucide-react';
import { ModelPicker } from '@/components/ui/chat-input.modelPicker';
import { getModelDisplayName } from '@/components/ui/chat-input.helpers';
import { MarkedModelName } from '@/components/model/ModelMark';
import { useModelPickerOptions } from '@/hooks/useModelPickerOptions';
import { useEffectiveTuning } from '@/hooks/useModelProfile';
import { useWorkspaceCapabilities } from '@/hooks/useSharedWorkspaces';
import { effortLabelFor } from '@/lib/effortLabels';
import { resolveEffort } from '@/lib/modelTuning';
import type { ProposalData } from './handoffModel';

/** Only an answerable card reads the user's model choices. A shared transcript
 *  and a card waiting for the catalog still show what was proposed. */
export function HandoffModelPicker({
  proposal, model, effort, onModelChange, onEffortChange, disabled, fallback,
}: {
  proposal: ProposalData;
  model: string;
  effort: string;
  onModelChange: (model: string) => void;
  onEffortChange: (effort: string) => void;
  disabled: boolean;
  fallback: React.ReactNode;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const [open, setOpen] = useState(false);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const capabilities = useWorkspaceCapabilities(proposal.workspace_id);
  const { list, defaultModel, isLoading, validModelNames } = useModelPickerOptions({
    surface: 'handoff',
    workspaceId: proposal.workspace_id ?? null,
    claudeCodeAllowed: capabilities.claudeCode,
  });
  const { metadata, payers, favorites } = list;
  const { destination } = proposal;
  const continuing = destination !== undefined;
  const inherited = destination === null ? null : destination?.model ?? defaultModel;
  const current = model || inherited;
  const { effective } = useEffectiveTuning(current);
  if (!list.groups.length) return fallback;

  // The requested level survives changing models. Only the preview steps
  // down to a supported level, just as admission will for this turn.
  const levels = current ? metadata[current]?.reasoning_efforts ?? [] : [];
  const level = resolveEffort(effort, levels);
  const inheritedEffort = destination === null ? null
    : resolveEffort(destination?.effort ?? effective.reasoning_effort ?? '', levels);
  const shown = effort ? level : inheritedEffort;
  const levelLabel = effort && !level ? t('chatView:chat.analystCard.requestedEffort', { effort: effortLabelFor(t, effort) ?? effort })
    : shown === 'none' ? t('chatView:chat.analystCard.reasoningOff')
    : shown ? t('chatView:chat.analystCard.atEffort', { effort: effortLabelFor(t, shown) })
    : t(continuing ? 'chatView:chat.analystCard.threadEffort' : 'chatView:chat.analystCard.defaultEffort');
  const inheritLabel = t(continuing ? 'chatView:chat.analystCard.threadModel' : 'chatView:chat.analystCard.defaultModel');
  const locked = disabled || isLoading;
  return (
    <div className="my-1.5 flex">
      <button
        ref={triggerRef}
        type="button"
        aria-haspopup="dialog"
        aria-expanded={open && !locked}
        disabled={locked}
        onClick={() => setOpen(!open)}
        className="tap-target inline-flex min-w-0 cursor-pointer items-center gap-1.5 rounded-lg [--tap-target-h:2rem] border border-(--color-border-default) bg-(--color-bg-subtle) px-2 py-1 text-xs font-medium text-(--color-text-primary) hover:bg-(--color-bg-tag) aria-expanded:bg-(--color-bg-tag) disabled:cursor-default disabled:opacity-60"
      >
        <span className="sr-only">{t('chatView:chat.analystCard.selectModel')}</span>
        <MarkedModelName
          provider={current ? metadata[current]?.provider : undefined}
          name={current ? getModelDisplayName(current, metadata) : inheritLabel}
          nameClassName="min-w-0 truncate"
          wholeOnHover
        />
        {(levels.length > 0 || effort) && (
          <span className="shrink-0 font-normal text-(--color-text-secondary)">{levelLabel}</span>
        )}
        <ChevronDown aria-hidden className="h-3.5 w-3.5 shrink-0 text-(--color-text-secondary)" />
      </button>
      <ModelPicker
        triggerRef={triggerRef}
        isOpen={open && !locked}
        onOpenChange={setOpen}
        direction="down"
        align="start"
        selectedModel={model || null}
        inheritedModel={{
          label: inheritLabel,
          meta: inherited ? metadata[inherited] : undefined,
          payer: inherited ? payers[inherited] : undefined,
        }}
        {...list}
        recent={model && validModelNames.has(model) && !favorites.includes(model) ? [model] : []}
        recentLabel={t('chatView:chat.modelSelector.current')}
        onManage={() => navigate('/settings?tab=model')}
        onPick={onModelChange}
        tuning={{
          fastMode: null,
          reasoningEffort: level ?? (effort || null),
          defaultEffort: inheritedEffort,
          inheritLabel: t(continuing ? 'chatView:chat.analystCard.threadEffort' : 'chatView:chat.modelSelector.defaultBadge'),
          onReasoningEffortChange: (next) => onEffortChange(next ?? ''),
        }}
      />
    </div>
  );
}
