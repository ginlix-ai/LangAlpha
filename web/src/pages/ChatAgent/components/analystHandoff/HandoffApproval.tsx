import { useState } from 'react';
import { AUTO_APPROVE, useApproveAlways } from '@/hooks/useAutoApprove';
import type { HandoffOverrides } from '@/types/api';
import { HandoffModelPicker } from './HandoffModelPicker';
import { Trans, useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { effortLabelFor } from '@/lib/effortLabels';
import { cn } from '@/lib/utils';
import { useModelName } from '@/hooks/useModelName';
import { RunGlyph } from '../messageList/runCard';
import { useBotChatMode } from '@/lib/transcriptDisplay';
import '../bots/botSurface.css';
import '../bots/BotAttachment.css';
import { AnalystMark } from './AnalystMark';
import { BotHandoffApproval } from './BotHandoff';
import type { ProposalData } from './handoffModel';
import { ANSWER, HandoffAnswers, HandoffBrief } from './HandoffAnswers';

/** A card, since it asks the reader to decide rather than reports a run. */
const RUN_CARD =
  'overflow-hidden rounded-xl border border-(--color-border-default) bg-(--color-bg-card)';

interface HandoffApprovalProps {
  proposal: ProposalData;
  onApprove?: (overrides?: HandoffOverrides) => void;
  onReject?: () => void;
}

/** A hand-off asked for: the card below, or in a bot's chat, the same
 *  controls at a bubble's width (`BotHandoffApproval`). */
export function HandoffApproval(props: HandoffApprovalProps) {
  const { bot } = useBotChatMode();
  return bot ? <BotHandoffApproval {...props} /> : <HandoffApprovalCard {...props} />;
}

/**
 * A hand-off the Chief of Staff asks to make. The brief is written for an
 * analyst who sees nothing else, so it runs long: two lines say what it is,
 * and the rest opens in place for whoever wants to check it before handing
 * off. Once answered, the card gives way to the slip or the declined row.
 */
function HandoffApprovalCard({ proposal, onApprove, onReject }: HandoffApprovalProps) {
  const { t } = useTranslation();
  const name = proposal.workspace_name?.trim();
  const modelName = useModelName();

  const [model, setModel] = useState(proposal.model ?? '');
  const [effort, setEffort] = useState(proposal.effort ?? '');
  const always = useApproveAlways(AUTO_APPROVE.handoffs);
  const approve = (answers?: HandoffOverrides) => onApprove?.({
    ...answers,
    ...(model !== (proposal.model ?? '') ? { model } : {}),
    ...(effort !== (proposal.effort ?? '') ? { effort } : {}),
  });

  // What the turn is asked to run on, so a costly level is seen before it is approved.
  const effortLabel = effortLabelFor(t, effort);
  const runsOn = [
    model ? t('chatView:chat.analystCard.onModel', { model: modelName(model) }) : null,
    effortLabel ? t('chatView:chat.analystCard.atEffort', { effort: effortLabel }) : null,
  ].filter(Boolean);
  const summary = runsOn.length > 0 && (
    <p className="text-xs text-(--color-text-secondary)">{runsOn.join(' · ')}</p>
  );

  return (
    <div data-handoff-approval className={cn(RUN_CARD, '@container')}>
      <div className="grid grid-cols-[28px_minmax(0,1fr)_auto] items-start gap-x-3 pt-3.5 pr-3.5 pl-3">
        <AnalystMark />
        <div className="min-w-0 pb-3.5">
          {/* As tall as the mark, so one line sits level with it; narrow,
              the workspace wraps under the words rather than be cut. */}
          <p className="flex min-h-7 items-center text-[0.84375rem] leading-[1.35] font-medium text-(--color-text-primary)">
            <span className="min-w-0">
              {name ? (
                <Trans
                  i18nKey="chatView:chat.analystCard.handOffTo"
                  values={{ name }}
                  components={{ ws: <span className="font-normal text-(--color-text-secondary)" /> }}
                />
              ) : (
                t('chatView:chat.analystCard.handOffToAnalyst')
              )}
            </span>
          </p>
          {onApprove ? (
            <HandoffModelPicker
              proposal={proposal}
              model={model}
              effort={effort}
              onModelChange={setModel}
              onEffortChange={setEffort}
              disabled={always.saving}
              fallback={summary}
            />
          ) : summary}
          <HandoffBrief question={proposal.question} className="mt-0.5" />
        </div>
        <span className="flex h-7 items-center gap-1.5 text-xs text-(--color-text-secondary)">
          <RunGlyph kind="pending" />
          <span className="@max-md:sr-only">{t('chatView:chat.analystCard.waitingForYou')}</span>
        </span>
      </div>

      <HandoffAnswers
        proposal={proposal}
        always={always}
        onApprove={approve}
        onReject={onReject}
        className="bg-(--color-bg-subtle) py-[9px] pr-3 pl-3.5"
        labelClassName="text-(--color-text-primary)"
      >
        {({ approve, approveAlways, saving }) => (
          <>
            <Button
              type="button"
              variant="outline"
              disabled={saving}
              title={t('chatView:chat.analystCard.alwaysApproveHint')}
              onClick={approveAlways}
              className={cn(ANSWER, 'border-(--color-border-default) bg-(--color-bg-card) text-(--color-text-primary)')}
            >
              {t('chatView:chat.analystCard.alwaysApprove')}
            </Button>
            <Button type="button" disabled={saving} onClick={approve} className={ANSWER}>
              {t('chatView:chat.analystCard.handOff')}
            </Button>
          </>
        )}
      </HandoffAnswers>
    </div>
  );
}
