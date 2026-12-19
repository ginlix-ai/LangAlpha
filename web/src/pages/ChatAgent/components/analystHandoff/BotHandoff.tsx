/**
 * A bot's hand-offs, drawn in its chat's attachment language
 * (`bots/BotAttachment.css`) rather than as the reply rows a regular thread
 * uses: the card asking leave at a bubble's width, and once handed off, a
 * row per thread in one block, saying where it stands and opening the thread.
 * No model and no role: in a bot's chat the bot is who works, and the thread
 * is where.
 */
import { AUTO_APPROVE, useApproveAlways } from '@/hooks/useAutoApprove';
import { useId } from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { ChevronDown } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { cn } from '@/lib/utils';
import { useThreadHandle } from '../../hooks/useThreadHandles';
import { BotAttachmentRow } from '../bots/BotAttachmentRow';
import { SteeredMark } from '../messageList/MessageProvenance';
import { ElapsedClock, RunGlyph } from '../messageList/runCard';
import { BOT_PHASE_WORDS } from './botPhaseWords';
import { columnGlyph, phaseWords, type HandoffPhase, type HandoffView, type ProposalData } from './handoffModel';
import { HandoffAction, HandoffAnnouncement } from './HandoffParts';
import { ANSWER, HandoffAnswers, HandoffBrief } from './HandoffAnswers';

const DANGER: ReadonlySet<HandoffPhase> = new Set(['failed', 'not_started']);

/**
 * One thread the bot handed work to: where it stands in the lead column (the
 * working glyph, a check once done), its title, and its handle,
 * workspace and state under it, the workspace giving way first. The whole row opens the thread. It can hold focus, though Tab
 * passes it by, for the card it replaced to hand focus on to before the
 * thread exists (see `focusAnswered`).
 */
function BotHandoffRow({ view }: { view: HandoffView }) {
  const { t } = useTranslation();
  const taskId = useId();
  const statusId = useId();
  const { phase, onOpen } = view;
  // A bot's chat names each thread by its handle, as the bot calls it: the
  // one its result gave, looked up only while that is a placeholder or none.
  const final = !!view.handle && !view.handlePlaceholder;
  const handle = useThreadHandle(final ? null : view.threadId) || view.handle || '';
  // Where the thread stands, after its workspace on the row's second line.
  const words = phaseWords(phase, view.startedAt, view.finishedAt, t, BOT_PHASE_WORDS);

  return (
    <BotAttachmentRow
      data-handoff-phase={phase}
      data-handoff-member={view.id}
      tabIndex={-1}
      lead={<RunGlyph kind={columnGlyph(phase)} large />}
      name={view.task}
      nameId={taskId}
      title={view.task}
      describedBy={statusId}
      onOpen={onOpen}
      meta={(
        <>
          {handle && (
            <>
              <span className="bot-att-handle">{handle}</span>
              {!view.workspaceName && <span aria-hidden>·</span>}
            </>
          )}
          {view.workspaceName && (
            <>
              <span className="bot-att-cut">
                {handle ? (
                  <>
                    <span aria-hidden>·</span>
                    <span>{view.workspaceName}</span>
                  </>
                ) : view.workspaceName}
              </span>
              <span aria-hidden>·</span>
            </>
          )}
          <span aria-hidden className={cn('shrink-0', DANGER.has(phase) && 'text-(--color-icon-danger)')}>
            {words}
            {phase === 'working' && <> <ElapsedClock startedAt={view.startedAt} /></>}
          </span>
          {view.steered && (
            <>
              <span aria-hidden>·</span>
              <SteeredMark className="gap-1" />
            </>
          )}
        </>
      )}
      actions={<HandoffAction view={view} taskId={taskId} />}
    >
      <HandoffAnnouncement
        id={statusId}
        phase={phase}
        startedAt={view.startedAt}
        finishedAt={view.finishedAt}
        read={view.read}
      />
    </BotAttachmentRow>
  );
}

/** Threads handed off side by side, one row each in one block. */
export function BotHandoffBlock({ views }: { views: readonly HandoffView[] }) {
  return (
    <div className="bot-att" data-handoff-group={views.length > 1 ? '' : undefined} data-handoff-members={views.map((v) => v.id).join(' ')}>
      {views.map((view) => <BotHandoffRow key={view.id} view={view} />)}
    </div>
  );
}

/**
 * The bot asking leave to hand work to a thread, at a bubble's width: where
 * it would go, the brief (two lines, and the rest in place on request), and
 * the answers. The regular card's controls, each doing what it does there;
 * "Always allow" rides the Hand off button's menu, since the two visible
 * answers are the decision itself.
 */
export function BotHandoffApproval({
  proposal,
  onApprove,
  onReject,
}: {
  proposal: ProposalData;
  onApprove?: (overrides?: { report_back?: boolean }) => void;
  onReject?: () => void;
}) {
  const { t } = useTranslation();
  const name = proposal.workspace_name?.trim();
  const always = useApproveAlways(AUTO_APPROVE.handoffs);

  return (
    <div data-handoff-approval className="bot-att bot-att-wide @container">
      <div className="px-3.5 pt-3 pb-3">
        <div className="flex items-start gap-3">
          <p className="min-w-0 flex-1 text-[0.84375rem] leading-[1.35] font-medium text-(--color-text-primary)">
            {name ? (
              <Trans
                i18nKey="bots:deliverables.handOff.title"
                values={{ name }}
                components={{ ws: <span className="font-normal text-(--color-text-secondary)" /> }}
              />
            ) : t('bots:deliverables.handOff.titleAny')}
          </p>
          {/* Narrow, the words go to a screen reader alone, and the glyph
              with them: a ring with nothing beside it says nothing. */}
          <span className="flex shrink-0 items-center gap-1.5 text-xs leading-[1.35] text-(--color-text-tertiary)">
            <span className="flex @max-sm:hidden"><RunGlyph kind="pending" /></span>
            <span className="@max-sm:sr-only">{t('chatView:chat.analystCard.waitingForYou')}</span>
          </span>
        </div>
        <HandoffBrief question={proposal.question} className="mt-1" />
      </div>

      <HandoffAnswers
        proposal={proposal}
        always={always}
        onApprove={onApprove}
        onReject={onReject}
        className="py-2 pr-2.5 pl-3.5"
        labelClassName="text-(--color-text-secondary)"
      >
        {({ approve, approveAlways, saving }) => (
          // One pill split in two: the answer, and its menu holding the
          // standing one.
          <span className="flex items-center">
            <Button type="button" disabled={saving} onClick={approve} className={cn(ANSWER, 'rounded-r-none pr-2.5')}>
              {t('chatView:chat.analystCard.handOff')}
            </Button>
            <DropdownMenu modal={false}>
              <DropdownMenuTrigger asChild>
                <Button
                  type="button"
                  disabled={saving}
                  aria-label={t('bots:deliverables.handOff.moreAnswers')}
                  className={cn(ANSWER, 'rounded-l-none border-l border-(--color-btn-primary-text)/20 px-1.5')}
                >
                  <ChevronDown aria-hidden className="h-3.5 w-3.5" />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end" sideOffset={4} className="max-w-72">
                <DropdownMenuItem onSelect={approveAlways} className="flex-col items-start gap-0.5">
                  <span>{t('chatView:chat.analystCard.alwaysApprove')}</span>
                  <span className="text-xs text-(--color-text-tertiary)">{t('chatView:chat.analystCard.alwaysApproveHint')}</span>
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </span>
        )}
      </HandoffAnswers>
    </div>
  );
}
