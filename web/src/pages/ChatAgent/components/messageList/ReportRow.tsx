/**
 * A report-back, drawn in place of its hidden message as a line of its own on
 * the agent's side, since another agent sent it, not the reader. Another
 * thread's agent's message arrives the same way, with its text; an
 * automation's stop notice is a line.
 */
import React, { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { ArrowUpRight, CircleCheck, CirclePause, CircleStop, CircleX, Inbox } from 'lucide-react';
import { cn } from '@/lib/utils';
import { mapReportOutcome } from '../../hooks/useAnalystDispatchStatus';
import { useOpenDispatchedThread, type DispatcherContext } from '../../hooks/useOpenDispatchedThread';
import { useRouteLeaveGuard } from '../../contexts/RouteLeaveGuardContext';
import { ReceivedMessageBox } from '../agentMessages/ReceivedMessageBox';
import { MentionBox } from '../threadPosts/MentionBox';
import { ReceivedMessageLine, ReceivedMessageRun, type ReceivedMember } from '../agentMessages/ReceivedMessages';
import { OPEN_ACTION } from '../analystHandoff/HandoffParts';
import { HANDOFF_PHASES, handoffPhase } from '../analystHandoff/handoffModel';
import { commandName, commandOutcome, OUTCOME_KEYS } from '../commands/commandWords';
import { SubagentGlyph } from '../mcp/subagentGlyph';
import { useMessageActions } from './MessageActionsContext';
import type { ReportProvenance } from './messagePredicates';
import { packBlockKind } from './blockKinds';
import type { PackRenderBlock } from './buildRenderBlocks';
import { RunAvatar, RunGlyph, type RunGlyphKind } from './runCard';
import { summarize } from './subagentRun/text';

type AnalystReport = Extract<ReportProvenance, { kind: 'analyst_report' }>;
type TaskReport = Extract<ReportProvenance, { kind: 'task_report' }>;
type CommandReport = Extract<ReportProvenance, { kind: 'command_report' }>;
type AutomationStopped = Extract<ReportProvenance, { kind: 'automation_stopped' }>;
export type { ReportProvenance };

// The ring is for a keyboard reader a hand-off's report link brought here,
// drawn on the line rather than the full-width row that takes the focus.
const REPORT_LINE = cn(
  'flex h-[26px] w-fit max-w-full min-w-0 items-center gap-1.5 rounded-md text-[0.78125rem] text-(--color-text-secondary)',
  'group-focus-visible/report:ring-2 group-focus-visible/report:ring-ring',
);

/**
 * One report-back row, the element the list keys and a hand-off's report
 * link lands on. Reports with nothing between them came in together, as the
 * inputs of one turn, so `together` closes the gap above. Steered messages of
 * another agent that came back to back are one row (`members`): its wrapper
 * stands for each of them, so a jump to any of their ids finds it
 * (`data-message-ids`).
 */
export function ReportRow({
  id,
  provenance,
  members,
  together,
  readOnly,
  dispatcherContext,
  blocks,
  taskThreadId = null,
  steered = false,
}: {
  id: string;
  provenance: ReportProvenance;
  /** Every steered message of the run this row draws, the first being `id`'s. */
  members?: readonly ReceivedMember[];
  together?: boolean;
  /** The pack blocks drawn under the row (`planReportBlocks`). */
  blocks?: readonly PackRenderBlock[];
  readOnly?: boolean;
  dispatcherContext?: DispatcherContext | null;
  /** The thread that holds the report's task when it is another thread's: a
   *  turn a fork borrowed, whose task opens there. */
  taskThreadId?: string | null;
  /** A turn already running took it in. Only a message says so: a report's
   *  line is the same either way. */
  steered?: boolean;
}): React.ReactElement {
  return (
    <div
      data-message-id={id}
      data-message-role="user"
      data-report
      data-message-ids={members ? members.map((m) => m.id).join(' ') : undefined}
      tabIndex={-1}
      className="group/report outline-hidden"
      // Inline, to win over the list's sibling spacing.
      style={together ? { marginTop: 0 } : undefined}
    >
      {provenance.kind === 'analyst_report'
        ? <AnalystReportRow provenance={provenance} readOnly={readOnly} dispatcherContext={dispatcherContext} />
        : provenance.kind === 'command_report'
          ? <CommandReportRow provenance={provenance} readOnly={readOnly} blocks={blocks} />
          : provenance.kind === 'agent_message'
            ? (members && members.length > 1
              ? <ReceivedMessageRun members={members} readOnly={readOnly} />
              : steered
                ? <ReceivedMessageLine provenance={provenance} readOnly={readOnly} />
                : <ReceivedMessageBox provenance={provenance} readOnly={readOnly} />)
            : provenance.kind === 'automation_stopped'
              ? <AutomationStoppedRow provenance={provenance} readOnly={readOnly} />
              : provenance.kind === 'mention'
                ? <MentionBox provenance={provenance} readOnly={readOnly} />
                : <TaskReportRow provenance={provenance} readOnly={readOnly} taskThreadId={taskThreadId} />}
    </div>
  );
}

/**
 * A report's line: what reported, its name, how its run ended, and the way in.
 * How long the run took is on the run's row, which the line most often sits
 * right under. The name truncates and the outcome never does, since the
 * outcome is the news.
 */
function ReportLineParts({
  lead,
  name,
  glyph,
  outcomeKey,
  onOpen,
}: {
  lead: React.ReactNode;
  name: string;
  glyph: RunGlyphKind | null;
  outcomeKey: string;
  onOpen: (() => void) | undefined;
}): React.ReactElement {
  const { t } = useTranslation();
  const labelId = useId();
  const outcome = t(outcomeKey);
  return (
    <div className={REPORT_LINE}>
      {lead}
      {/* The plain words as a title, for when a long name truncates. */}
      <span id={labelId} title={`${name} ${outcome}`} className="flex min-w-0 items-center gap-1.5">
        <span className="min-w-0 truncate font-medium text-(--color-text-primary)">{name}</span>
        {/* Laid out by the gap; the space is for the words read whole. */}
        {' '}
        {glyph && <RunGlyph kind={glyph} />}
        <span className="shrink-0 whitespace-nowrap">{outcome}</span>
      </span>
      {onOpen && (
        <button type="button" aria-describedby={labelId} onClick={onOpen} className={cn(OPEN_ACTION, 'ml-2')}>
          {t('chatView:chat.analystCard.open')}
          <ArrowUpRight aria-hidden className="h-3 w-3" />
        </button>
      )}
    </div>
  );
}

/**
 * How an analyst's run ended, in the words and glyph its hand-off's phase
 * reports with. A report from before reports named their outcome reads as
 * reported back.
 */
function analystOutcome(outcome: AnalystReport['outcome']) {
  const phase = handoffPhase({ runStatus: mapReportOutcome(outcome ?? 'completed'), dispatchFailed: false });
  const { glyph, reportKey } = HANDOFF_PHASES[phase];
  // Every phase an outcome maps to is one a report can name.
  return { glyph, key: reportKey! };
}

/**
 * An analyst's report-back in the Chief of Staff's transcript: the inbox a
 * report arrives in, the analyst, how its run ended, and the way into its
 * thread.
 */
function AnalystReportRow({
  provenance,
  readOnly,
  dispatcherContext,
}: {
  provenance: AnalystReport;
  readOnly?: boolean;
  dispatcherContext?: DispatcherContext | null;
}): React.ReactElement {
  const { t } = useTranslation();
  const openDispatchedThread = useOpenDispatchedThread(dispatcherContext);
  const { threadId, workspaceId, workspaceName, outcome } = provenance;
  const { glyph, key } = analystOutcome(outcome);
  return (
    <ReportLineParts
      lead={<Inbox aria-hidden className="h-3 w-3 shrink-0" />}
      name={workspaceName ? t('chatView:chat.provenance.analyst', { name: workspaceName }) : t('chatView:chat.provenance.analystUnnamed')}
      glyph={glyph}
      outcomeKey={key}
      onOpen={threadId && !readOnly ? () => openDispatchedThread(threadId, workspaceId) : undefined}
    />
  );
}

/**
 * A background subagent's report-back in its main agent's transcript: its
 * role on a small copy of the avatar its row wears, the title the row shows,
 * how the run ended, and the way into the subagent. A report with no title
 * names the task by its id.
 */
function TaskReportRow({ provenance, readOnly, taskThreadId }: {
  provenance: TaskReport;
  readOnly?: boolean;
  taskThreadId: string | null;
}): React.ReactElement {
  const { onOpenSubagentTask } = useMessageActions();
  const { taskId, displayId, description, failed, subagentType } = provenance;
  return (
    <ReportLineParts
      lead={(
        <RunAvatar className="h-[18px] w-[18px]">
          <SubagentGlyph type={subagentType} className="h-[11px] w-[11px] stroke-[1.75]" />
        </RunAvatar>
      )}
      name={summarize(description ?? undefined) || displayId}
      glyph={failed ? 'alert' : null}
      outcomeKey={failed ? 'chatView:chat.provenance.taskFailed' : 'chatView:chat.provenance.taskFinished'}
      onOpen={taskId && onOpenSubagentTask && !readOnly
        ? () => {
          const task = { subagentId: `task:${taskId}`, description: description ?? undefined };
          if (taskThreadId) onOpenSubagentTask(task, taskThreadId);
          else onOpenSubagentTask(task);
        }
        : undefined}
    />
  );
}

// The stop is the one the command's own row draws for a stopped command.
const COMMAND_LEADS = {
  completed: { Lead: CircleCheck, tone: 'text-(--color-success)' },
  failed: { Lead: CircleX, tone: 'text-(--color-icon-danger)' },
  stopped: { Lead: CircleStop, tone: 'text-(--color-text-tertiary)' },
} as const satisfies Record<CommandReport['status'], { Lead: React.ComponentType<{ className?: string }>; tone: string }>;

/**
 * A background command's report in its agent's transcript: how it ended, by
 * the description the agent gave it, in the words a task's report uses (one
 * stopped an hour after its turn reads as stopped early, not failed), and
 * the way back to the tool card it started from. A command that named no
 * call has no way in, as a share's row has none. What it made for a pack
 * after its hand-off (a chart's layers) gets the blocks an inline call's do,
 * under the line, since its tool card closed before they came; the turn the
 * report opens folds its own on the same things into them.
 */
function CommandReportRow({ provenance, readOnly, blocks = [] }: {
  provenance: CommandReport;
  readOnly?: boolean;
  blocks?: readonly PackRenderBlock[];
}): React.ReactElement {
  const { t } = useTranslation();
  const { onToolCallDetailClick } = useMessageActions();
  const { tool, description, status, failureReason, toolCallId } = provenance;
  const outcome = commandOutcome(status, failureReason);
  const { Lead, tone } = COMMAND_LEADS[status];
  const line = (
    <ReportLineParts
      lead={<Lead aria-hidden className={cn('h-3.5 w-3.5 shrink-0', tone)} />}
      name={commandName(description, tool, t)}
      glyph={null}
      outcomeKey={OUTCOME_KEYS[outcome].report}
      onOpen={toolCallId && onToolCallDetailClick && !readOnly ? () => onToolCallDetailClick(toolCallId) : undefined}
    />
  );
  if (blocks.length === 0) return line;
  return (
    <>
      {line}
      <div className="mt-2 flex flex-col gap-2">
        {blocks.map((block) => {
          const Block = packBlockKind(block.kind)?.Block;
          return Block ? <Block key={block.key} card={block.card} /> : null;
        })}
      </div>
    </>
  );
}

/**
 * An automation saved from this thread that the server switched off, on a
 * report's line: its name, that it stopped, and the way to it on the
 * Automations page.
 */
function AutomationStoppedRow({ provenance, readOnly }: { provenance: AutomationStopped; readOnly?: boolean }): React.ReactElement {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const guardLeave = useRouteLeaveGuard();
  const { automationId, name } = provenance;
  return (
    <ReportLineParts
      lead={<CirclePause aria-hidden className="h-3.5 w-3.5 shrink-0 text-(--color-text-tertiary)" />}
      name={t('chatView:chat.provenance.automationNamed', { name })}
      glyph={null}
      outcomeKey="chatView:chat.provenance.stoppedRunning"
      onOpen={!readOnly ? () => guardLeave(() => navigate(`/automations?id=${encodeURIComponent(automationId)}`)) : undefined}
    />
  );
}
