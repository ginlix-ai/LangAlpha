import React, { Fragment, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertCircle, ArrowUpRight, EyeOff, Pause, Pencil, Play, Trash2, Zap } from 'lucide-react';
import { HeaderButton, ListSkeleton } from '@/components/mcp/McpPrimitives';
import { useLocale } from '@/hooks/useLocale';
import { useModelName } from '@/hooks/useModelName';
import { SPEED_LABELS } from '@/lib/modelTuning';
import { useNow } from '@/hooks/useNow';
import { scrollMotion } from '@/lib/reducedMotion';
import { cn } from '@/lib/utils';
import type { Automation, AutomationExecution, DeliveryAttempt } from '@/types/automation';
import type { PageLinkSpec } from '@/utils/rateLimitError';
import { useAutomationMutations } from '../hooks/useAutomationMutations';
import { useAutomationPlace } from '../hooks/useAutomationPlace';
import { useDeliveryOptions } from '../hooks/useDeliveryOptions';
import { useExecutions } from '../hooks/useExecutions';
import { useOpenThread } from '../hooks/useOpenThread';
import type { TriggerReading } from '@/packs/slots/automations';
import { useWorkspaceOptions, workspaceNameOf } from '../hooks/useWorkspaceOptions';
import {
  type DeliveryNames,
  deliveryAttemptLabel,
  deliveryAttemptName,
  deliveryEntryName,
  deliveryMethodName,
  deliveryNames,
} from '../utils/delivery';
import { scheduleSentence } from '../utils/schedule';
import { attentionLinks, automationActions, automationStatusUi, describeRun } from '../utils/status';
import { formatDateTimeShort, formatDuration } from '../utils/time';
import { RunReport } from './RunReport';
import { StatusGlyph } from './StatusMark';
import './AutomationInspector.css';

/** Past this an instruction starts folded: it is what the agent was told
 *  once, and a long one should not push the run history off the pane. */
const INSTRUCTION_FOLD_CHARS = 480;
const INSTRUCTION_FOLD_LINES = 10;

interface AutomationInspectorProps {
  automation: Automation;
  /** Where it stands now, for a pack's type that reads one. */
  reading: TriggerReading | undefined;
  /** The run a link or a history row opened; null reports the newest. */
  runId: string | null;
  onOpenRun: (runId: string) => void;
  onEdit: (a: Automation) => void;
  onDelete: (a: Automation) => void;
}

/**
 * One automation, read top to bottom in the order a person asks about it:
 * what is it and when does it run, what did it last find, what was it told to
 * do, how have its runs gone, and the settings nobody needs until they do.
 */
export default function AutomationInspector({
  automation: a,
  reading,
  runId,
  onOpenRun,
  onEdit,
  onDelete,
}: AutomationInspectorProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const modelName = useModelName();
  const now = useNow();
  const openThread = useOpenThread();
  const { pause, resume, trigger, skip, dismiss, busy } = useAutomationMutations();
  const deliveryMethods = a.delivery_config?.methods ?? [];
  const { executions, loading } = useExecutions(a.automation_id, deliveryMethods.length > 0);
  const place = useAutomationPlace();
  const workspaceId = a.workspace_id;
  const workspaceName = workspaceNameOf(useWorkspaceOptions(), workspaceId);
  const delivery = useDeliveryOptions({ workspaceId, enabled: deliveryMethods.length > 0 });
  // The runs' own names, newest first, name a chat the apps no longer list.
  const names = useMemo(
    () =>
      deliveryNames(delivery.options, [
        ...(a.last_execution?.delivery_result ?? []),
        ...executions.flatMap((e) => e.delivery_result ?? []),
      ]),
    [delivery.options, a.last_execution, executions],
  );

  const ui = automationStatusUi(a);
  const { canPause, canResume, canRun, runBusy, canDismiss } = automationActions(a);
  const last = a.last_execution;
  // The opened run is looked for on the list row and in the history this
  // pane loads. There is no reading one run by its id, so one older than
  // that history is not fetched: the newest stands in, and says so.
  const opened = runId
    ? runId === last?.automation_execution_id
      ? last
      : executions.find((e) => e.automation_execution_id === runId) ?? null
    : null;
  const placing = !!runId && !opened && loading;
  const runMissing = !!runId && !opened && !loading;
  const shownRun = opened ?? last;
  const isLatest = shownRun === last;

  // A run opened from the history below brings its report into view.
  const reportRef = useRef<HTMLElement>(null);
  const openedOnMount = useRef(runId);
  useEffect(() => {
    if (openedOnMount.current === runId) return;
    openedOnMount.current = runId;
    reportRef.current?.scrollIntoView?.({ block: 'nearest', behavior: scrollMotion() });
  }, [runId]);

  const kicker = [t(ui.labelKey), place.label(a, workspaceName)];

  return (
    <article className="automation-inspector">
      <div className="automations-kicker flex items-center gap-1.5">
        <StatusGlyph ui={ui} size={12} />
        <span className="truncate">{kicker.join(' · ')}</span>
      </div>
      <h2 className="title-font automation-inspector-title">{a.name}</h2>
      {a.description && <p className="automation-inspector-desc">{a.description}</p>}
      <p className="automation-inspector-schedule">{scheduleSentence(a, t, locale, now)}</p>

      {reading?.meter && (
        <div className="automation-inspector-meter">
          <div className="automation-mono automation-inspector-reading mb-1">{reading.distance}</div>
          {reading.meter}
        </div>
      )}

      <div className="automation-inspector-actions">
        <HeaderButton
          variant="secondary"
          icon={Zap}
          disabled={busy || runBusy || !canRun}
          onClick={() => trigger.mutate(a.automation_id)}
        >
          {t('automation:runNow')}
        </HeaderButton>
        {canPause && (
          <HeaderButton variant="secondary" icon={Pause} disabled={busy} onClick={() => pause.mutate(a.automation_id)}>
            {t('automation:pause')}
          </HeaderButton>
        )}
        {canResume && (
          <HeaderButton variant="secondary" icon={Play} disabled={busy} onClick={() => resume.mutate(a.automation_id)}>
            {t('automation:resume')}
          </HeaderButton>
        )}
        {/* Only while the newest run, the one dismissed, is the one shown:
            an opened older run, or one still being placed, would leave a
            failure dismissed unseen. */}
        {canDismiss && isLatest && !placing && last && (
          <HeaderButton
            variant="secondary"
            icon={EyeOff}
            disabled={busy}
            title={t('automation:dismissHint')}
            onClick={() => dismiss.mutate({ automationId: a.automation_id, executionId: last.automation_execution_id })}
          >
            {t('automation:dismiss')}
          </HeaderButton>
        )}
        <HeaderButton variant="secondary" icon={Pencil} onClick={() => onEdit(a)}>
          {t('automation:edit')}
        </HeaderButton>
        <HeaderButton variant="ghost" icon={Trash2} className="ml-auto hover:text-(color:--color-icon-danger)" onClick={() => onDelete(a)}>
          {t('common.delete')}
        </HeaderButton>
      </div>

      <section ref={reportRef} className="automation-inspector-section">
        <h3 className="automations-kicker">{t(isLatest ? 'automation:latestRun' : 'automation:selectedRun')}</h3>
        {runMissing && <p className="automations-quiet-note automation-run-missing">{t('automation:runNotFound')}</p>}
        {placing ? (
          <ListSkeleton rows={2} />
        ) : shownRun ? (
          <RunCard
            execution={shownRun}
            // Only the newest run links to a fix: an older limit may be long
            // lifted, and in the feed the rail already offers the links.
            links={isLatest ? attentionLinks(a) : []}
            busy={busy}
            onOpen={() => openThread(shownRun.conversation_thread_id)}
            onSkip={() => skip.mutate({ automationId: a.automation_id, executionId: shownRun.automation_execution_id })}
          />
        ) : (
          <p className="automations-quiet-note">{t('automation:noRunsForThis')}</p>
        )}
      </section>

      <section className="automation-inspector-section">
        <h3 className="automations-kicker">{t('automation:instruction')}</h3>
        <Instruction text={a.instruction} />
      </section>

      <section className="automation-inspector-section">
        <h3 className="automations-kicker">{t('automation:runHistory')}</h3>
        {loading ? (
          <ListSkeleton rows={2} />
        ) : executions.length === 0 ? (
          <p className="automations-quiet-note">{t('automation:noRunsForThis')}</p>
        ) : (
          <RunHistory
            executions={executions}
            names={names}
            shownId={placing ? null : shownRun?.automation_execution_id ?? null}
            onOpenRun={onOpenRun}
            onOpen={(threadId) => openThread(threadId)}
          />
        )}
      </section>

      <section className="automation-inspector-section">
        <h3 className="automations-kicker">{t('automation:details')}</h3>
        <dl className="automation-details">
          <dt>{t('automation:detailModel')}</dt>
          <dd>{a.llm_model ? modelName(a.llm_model) : t('automation:defaultModel')}</dd>
          {a.speed && (
            <>
              <dt>{t('automation:speed')}</dt>
              <dd>{t(SPEED_LABELS[a.speed])}</dd>
            </>
          )}
          <dt>{t('automation:threadStrategy')}</dt>
          <dd>{t(a.thread_strategy === 'continue' ? 'automation:continueExisting' : 'automation:newThreadEachRun')}</dd>
          {workspaceName && (
            <>
              <dt>{t('automation:detailWorkspace')}</dt>
              <dd>{workspaceName}</dd>
            </>
          )}
          {deliveryMethods.length > 0 && (
            <>
              <dt>{t('automation:delivery')}</dt>
              <dd>{deliveryMethods.map((m) => deliveryEntryName(m, t, delivery.options, names)).join(', ')}</dd>
            </>
          )}
          <dt>{t('automation:detailFailures')}</dt>
          <dd>{t('automation:failuresOf', { count: a.failure_count, max: a.max_failures })}</dd>
          <dt>{t('automation:detailCreated')}</dt>
          <dd>{formatDateTimeShort(a.created_at, locale)}</dd>
        </dl>
      </section>
    </article>
  );
}

function Instruction({ text }: { text: string }) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const long = text.length > INSTRUCTION_FOLD_CHARS || text.split('\n').length > INSTRUCTION_FOLD_LINES;
  const folded = long && !open;
  return (
    <>
      <div className={cn('automation-instruction', folded && 'is-folded')}>{text}</div>
      {long && (
        <button type="button" className="automation-link mt-2" aria-expanded={open} onClick={() => setOpen((v) => !v)}>
          {t(open ? 'automation:showLess' : 'automation:showAll')}
        </button>
      )}
    </>
  );
}

function RunCard({
  execution: e,
  links,
  busy,
  onOpen,
  onSkip,
}: {
  execution: AutomationExecution;
  links: PageLinkSpec[];
  busy: boolean;
  onOpen: () => void;
  onSkip: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const view = describeRun(e);
  const meta = [t(view.ui.labelKey), formatDateTimeShort(e.started_at ?? e.scheduled_at, locale)];
  if (view.showDuration) meta.push(formatDuration(e.started_at, e.completed_at, t));
  return (
    <div className="automation-report">
      <RunReport
        run={e}
        view={view}
        meta={meta}
        layout="report"
        busy={busy}
        onSkip={onSkip}
        onOpenThread={onOpen}
        links={links}
      />
    </div>
  );
}

/** A delivery recorded before runs said where and how it landed. */
function isLegacyAttempt(d: DeliveryAttempt): boolean {
  return d.via === undefined && d.address === undefined && d.name === undefined && d.error === undefined;
}

function RunHistory({
  executions,
  names,
  shownId,
  onOpenRun,
  onOpen,
}: {
  executions: AutomationExecution[];
  names: DeliveryNames;
  /** The run the report above shows. */
  shownId: string | null;
  onOpenRun: (runId: string) => void;
  onOpen: (threadId: string | null) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <div className="automation-history-scroll">
      <table className="automation-history">
        <thead>
          <tr>
            <th>{t('automation:colResult')}</th>
            <th>{t('automation:colStarted')}</th>
            <th>{t('automation:colTook')}</th>
            <th>{t('automation:delivery')}</th>
            <th aria-label={t('automation:openThread')} />
          </tr>
        </thead>
        <tbody>
          {executions.map((e) => {
            const { ui, showDuration } = describeRun(e);
            // Only a failure's label takes the glyph's color: amber marks
            // liveness on the glyph and never tints words.
            const attempts = e.delivery_result ?? [];
            const errors = [
              ...(ui.danger && e.error_message ? [e.error_message] : []),
              ...attempts.flatMap((d) =>
                !d.success && d.error
                  ? [t('automation:deliveryNamedProblem', { name: deliveryAttemptName(d, t, names), message: d.error })]
                  : [],
              ),
            ];
            const shown = e.automation_execution_id === shownId;
            return (
              <Fragment key={e.automation_execution_id}>
                <tr className={errors.length ? 'has-error' : undefined}>
                  <td>
                    <span className="inline-flex items-center gap-1.5">
                      <StatusGlyph ui={ui} size={12} />
                      <span style={{ color: ui.danger ? ui.color : undefined }}>{t(ui.labelKey)}</span>
                    </span>
                  </td>
                  <td className="automation-mono">
                    {/* Opens this run in the report above, and in the link. */}
                    <button
                      type="button"
                      className="automation-link automation-history-run"
                      aria-current={shown ? 'true' : undefined}
                      onClick={() => onOpenRun(e.automation_execution_id)}
                    >
                      {formatDateTimeShort(e.started_at ?? e.scheduled_at, locale)}
                    </button>
                  </td>
                  <td className="automation-mono">{showDuration ? formatDuration(e.started_at, e.completed_at, t) : ''}</td>
                  <td className="automation-history-delivery">
                    {attempts.map((d, i) => (
                      <span key={`${d.method}|${d.address ?? ''}|${i}`} className="automation-history-attempt">
                        {!d.success && (
                          <AlertCircle className="h-3 w-3 shrink-0" style={{ color: 'var(--color-icon-danger)' }} aria-label={t('automation:runFailed')} />
                        )}
                        {/* Where it landed and how; an older run says only which app. */}
                        {isLegacyAttempt(d) ? deliveryMethodName(d.method, t) : deliveryAttemptLabel(d, t, names)}
                      </span>
                    ))}
                  </td>
                  <td className="text-right">
                    {e.conversation_thread_id && (
                      <button type="button" className="automation-link" onClick={() => onOpen(e.conversation_thread_id)}>
                        {t('automation:open')}
                        <ArrowUpRight className="h-3 w-3" />
                      </button>
                    )}
                  </td>
                </tr>
                {errors.length > 0 && (
                  <tr className="automation-history-error">
                    <td colSpan={5}>
                      {errors.map((error, i) => (
                        <p key={i} className="automation-mono automation-run-error" title={error}>
                          {error}
                        </p>
                      ))}
                    </td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
