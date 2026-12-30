import React, { useState } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, Gauge, Info } from 'lucide-react';
import { errorLinkKey, type ErrorLinkSpec, type PageLinkSpec, type StructuredError } from '@/utils/rateLimitError';
import { parseErrorMessage } from '@/pages/ChatAgent/utils/parseErrorMessage';
import { usePlanClock } from '@/hooks/useClaudeCodePlan';
import { cn } from '@/lib/utils';
import { isDesktopShell } from '@/lib/desktop';
import { useModelName } from '@/hooks/useModelName';
import {
  failureTone, isReportable, planStopCopy, planStopOf, UPSTREAM_HINT_I18N_KEY, upstreamFailureCopy, type PlanStop, type UpstreamErrorHint,
} from '@/lib/upstreamFailure';
import { ReportDialog } from '@/components/report/ReportDialog';
import { useReportsEnabled } from '@/hooks/useReportsEnabled';
import { MediumActionLink } from '@/pages/ChatAgent/components/MediumActionLink';
import { RuleStopRow } from '@/components/organization/RuleStopRow';
import { RuleRow } from '@/components/organization/RuleRow';
import { Button } from './button';
import { NoticePanel } from './notice-panel';
import { ComputerRefusal } from '@/pages/ChatAgent/components/ComputerRefusal';

interface ErrorBannerProps {
  error: string | StructuredError | null | undefined;
  className?: string;
  style?: React.CSSProperties;
  /** The thread a failed turn belongs to. With it, a failure the server
   *  classified offers "Report this", which sends the failure to the team. */
  reportThreadId?: string;
}

export function ErrorLink(link: ErrorLinkSpec): React.ReactElement {
  if (link.kind !== undefined) return <ComputerRefusal refusal={link} />;
  return <PageLink {...link} />;
}

function PageLink({ url, label, labelKey, external, console: consolePage, resize }: PageLinkSpec): React.ReactElement {
  const navigate = useNavigate();
  const { t } = useTranslation();
  if (resize) return <MediumActionLink computerId={resize} />;
  // A leading slash is not enough to claim a URL as ours: with a path-shaped
  // VITE_PLATFORM_URL the account portal answers on /account/*, same origin but
  // a different app, and routing to it lands on our catch-all with no network
  // request at all. So the call site declares `external` and we believe it.
  const isRouterPath = !external && !consolePage && url.startsWith('/') && !url.startsWith('//');
  // Cross-origin URLs (an upstream provider's status page) open in a new tab so
  // the chat survives the detour; `external` asks for the same treatment on our
  // own origin, for banners whose state would not survive a navigation. The
  // desktop app shows the console in this window instead.
  const opensNewTab = consolePage ? !isDesktopShell() : external || (!isRouterPath && (() => {
    try {
      return new URL(url, window.location.href).origin !== window.location.origin;
    } catch {
      return false;
    }
  })());
  return (
      <a
        href={url}
        {...(opensNewTab && { target: '_blank', rel: 'noopener noreferrer' })}
        onClick={(e) => {
          if (isRouterPath) {
            e.preventDefault();
            navigate(url);
          }
        }}
        style={{ textDecoration: 'underline', fontWeight: 500 }}
      >
        {labelKey ? t(labelKey) : label}
      </a>
  );
}

/** The quiet line a notice reads as: nothing failed, so no error colors.
 *  An `action` follows the message in its flow, so a narrow line wraps it
 *  with the words rather than squeezing them, and stays out of what is
 *  announced: only the message is read out. */
export function NoticeLine({ message, action, className, style }: {
  message: string; action?: React.ReactNode; className?: string; style?: React.CSSProperties;
}): React.ReactElement {
  const live = { role: 'status', 'aria-live': 'polite' as const };
  return (
    <div
      className={`flex items-center gap-2 text-xs ${className ?? ''}`}
      {...(action ? {} : live)}
      style={{ backgroundColor: 'var(--color-bg-page)', color: 'var(--color-text-tertiary)', ...style }}
    >
      <Info aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
      <span className="min-w-0 wrap-break-word">
        {action ? <><span {...live}>{message}</span> {action}</> : message}
      </span>
    </div>
  );
}

/** What a stopped turn's card offers where the turn can be run again:
 *  retry it now (the user may have fixed the cause: another account, usage
 *  credits on, their computer back), or on a model picked first. */
export interface TurnErrorActions {
  retry: () => void;
  otherModel?: () => void;
}

/** A reset limit's line in the transcript: the thread's quiet notice. */
const transcriptNotice = (text: string, action?: React.ReactNode): React.ReactNode => (
  <NoticeLine message={text} className="py-1.5" action={action} />
);

/** A plan's limit, worded in the reader's zone: the plan working, not a
 *  failure, so the neutral row a limit reads as (`RuleRow`), not an error's
 *  colors, with what the turn can do instead (`actions`). Once the limit has
 *  reset the account is back to normal, and the row gives way to what
 *  `settled` draws from the sentence saying when it reset, with Retry, the
 *  one way on that still matters. The plan clock's per-minute tick redraws
 *  only this leaf, so that happens on its own at the reset. */
export function PlanStopRow({ stop, className, actions, settled = transcriptNotice }: {
  stop: PlanStop;
  className?: string;
  actions?: TurnErrorActions;
  settled?: (text: string, action?: React.ReactNode) => React.ReactNode;
}): React.ReactElement {
  const { t } = useTranslation();
  const { title, text, settled: reset } = planStopCopy(t, stop, usePlanClock());
  const retryLabel = t('models:claudeCodePlan.retryNow');
  if (reset) {
    const retry = actions && (
      <button type="button" onClick={actions.retry} className="tap-target underline underline-offset-2 font-medium">
        {retryLabel}
      </button>
    );
    return <>{settled(text, retry)}</>;
  }
  const buttons = actions && (
    <>
      {actions.otherModel && <Button size="sm" onClick={actions.otherModel}>{t('models:claudeCodePlan.otherModel')}</Button>}
      <Button size="sm" variant="outline" onClick={actions.retry}>{retryLabel}</Button>
    </>
  );
  return <RuleRow icon={Gauge} title={title} body={text} buttons={buttons} className={className} />;
}

/** The error line a report carries. The payer, reason and models ride on it so
 *  whoever reads the report sees at once whose account failed, what the
 *  provider said of it and which model's provider to look at: on credits the
 *  account is the service's own, and only the model names it. A reply that
 *  could not be loaded ran to the end, so it is not reported as a failure. */
function reportErrorType(error: StructuredError, unloaded: boolean): string {
  if (unloaded) return 'replay_unavailable';
  if (error.kind !== 'upstream') return 'internal_error';
  const tried = error.attemptedModels?.map((m) => m.model) ?? [];
  const models = tried.length > 1 ? tried.join(' → ') : error.model ?? tried[0];
  return [
    `upstream_error${error.statusCode ? ` ${error.statusCode}` : ''}`, error.payer, error.reason, models,
  ].filter(Boolean).join(' · ').slice(0, 200);
}

/** "Report this" and its dialog, for a turn that failed. */
export function ReportFailure({ error, threadId, unloaded = false }: {
  error: StructuredError; threadId: string; unloaded?: boolean;
}): React.ReactElement | null {
  const { t } = useTranslation();
  const enabled = useReportsEnabled();
  const [open, setOpen] = useState(false);
  if (!enabled) return null;
  const type = reportErrorType(error, unloaded);
  return (
    <>
      <button
        type="button"
        onClick={() => setOpen(true)}
        className="tap-target self-start text-xs underline underline-offset-2 opacity-90 hover:opacity-100"
      >
        {t('chatView:report.bannerAction')}
      </button>
      <ReportDialog
        open={open}
        onOpenChange={setOpen}
        subject={{
          event: 'error_report',
          source: 'error_banner',
          threadId,
          runId: error.runId,
          error: { type, message: error.message },
        }}
      />
    </>
  );
}

/** What to check or try, under a failure the server classified. */
export function FailureHints({ hints }: { hints: readonly UpstreamErrorHint[] }): React.ReactElement {
  const { t } = useTranslation();
  return (
    <ul className="list-disc pl-4 flex flex-col gap-0.5 text-xs">
      {hints.map((h) => (
        <li key={h}>{t(UPSTREAM_HINT_I18N_KEY[h] ?? h)}</li>
      ))}
    </ul>
  );
}

export function ErrorBanner({ error, className, style, reportThreadId }: ErrorBannerProps): React.ReactElement | null {
  const { t } = useTranslation();
  const name = useModelName();
  if (!error) return null;

  // A rule's refusal: nothing failed either, so a neutral row with its fix.
  if (typeof error === 'object' && error.ruleStop) {
    return <RuleStopRow stop={error.ruleStop} message={error.message} className={className} />;
  }

  // Nothing failed: the same quiet row as the thread's other notices.
  const notice = (message: string) => <NoticeLine message={message} className={cn('px-3 py-1.5', className)} style={style} />;
  if (typeof error === 'object' && error.kind === 'notice') return notice(error.message);

  if (typeof error === 'object' && 'message' in error) {
    const err = error as StructuredError;
    const stop = planStopOf(err);
    if (stop) return <PlanStopRow stop={stop} className={className} settled={notice} />;
    // Worded by who pays the provider: see `upstreamFailureCopy`.
    const upstream = err.kind === 'upstream' ? upstreamFailureCopy(err, t, name) : null;
    const headline = err.kind === 'internal' ? t('chatView:chat.errorInternalHeadline') : upstream?.headline;
    const message = upstream ? (upstream.detail ?? '') : err.message;
    const hasHints = err.kind === 'upstream' && err.hints && err.hints.length > 0;
    return (
      <NoticePanel role="alert" icon={AlertTriangle} tone={failureTone(err)} title={headline} className={className} style={style}>
        {upstream?.source && <div>{upstream.source}</div>}
        {/* A failure the server reports by its outcome alone has no text,
            and its headline is the whole message. */}
        {(message || (err.links && err.links.length > 0)) && (
          <div>
            {message}
            {err.links?.map((l, i) => (
              <React.Fragment key={errorLinkKey(l)}>
                {i === 0 ? ' ' : <span aria-hidden="true"> · </span>}
                <ErrorLink {...l} />
              </React.Fragment>
            ))}
          </div>
        )}
        {hasHints && <FailureHints hints={err.hints!} />}
        {reportThreadId && isReportable(err) && (
          <ReportFailure error={err} threadId={reportThreadId} />
        )}
      </NoticePanel>
    );
  }

  const parsed = parseErrorMessage(error as string, t);
  return (
    <NoticePanel role="alert" icon={AlertTriangle} tone="danger" title={parsed.detail ? parsed.title : undefined} className={className} style={style}>
      {parsed.detail || parsed.title}
    </NoticePanel>
  );
}

export default ErrorBanner;
