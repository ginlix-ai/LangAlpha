/**
 * The Connection section of a tunneled machine's details: its helper's
 * version and transport, the keep-awake choice on a Mac, and diagnostics on
 * request. Whether it is connected, and since when, is the connection line's
 * above it (`ConnectionNote`), so it is not said again here.
 *
 * Checks travel with every failure report on their own, so a machine whose
 * tunnel can't come up shows them without asking. Log lines go only when the
 * person asks for them here, since they name the machine's user, host and
 * folders.
 */
import { useId, useState, type Ref } from 'react';
import { useTranslation } from 'react-i18next';
import { Check, X } from 'lucide-react';

import { apiErrorReason, apiErrorStatus } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { CheckboxChoice } from '@/components/ui/choice';
import { Loader } from '@/components/ui/loader';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import type { Computer, HelperCheck, HelperDiagnostics } from '@/types/api';

import { useHelperDiagnostics } from '../hooks/useHelperDiagnostics';
import { checkLabel, failureWords, reportedChecks } from '../utils/computerHealth';
import { ownConnection } from '../utils/computerStatus';
import { DiagnosticsTimeout } from '../utils/helperDiagnostics';
import { offersKeepAwake } from './keepAwake';
import { KeepAwakeSetting } from './keepAwakeUi';

type Translate = ReturnType<typeof useTranslation>['t'];

const mutedStyle = { color: 'var(--color-text-tertiary)' } as const;

/** The helper names its transport by port: SSH on 2022, or the same SSH carried over HTTPS on 443. */
const TRANSPORTS: Record<string, string> = {
  '2022': 'computer.connectionDetails.transportSsh',
  '443': 'computer.connectionDetails.transportHttps',
};

/** The transport a connected helper said it uses, in words; anything else shows as sent. */
function transportText(t: Translate, transport: unknown): string | null {
  if (typeof transport !== 'string' || !transport) return null;
  const key = TRANSPORTS[transport];
  return key ? t(key) : transport;
}

export function ComputerConnection({ computer, keepAwakeRef }: {
  computer: Computer;
  /** Where the details land on the keep-awake choice. */
  keepAwakeRef?: Ref<HTMLDivElement>;
}) {
  const { t } = useTranslation();
  const connection = ownConnection(computer);
  if (!connection || !computer.ssh?.tunnel) return null;
  const health = computer.ssh.health ?? null;
  // What a hello said, while that hello's tunnel is the one up.
  const live = connection.hello;
  const transport = live ? transportText(t, health?.detail?.transport) : null;
  // A failure report's checks, which the helper sent while it couldn't connect.
  const reported = connection.tunnelUp ? null : reportedChecks(health);
  const rows = !!health?.helper_version || !!transport;
  const checks = !!reported && reported.length > 0;
  const keepAwake = offersKeepAwake(computer);
  // Only a helper that has said hello, which names its version, answers an
  // ask; an older one, or a tunnel script, never would.
  const diagnostics = !!health?.helper_version;
  // A tunnel whose helper never said anything has nothing to show here, and
  // a heading alone would read as a section that failed to load.
  if (!rows && !checks && !keepAwake && !diagnostics) return null;

  return (
    <section className="computer-details-group" data-testid="computer-connection-details">
      <h3 className="computer-details-title">{t('computer.connectionDetails.title', 'Connection')}</h3>
      {rows && (
        <dl className="computer-card-spec mt-0">
          {health?.helper_version && (
            <div>
              <dt>{t('computer.connectionDetails.helper', 'Helper')}</dt>
              <dd><span className="truncate font-mono">{health.helper_version}</span></dd>
            </div>
          )}
          {transport && (
            <div>
              <dt>{t('computer.connectionDetails.transport', 'Transport')}</dt>
              <dd><span className="truncate">{transport}</span></dd>
            </div>
          )}
        </dl>
      )}
      {checks && <CheckRows checks={reported} at={health?.reported_at ?? null} />}
      <KeepAwakeSetting computer={computer} ref={keepAwakeRef} />
      {diagnostics && <Diagnostics computer={computer} live={live} />}
    </section>
  );
}

function Diagnostics({ computer, live }: { computer: Computer; live: boolean }) {
  const { t } = useTranslation();
  const logsHintId = useId();
  const needsId = useId();
  const [logs, setLogs] = useState(false);
  const { ask: diagnostics, report } = useHelperDiagnostics(computer.computer_id);
  const asking = diagnostics.isPending;

  return (
    <div className="mt-4 flex flex-col gap-2" data-testid="computer-diagnostics">
      <div className="flex flex-col gap-0.5">
        <CheckboxChoice
          checked={logs}
          onCheckedChange={setLogs}
          disabled={asking || !live}
          aria-describedby={logsHintId}
          className="gap-2 text-xs"
          style={{ color: 'var(--color-text-primary)' }}
        >
          <span>{t('computer.connectionDetails.includeLogs', 'Include recent log lines')}</span>
        </CheckboxChoice>
        <p id={logsHintId} className="pl-5.5 text-[11.5px]" style={mutedStyle}>
          {t('computer.connectionDetails.logsHint', 'Log lines stay on the machine unless this is checked.')}
        </p>
      </div>
      <div>
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={asking || !live}
          aria-busy={asking}
          aria-describedby={live ? undefined : needsId}
          onClick={() => diagnostics.mutate({ logs })}
        >
          {asking && <Loader size={12} />}
          {t('computer.connectionDetails.diagnose', 'Get diagnostics')}
        </Button>
        {!live && (
          <p id={needsId} className="mt-1 text-[11.5px]" style={mutedStyle}>
            {t('computer.connectionDetails.needsConnection', { name: computer.name })}
          </p>
        )}
      </div>
      <div role="status" aria-live="polite" className="text-xs">
        {asking && (
          <span style={mutedStyle}>{t('computer.connectionDetails.diagnosing', { name: computer.name })}</span>
        )}
        {!asking && diagnostics.isError && (
          <span style={{ color: 'var(--color-icon-danger)' }}>
            {diagnosticsError(t, diagnostics.error, computer.name)}
          </span>
        )}
      </div>
      {report && !asking && <DiagnosticsReport report={report} />}
    </div>
  );
}

function diagnosticsError(t: Translate, err: unknown, name: string): string {
  if (err instanceof DiagnosticsTimeout) return t('computer.connectionDetails.timedOut', { name });
  // A 409 carries the server's reason the machine can't be asked now.
  if (apiErrorStatus(err) === 409) return apiErrorReason(err, t) ?? t('computer.connectionDetails.failed');
  return t('computer.connectionDetails.failed', "Couldn't get diagnostics.");
}

function DiagnosticsReport({ report }: { report: HelperDiagnostics }) {
  const { t } = useTranslation();
  const lines = report.log_tail ?? [];
  return (
    <>
      <CheckRows checks={report.checks} at={report.collected_at} />
      {lines.length > 0 && (
        <details className="text-xs" data-testid="computer-diagnostics-logs">
          <summary className="cursor-pointer" style={{ color: 'var(--color-text-secondary)' }}>
            {t('computer.connectionDetails.logLines', { count: lines.length })}
          </summary>
          <pre
            className="mt-1.5 max-h-56 overflow-auto rounded-md border p-2 font-mono text-[11px] leading-relaxed whitespace-pre"
            style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-bg-input)', color: 'var(--color-text-secondary)' }}
          >
            {lines.join('\n')}
          </pre>
        </details>
      )}
    </>
  );
}

/** Each check passed or failed, the failure in words. */
function CheckRows({ checks, at }: { checks: HelperCheck[]; at: string | null }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  return (
    <div className="mt-2 flex flex-col gap-1" data-testid="computer-checks">
      <p className="text-[11.5px]" style={mutedStyle}>
        {at ? t('computer.connectionDetails.collected', { time: relativeTime(at, locale, now) }) : t('computer.connectionDetails.checks', 'Checks')}
      </p>
      <ul className="flex flex-col gap-1 text-xs">
        {checks.map((check) => (
          <li key={check.name} className="flex items-center justify-between gap-3" data-ok={check.ok}>
            <span className="flex min-w-0 items-center gap-1.5" style={{ color: 'var(--color-text-primary)' }}>
              {check.ok ? (
                <Check aria-hidden="true" className="size-3 flex-none" style={{ color: 'var(--color-success)' }} />
              ) : (
                <X aria-hidden="true" className="size-3 flex-none" style={{ color: 'var(--color-icon-danger)' }} />
              )}
              <span className="truncate">{checkLabel(t, check.name)}</span>
            </span>
            <span className="flex-none text-right" style={check.ok ? mutedStyle : { color: 'var(--color-icon-danger)' }}>
              {check.ok ? t('computer.connectionDetails.passed', 'Passed') : failureWords(t, check.failure)}
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}
