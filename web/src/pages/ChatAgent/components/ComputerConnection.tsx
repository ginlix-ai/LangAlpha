/**
 * The Connection section of a tunneled machine's details: its helper's
 * version and transport, the keep-awake choice on a Mac, how a Linux helper
 * is updated, and diagnostics on request. Whether it is connected, and since
 * when, is the connection line's above it (`ConnectionNotes`), so it is not
 * said again here.
 *
 * Checks travel with every failure report on their own, so a machine whose
 * tunnel can't come up shows them without asking. Log lines go only when the
 * person asks for them here, since they name the machine's user, host and
 * folders.
 */
import { useId, useState } from 'react';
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
import { checkLabel, failureWords } from '../utils/connectionLine';
import { helperUpdatesOf, ownConnection } from '../utils/computerStatus';
import { DiagnosticsTimeout } from '../utils/helperDiagnostics';
import { HelperUpdates } from './HelperUpdates';
import { KeepAwakeSetting } from './keepAwakeUi';

type Translate = ReturnType<typeof useTranslation>['t'];

const mutedStyle = { color: 'var(--color-text-tertiary)' } as const;

/**
 * The transport a connected helper said it uses, in words; anything else
 * shows as sent. The helper names a kind after its default port, not the
 * port it dialed: '2022' is SSH straight to the connection server, on
 * whatever port the deployment serves (`gatewayPort`, where the server
 * says), and '443' the same SSH carried over HTTPS.
 */
function transportText(t: Translate, transport: string | null, gatewayPort: number | null): string | null {
  if (!transport) return null;
  if (transport === '2022') {
    return gatewayPort
      ? t('computers:computer.connectionDetails.transportSshPort', { port: gatewayPort })
      : t('computers:computer.connectionDetails.transportSsh');
  }
  if (transport === '443') return t('computers:computer.connectionDetails.transportHttps');
  return transport;
}

export function ComputerConnection({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  const connection = ownConnection(computer);
  const helper = connection?.helper;
  if (!connection || !helper) return null;
  const transport = transportText(t, helper.transport, computer.ssh?.gateway_port ?? null);
  // A failure report's checks, which the helper sent while it couldn't connect.
  const reported = helper.reportedChecks;
  const rows = !!helper.version || !!transport;
  const checks = !!reported && reported.length > 0;
  const keepAwake = connection.keepAwake !== 'unoffered';
  // Only a helper that has said hello, which names its version, answers an
  // ask; an older one, or a tunnel script, never would.
  const diagnostics = !!helper.version;
  const updates = !!helperUpdatesOf(computer.ssh);
  // A tunnel whose helper never said anything otherwise has nothing to show here, and
  // a heading alone would read as a section that failed to load.
  if (!rows && !checks && !keepAwake && !diagnostics && !updates) return null;

  return (
    <section className="computer-details-group" data-testid="computer-connection-details">
      {rows && (
        <dl className="computer-card-spec mt-0">
          {helper.version && (
            <div>
              <dt>{t('computers:computer.connectionDetails.helper', 'Helper')}</dt>
              <dd><span className="truncate font-mono">{helper.version}</span></dd>
            </div>
          )}
          {transport && (
            <div>
              <dt>{t('computers:computer.connectionDetails.transport', 'Transport')}</dt>
              <dd><span className="truncate">{transport}</span></dd>
            </div>
          )}
        </dl>
      )}
      {checks && <CheckRows checks={reported} at={helper.reportedAt} />}
      <KeepAwakeSetting computer={computer} />
      <HelperUpdates computer={computer} />
      {diagnostics && <Diagnostics computer={computer} live={connection.hello} />}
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
          <span>{t('computers:computer.connectionDetails.includeLogs', 'Include recent log lines')}</span>
        </CheckboxChoice>
        <p id={logsHintId} className="pl-5.5 text-[11.5px]" style={mutedStyle}>
          {t('computers:computer.connectionDetails.logsHint', 'Log lines stay on the machine unless this is checked.')}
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
          {t('computers:computer.connectionDetails.diagnose', 'Get diagnostics')}
        </Button>
        {!live && (
          <p id={needsId} className="mt-1 text-[11.5px]" style={mutedStyle}>
            {t('computers:computer.connectionDetails.needsConnection', { name: computer.name })}
          </p>
        )}
      </div>
      <div role="status" aria-live="polite" className="text-xs">
        {asking && (
          <span style={mutedStyle}>{t('computers:computer.connectionDetails.diagnosing', { name: computer.name })}</span>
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
  if (err instanceof DiagnosticsTimeout) return t('computers:computer.connectionDetails.timedOut', { name });
  // A 409 carries the server's reason the machine can't be asked now.
  if (apiErrorStatus(err) === 409) return apiErrorReason(err, t) ?? t('computers:computer.connectionDetails.failed');
  return t('computers:computer.connectionDetails.failed', "Couldn't get diagnostics.");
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
            {t('computers:computer.connectionDetails.logLines', { count: lines.length })}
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
        {at ? t('computers:computer.connectionDetails.collected', { time: relativeTime(at, locale, now) }) : t('computers:computer.connectionDetails.checks', 'Checks')}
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
              {check.ok ? t('computers:computer.connectionDetails.passed', 'Passed') : failureWords(t, check.failure)}
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}
