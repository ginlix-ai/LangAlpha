import { useId, useState } from 'react';
import { Navigate } from 'react-router';
import { WizardStepHeader } from '@/components/ui/wizard';
import { useOnboardingProgress } from '@/hooks/useOnboardingProgress';
import { canAddThisMac, desktop, isDesktopShell } from '@/lib/desktop';
import { useHereT } from '@/lib/hereT';
import { useThisMacAvailability } from '@/pages/ChatAgent/hooks/useRemoteControl';
import { setupFinished } from '../answers/setupSteps';
import { SetupFooter } from '../SetupFooter';
import { SetupNote, StepError, StepKicker, StepLoadFailed, StepLoading } from '../answers/parts';
import { useSetupFacts } from '../answers/useSetupFacts';
import { leftItems } from './macRoute';
import { ProgressList } from '../answers/ProgressSteps';

const T = 'setup:continueMac';

/**
 * /setup/continue, in the desktop app, for setup a browser started: "Continue
 * setup on this Mac?" with what is left. Continue here makes setup the
 * app's (`setup_on` app, and the browser tab says it moved); I'll finish
 * in the browser hands it back there and leaves the app at its home. A Mac
 * that could be paired and was never asked goes to the pair prompt first,
 * which comes back here.
 */
export default function ContinueStep({ inPlace = false }: { inPlace?: boolean }) {
  const t = useHereT();
  const headingId = useId();
  const setup = useSetupFacts();
  const { update, isUpdating } = useOnboardingProgress();
  // The pairing detour belongs to entry. Never navigate away from a draft.
  const shell = !inPlace && canAddThisMac();
  const availability = useThisMacAvailability({ enabled: shell, poll: false });
  const [saveFailed, setSaveFailed] = useState(false);
  const [choice, setChoice] = useState<'app' | 'browser' | null>(null);
  const progress = setup.progress;

  const done = setupFinished(progress) || setup.next === 'done';
  const unasked = shell && !done && !!progress && progress.this_mac === null
    && availability.offered && availability.added === false;
  // Only the Mac app takes setup over: a browser here (the pair prompt's
  // way on, or the address typed) goes where setup resumes instead.
  if (done || choice === 'browser') return <Navigate to="/" replace />;
  if (!isDesktopShell()) return <Navigate to="/setup" replace />;
  if (setup.progressFailed && !progress) return <StepLoadFailed onRetry={setup.retryProgress} />;
  if (shell && availability.settled && availability.serverFailed) return <StepLoadFailed onRetry={availability.retryServer} />;
  if (setup.factsFailed) return <StepLoadFailed onRetry={setup.retryFacts} />;
  if (progress && !setup.answers) return <Navigate to="/setup" replace />;
  if (unasked) return <Navigate to="/setup/this-mac" replace />;
  if (setup.isLoading || !setup.answers || !setup.facts || !setup.next || (shell && !availability.settled)) {
    return <StepLoading />;
  }

  // An inline choice resumes through the parent's live record.
  if (!inPlace && (progress?.setup_on === 'app' || choice === 'app')) {
    return <Navigate to={setup.nextPath ?? '/setup'} replace />;
  }
  // A Mac by the app alone, however old; a PC once its app can pair it.
  const mac = desktop?.platform === 'darwin' || canAddThisMac();
  const paired = mac && (progress?.this_mac === 'paired' || availability.added === true);
  const items = leftItems(setup.rail, setup.next, setup.answers, { paired, hasWelcome: setup.hasWelcome });
  const choose = async (setupOn: 'app' | 'browser') => {
    setSaveFailed(false);
    try {
      await update({ setup_on: setupOn });
      setChoice(setupOn);
    } catch {
      setSaveFailed(true);
    }
  };

  return (
    <div>
      {mac && <StepKicker>{t(paired ? 'setup:thisMac.paired.title' : `${T}.kickerNotPaired`)}</StepKicker>}
      <WizardStepHeader
        titleId={headingId}
        title={t(mac ? `${T}.title` : `${T}.appTitle`)}
        helper={t(mac && !paired ? `${T}.leadNotPaired` : `${T}.leadPaired`)}
      />
      <ProgressList testId="continue-left">
        {items.map((item, i) => (
          <li key={item} className="flex items-center gap-3 px-4 py-3 text-sm" style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}>
            <span
              aria-hidden="true"
              className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md border text-xs"
              style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-tertiary)' }}
            >
              {i + 1}
            </span>
            {t(item === 'server' ? 'setup:server.title' : `${T}.left.${item}`)}
          </li>
        ))}
      </ProgressList>
      <SetupNote>{t(`${T}.note`)}</SetupNote>
      {saveFailed && <StepError>{t('setup:answers.saveFailed')}</StepError>}
      <SetupFooter
        back={{ label: t(`${T}.inBrowser`), onClick: () => void choose('browser'), disabled: isUpdating }}
        primary={{ label: t(`${T}.here`), onClick: () => void choose('app'), disabled: isUpdating, busy: isUpdating }}
      />
    </div>
  );
}
