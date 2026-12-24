import { useId, useState } from 'react';
import { isDesktopShell } from '@/lib/desktop';
import { Navigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { ExternalLink, Laptop } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Loader } from '@/components/ui/loader';
import { WizardStepHeader } from '@/components/ui/wizard';
import { DESKTOP_DOWNLOAD_URL } from '@/config/supportLinks';
import { useOnboardingProgress } from '@/hooks/useOnboardingProgress';
import { useUser } from '@/hooks/useUser';
import { ArtFrame } from '@/pages/ChatAgent/components/machineArt/ArtFrame';
import { MachineArt } from '@/pages/ChatAgent/components/machineArt/MachineArt';
import { setupFinished } from '../answers/setupSteps';
import { SetupFooter } from '../SetupFooter';
import { Group } from '@/components/modelAccess/parts';
import { AccessRow } from '@/components/modelAccess/AccessRow';
import { SetupNote, StepError, StepKicker, StepLoading } from '../answers/parts';
import { useSetupFacts } from '../answers/useSetupFacts';
import { ProgressList, ProgressStep } from '../answers/ProgressSteps';

const T = 'setup:mac';

/**
 * /setup/mac, in a browser: setup continues in the Mac app, which pairs the
 * Mac. Get the app (then the tab waits, `setup_on` mac_pending), and once
 * the app says Continue here (`app`) the tab shows where setup went and
 * follows it to the first chat when it is done. Handed back to the browser,
 * the tab resumes setup here. The record is read every few seconds, since
 * the app is another device as far as this tab knows. The wait and what the
 * tab saw of the app are the account's, so another account signing in here
 * starts the page over.
 */
export default function MacHandoffStep({ inPlace = false }: { inPlace?: boolean }) {
  const { user } = useUser();
  const setup = useSetupFacts();
  if (isDesktopShell()) return <Navigate to="/setup" replace />;
  return <MacHandoff key={user?.user_id ?? ''} inPlace={inPlace} email={user?.email} setup={setup} />;
}

function MacHandoff({ inPlace, email, setup }: {
  inPlace: boolean;
  email?: string | null;
  setup: ReturnType<typeof useSetupFacts>;
}) {
  const { t } = useTranslation();
  const headingId = useId();
  const { update, isUpdating } = useOnboardingProgress();
  const [action, setAction] = useState<'download' | 'back' | 'continue' | null>(null);
  const [saveFailed, setSaveFailed] = useState(false);
  const progress = setup.progress;
  const setupOn = progress?.setup_on ?? null;

  // A poll can see the browser's own Back write before its response.
  // Let that choice take precedence over automatic hand-back.
  const appHas = setupOn === 'app' || setupOn === 'mac_pending';
  const [sawApp, setSawApp] = useState(false);
  if (appHas && !sawApp) setSawApp(true);
  if (!progress) return <StepLoading />;
  if (setupFinished(progress)) return <Navigate to="/chat" replace />;
  const handedBack = sawApp && setupOn === 'browser';
  if (handedBack && isUpdating) return <StepLoading />;
  if (!inPlace) {
    if (action === 'back') return <Navigate to="/setup/computer" />;
    if (action === 'continue' || handedBack) {
      return <Navigate to={setup.nextPath ?? '/setup'} replace />;
    }
  }

  const state = setupOn === 'app' ? 'moved' : action === 'download' || setupOn === 'mac_pending' ? 'waiting' : 'get';
  const mac = [...setup.ownComputers]
    .filter((c) => c.ssh?.helper)
    .sort((a, b) => (b.created_at ?? '').localeCompare(a.created_at ?? ''))[0] ?? null;

  const choose = async (next: 'download' | 'back' | 'continue') => {
    setSaveFailed(false);
    if (next === 'download') {
      if (!DESKTOP_DOWNLOAD_URL) return;
      window.open(DESKTOP_DOWNLOAD_URL, '_blank', 'noopener,noreferrer');
    }
    if (next === 'back' && !appHas && action !== 'download') {
      setAction('back');
      return;
    }
    try {
      await update({ setup_on: next === 'download' ? 'mac_pending' : 'browser' });
      setAction(next);
    } catch {
      setSaveFailed(true);
    }
  };
  // The app owner alone tells us nothing about the desktop OS.
  const appOnly = state === 'moved' && !mac && progress.this_mac !== 'paired';

  return (
    <div data-testid={`mac-handoff-${state}`}>
      {!appOnly && <StepKicker>{t(`${T}.kicker`)}</StepKicker>}
      <WizardStepHeader
        titleId={headingId}
        title={t(appOnly ? `${T}.moved.open` : `${T}.${state}.title`)}
        helper={appOnly ? t(`${T}.moved.appNote`) : state === 'moved'
          ? (mac ? t(`${T}.moved.lead`, { name: mac.name }) : t(`${T}.moved.leadUnnamed`))
          : t(`${T}.${state}.lead`)}
      />

      {state === 'get' && (
        <ProgressList>
          <ProgressStep n={1} state="active" title={t(`${T}.get.step1`)}>
            {DESKTOP_DOWNLOAD_URL && (
              <Button type="button" size="sm" onClick={() => void choose('download')} disabled={isUpdating} className="gap-1.5 self-start">
                {t(`${T}.get.download`)}
                <ExternalLink aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            )}
          </ProgressStep>
          <ProgressStep n={2} state="todo" title={email ? t(`${T}.get.step2`, { email }) : t(`${T}.get.step2Unnamed`)} />
          <ProgressStep n={3} state="todo" title={t(`${T}.get.step3`)} />
        </ProgressList>
      )}

      {state === 'waiting' && (
        <>
          <ArtFrame className="is-preview" tl={t(`${T}.waiting.artOs`)} tr={t(`${T}.waiting.artStatus`)}>
            <MachineArt art="macbook" state="prep" label={t(`${T}.waiting.artLabel`)} />
          </ArtFrame>
          <p role="status" className="mt-4 flex items-center gap-2 text-sm" style={{ color: 'var(--color-text-secondary)' }}>
            <Loader size={12} style={{ color: 'var(--color-accent-primary)' }} />
            {t(`${T}.waiting.live`)}
          </p>
        </>
      )}

      {state === 'moved' && !appOnly && (
        <>
          <Group>
            <AccessRow
              testId="mac-handoff-mac"
              icon={<Laptop />}
              name={mac?.name ?? t(`${T}.moved.yourMac`)}
              detail={t(`${T}.moved.open`)}
              wrapDetail
              status={mac ? 'paired' : undefined}
            />
          </Group>
          <SetupNote>{t(`${T}.moved.note`)}</SetupNote>
        </>
      )}

      {saveFailed && <StepError>{t('setup:answers.saveFailed')}</StepError>}
      <SetupFooter
        back={!inPlace && setup.answers?.runsOn === 'own_computer'
          ? { label: t('setup:back'), onClick: () => void choose('back'), disabled: isUpdating }
          : null}
        skip={{ label: t(`${T}.continueHere`), onClick: () => void choose('continue'), disabled: isUpdating }}
      />
    </div>
  );
}
