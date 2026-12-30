/**
 * What the pair prompt shows for each stage of `useThisMacPairing`: this Mac
 * or PC unpaired with what pairing means, then the app's own steps (Remote
 * control, Login Items, pairing; on a PC its Linux environment and, where
 * Windows needs one, a restart), then the machine as a computer. The page around it
 * owns the title and the footer, so the computer step can show it too.
 */
import { BRAND_NAME } from '@/config/brand';
import { useHereT } from '@/lib/hereT';
import { AlertTriangle, Check, Laptop } from 'lucide-react';
import { CreateRefusal } from '@/pages/ChatAgent/components/addComputer';
import { KeepAwakeQuestion } from '@/pages/ChatAgent/components/keepAwakeUi';
import { ArtFrame } from '@/pages/ChatAgent/components/machineArt/ArtFrame';
import { MachineArt } from '@/pages/ChatAgent/components/machineArt/MachineArt';
import { LinuxChoice, RestartNotice, SetupSteps } from '@/pages/ChatAgent/components/remoteControlSetup';
import { appOnPc, type RemoteControlStatus } from '@/lib/desktop';
import { Group } from '@/components/modelAccess/parts';
import { ROW_CARD } from '@/components/modelAccess/rowCard';
import { cn } from '@/lib/utils';
import { AccessRow } from '@/components/modelAccess/AccessRow';
import { RowButton, SetupNote } from '../answers/parts';
import { ProgressList, ProgressStep, type ProgressState } from '../answers/ProgressSteps';
import type { PairStage, ThisMacPairing } from './useThisMacPairing';

const T = 'setup:thisMac';

/** Where the Login Items and pairing steps stand at each stage past the ask. */
const STEP_STATES: Record<Exclude<PairStage, 'ask' | 'confirm' | 'restart'>, { login: ProgressState; pair: ProgressState }> = {
  approval: { login: 'active', pair: 'todo' },
  pairing: { login: 'done', pair: 'active' },
  failed: { login: 'done', pair: 'failed' },
  paired: { login: 'done', pair: 'done' },
};

const elapsed = (seconds: number) => `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`;

function Points({ account }: { account: string }) {
  const t = useHereT();
  return (
    <>
      <ul className={cn(ROW_CARD, 'mt-3 overflow-hidden text-sm')} style={{ color: 'var(--color-text-primary)' }}>
        {(['run', 'closed', 'off'] as const).map((key) => (
          <li key={key} className="flex items-start gap-3 px-4 py-3">
            <Check aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
            <span>{t(`${T}.point.${key}`)}</span>
          </li>
        ))}
      </ul>
      <SetupNote icon={<AlertTriangle />}>
        {account ? t(`${T}.account`, { account }) : t(`${T}.accountUnnamed`)}
      </SetupNote>
    </>
  );
}

export function ThisMacPairingBody({ pairing, status }: { pairing: ThisMacPairing; status: RemoteControlStatus | null | undefined }) {
  const t = useHereT();
  const pc = appOnPc();
  const { stage, error, computer } = pairing;

  if (stage === 'ask' || stage === 'confirm') {
    return (
      <div data-testid="this-mac-ask">
        <ArtFrame className="is-preview" tl={t(`${T}.art.thisMac`)} tr={t(`${T}.art.notPaired`)}>
          <MachineArt art={pc ? 'linux' : 'macbook'} state="off" label={t(`${T}.art.thisMac`)} />
        </ArtFrame>
        <Points account={status?.account ?? ''} />
        <LinuxChoice state={pairing.setup} linux={status?.supported ? status.linux : undefined} disabled={stage === 'confirm'} className="mt-4" />
      </div>
    );
  }

  if (stage === 'restart') return <RestartNotice carriesOn />;

  const { login, pair } = STEP_STATES[stage];
  const refusal = error && <CreateRefusal message={error} onTakeOver={pairing.takeOver ? pairing.takeOverFolder : undefined} />;
  return (
    <div data-testid={`this-mac-${stage}`}>
      {pairing.setup.inSteps ? (
        stage === 'failed' ? refusal : stage !== 'paired' && (
          <SetupSteps state={pairing.setup} connecting={pairing.setup.phase.kind !== 'working' || pairing.setup.phase.stage === 'connecting'} />
        )
      ) : <ProgressList>
        <ProgressStep n={1} state="done" title={t(`${T}.step.on`)} />
        <ProgressStep n={2} state={login} title={t(`${T}.step.loginItems`)}>
          <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t(`${T}.step.loginItemsDetail`)}</p>
          <Group>
            <AccessRow
              icon={<Laptop />}
              name={BRAND_NAME}
              detail={t(`${T}.step.loginItemsPath`)}
              wrapDetail
              action={<RowButton onClick={pairing.retry}>{t(`${T}.openLoginItems`)}</RowButton>}
            />
          </Group>
        </ProgressStep>
        <ProgressStep n={3} state={pair} title={t(`${T}.step.pairing`)}>
          {stage === 'failed' ? refusal : (
            <p role="status" className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {t(`${T}.step.pairingDetail`, { elapsed: elapsed(pairing.elapsedSeconds) })}
            </p>
          )}
        </ProgressStep>
      </ProgressList>}
      {computer && (
        <div className="mt-3">
          <Group>
            <AccessRow
              testId="this-mac-computer"
              icon={<Laptop />}
              name={computer.name}
              detail={[computer.ssh?.username, computer.ssh?.distro].filter(Boolean).join(' · ')}
              status="connected"
            />
          </Group>
          {stage === 'paired' && <KeepAwakeQuestion computer={computer} className="mt-4" />}
        </div>
      )}
    </div>
  );
}
