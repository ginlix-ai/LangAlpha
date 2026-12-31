/**
 * Adding this Mac or PC by remote control, in the desktop app.
 *
 * Nothing happens until the user has read what it means and said so: the
 * agent gets everything their account there can do, keeps it after the app
 * closes, and takes direction from whoever signs in to their account. Then the
 * helper bundled with the app pairs the Mac and holds a tunnel open, and the
 * flow ends on the same summary as the SSH pairing. A PC is set up with a
 * Linux environment first, which takes long enough to be shown step by step.
 * The words are a Mac's or a PC's by `useHereT`. The state is
 * `remoteControlSetupState.ts`.
 */
import { useId } from 'react';
import { KeyRound, Pause, Power, RotateCcw, Settings, Terminal, Users, type LucideIcon } from 'lucide-react';
import type { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { CheckboxChoice } from '@/components/ui/choice';
import { NoticePanel } from '@/components/ui/notice-panel';
import { Select } from '@/components/ui/select';
import type { RemoteControlStatus } from '@/lib/desktop';
import { useHereT } from '@/lib/hereT';
import { cn } from '@/lib/utils';
import { ProgressList, ProgressStep, type ProgressState } from '@/pages/Setup/answers/ProgressSteps';

import { SETUP_STEPS, type RemoteControlSetupState } from './remoteControlSetupState';
import { ReadySummary, Working } from './sshSetup';

const primaryStyle = { color: 'var(--color-text-primary)' } as const;
const labelStyle = { color: 'var(--color-text-secondary)' } as const;
const mutedStyle = { color: 'var(--color-text-tertiary)' } as const;
const dangerStyle = { color: 'var(--color-icon-danger)' } as const;

/** What the user agrees to, in the order the risk reaches them, then how to stop it. */
const POINTS: { key: string; icon: LucideIcon }[] = [
  { key: 'computers:computer.remoteControl.meansAccess', icon: Terminal },
  { key: 'computers:computer.remoteControl.meansCredentials', icon: KeyRound },
  { key: 'computers:computer.remoteControl.meansAccount', icon: Users },
  { key: 'computers:computer.remoteControl.meansBackground', icon: Power },
  { key: 'computers:computer.remoteControl.stop', icon: Pause },
];

/** The Linux environments of the person's own a PC's setup may use, from the shell's status. */
type LinuxEnvironments = Extract<RemoteControlStatus, { supported: true }>['linux'];

/** The option's value for a new environment; no name the shell gives one is empty. */
const NEW_LINUX = '';

/** Where on the PC the agent works, for a person with a Linux environment of their own: a new one unless they say otherwise. */
export function LinuxChoice({ state, linux, disabled = false, className }: {
  state: Pick<RemoteControlSetupState, 'linux' | 'setLinux'>;
  linux: LinuxEnvironments;
  /** Once a try has taken the choice up. */
  disabled?: boolean;
  className?: string;
}) {
  const t = useHereT();
  const id = useId();
  if (!linux?.length) return null;
  return (
    <div className={cn('flex flex-col gap-1.5 text-xs', className)} data-testid="remote-control-linux">
      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1.5">
        <label htmlFor={id} className="font-medium" style={labelStyle}>{t('computers:computer.remoteControl.linux.label')}</label>
        <Select
          id={id}
          className="w-64 max-w-full"
          value={state.linux ?? NEW_LINUX}
          onChange={(e) => state.setLinux(e.target.value === NEW_LINUX ? null : e.target.value)}
          disabled={disabled}
          aria-describedby={`${id}-hint`}
        >
          <option value={NEW_LINUX}>{t('computers:computer.remoteControl.linux.new')}</option>
          {linux.map(({ id: own, name }) => <option key={own} value={own}>{name}</option>)}
        </Select>
      </div>
      <p id={`${id}-hint`} style={mutedStyle}>
        {t(state.linux ? 'computers:computer.remoteControl.linux.ownHint' : 'computers:computer.remoteControl.linux.newHint')}
      </p>
    </div>
  );
}

function Disclosure({ state, account, linux, busy }: {
  state: RemoteControlSetupState;
  account: string;
  linux: LinuxEnvironments;
  busy: boolean;
}) {
  const t = useHereT();
  const asking = state.phase.kind === 'disclosure';
  return (
    <div className="flex flex-col gap-3 text-pretty" data-testid="remote-control-disclosure">
      <p style={labelStyle}>{t('computers:computer.remoteControl.intro', { account })}</p>

      <ul className="flex flex-col gap-2" style={labelStyle}>
        {POINTS.map(({ key, icon: Icon }) => (
          <li key={key} className="flex items-start gap-2">
            <Icon aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" style={mutedStyle} />
            <span>{t(key, { account })}</span>
          </li>
        ))}
      </ul>

      <p style={mutedStyle}>{t('computers:computer.remoteControl.folderPrompts')}</p>

      <LinuxChoice state={state} linux={linux} disabled={!asking} />

      {/* How it goes takes the place of the question, so the button pressed stays where it was. */}
      <div className="min-h-5">
        {asking && (
          <CheckboxChoice
            checked={state.acknowledged}
            onCheckedChange={state.setAcknowledged}
            disabled={busy}
            size="md"
            markClassName="mt-0.5"
            className="items-start gap-2 rounded-md text-sm"
            style={primaryStyle}
          >
            <span>{t('computers:computer.remoteControl.acknowledge', { account })}</span>
          </CheckboxChoice>
        )}
        <Progress state={state} />
      </div>
    </div>
  );
}

/** A PC's steps, each named for what is under way and what it leaves done. */
const STEP_WORDS = {
  windows: { doing: 'computers:computer.remoteControl.steps.windows', done: 'computers:computer.remoteControl.steps.windowsDone' },
  download: { doing: 'computers:computer.remoteControl.steps.download', done: 'computers:computer.remoteControl.steps.downloadDone' },
  linux: { doing: 'computers:computer.remoteControl.steps.linux', done: 'computers:computer.remoteControl.steps.linuxDone' },
  connect: { doing: 'computers:computer.remoteControl.steps.connect', done: 'computers:computer.remoteControl.steps.connectDone' },
} as const;

/**
 * How far a PC's setup has come. A step passed over, as one an earlier try
 * finished, is done once a later one starts. `connecting` is the server's own
 * word that the PC reached it, which the last step waits for.
 */
export function SetupSteps({ state, connecting }: {
  state: Pick<RemoteControlSetupState, 'progress' | 'linux'>;
  connecting: boolean;
}) {
  const t = useHereT();
  const { progress } = state;
  const now = connecting ? 'connect' : progress?.step ?? 'windows';
  // An environment the person has is not downloaded.
  const steps = SETUP_STEPS.filter((step) => step !== 'download' || state.linux === null);
  const at = steps.indexOf(now);
  const stateOf = (i: number): ProgressState => (i < at ? 'done' : i === at ? 'active' : 'todo');
  const percent = now === 'download' && progress?.percent !== undefined
    ? Math.round(Math.min(100, Math.max(0, progress.percent))) : null;
  const under = (step: (typeof SETUP_STEPS)[number]) => {
    // Until the shell has begun it is asking, in a window that may be behind this one.
    if (step === 'windows') {
      return t(progress ? 'computers:computer.remoteControl.steps.windowsHint' : 'computers:computer.remoteControl.steps.confirmHint');
    }
    if (step === 'linux') return t('computers:computer.remoteControl.steps.linuxHint');
    return null;
  };
  return (
    <div className="flex flex-col gap-2" data-testid="remote-control-steps">
      <p role="status" aria-live="polite" className="sr-only">{t(STEP_WORDS[now].doing)}</p>
      <ProgressList>
        {steps.map((step, i) => {
          const hint = under(step);
          return (
            <ProgressStep key={step} n={i + 1} state={stateOf(i)} title={t(i < at ? STEP_WORDS[step].done : STEP_WORDS[step].doing)}>
              {step === 'download' && percent !== null && <DownloadBar percent={percent} label={t(STEP_WORDS.download.doing)} />}
              {hint && <p className="text-xs" style={mutedStyle}>{hint}</p>}
            </ProgressStep>
          );
        })}
      </ProgressList>
      <p style={mutedStyle}>{t('computers:computer.remoteControl.steps.keepOpen')}</p>
    </div>
  );
}

function DownloadBar({ percent, label }: { percent: number; label: string }) {
  return (
    <div className="flex items-center gap-3">
      <div
        role="progressbar"
        aria-label={label}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={percent}
        className="h-1 flex-1 overflow-hidden rounded-full"
        style={{ backgroundColor: 'var(--color-border-default)' }}
      >
        <div
          className="h-full rounded-full transition-[width] duration-fold"
          style={{ width: `${percent}%`, backgroundColor: 'var(--color-progress-fill)' }}
        />
      </div>
      <span className="w-9 shrink-0 text-right text-xs tabular-nums" style={mutedStyle}>{percent}%</span>
    </div>
  );
}

/** WSL is there once Windows restarts. The restart itself is the page's next step. */
export function RestartNotice({ carriesOn }: { carriesOn: boolean }) {
  const t = useHereT();
  return (
    <div data-testid="remote-control-restart">
      <NoticePanel role="status" icon={RotateCcw} tone="warning" title={t('computers:computer.remoteControl.restart.title')}>
        {t(carriesOn ? 'computers:computer.remoteControl.restart.carriesOn' : 'computers:computer.remoteControl.restart.comeBack')}
      </NoticePanel>
    </div>
  );
}

/** What the setup is doing once the user has said yes, until the Mac or PC is ready: nothing before that. */
function Progress({ state }: { state: RemoteControlSetupState }) {
  const t = useHereT();
  const { phase } = state;
  if (phase.kind === 'restart') return <RestartNotice carriesOn={state.carriesOn} />;
  if (phase.kind === 'working' && state.inSteps) return <SetupSteps state={state} connecting={phase.stage === 'connecting'} />;
  return (
    <>
      {/* Mounted from the disclosure on, so the first change of state is announced too. */}
      <div role="status" aria-live="polite" style={labelStyle}>
        {phase.kind === 'working' && (
          <Working>
            {phase.stage === 'connecting'
              ? t('computers:computer.remoteControl.connecting', 'Connecting this Mac…')
              : t('computers:computer.remoteControl.turningOn', 'Turning on remote control…')}
          </Working>
        )}
        {phase.kind === 'approval' && (
          <span className="flex items-start gap-2" data-testid="remote-control-approval">
            <Settings aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" style={mutedStyle} />
            <span>
              {t(
                'computers:computer.remoteControl.needsApproval',
                'macOS needs your OK. In System Settings, under General, Login Items, allow {{brand}} in the background, then continue.',
              )}
            </span>
          </span>
        )}
      </div>
      {phase.kind === 'failed' && (
        <p role="alert" style={dangerStyle}>
          {phase.message ?? t('computer.remoteControl.failed', "Couldn't turn on remote control. Try again.")}
        </p>
      )}
      {phase.kind === 'insecure' && (
        <p role="alert" style={dangerStyle}>
          {t(
            'computers:computer.remoteControl.insecure',
            "Remote control needs this server's address to start with https, so this Mac can trust the pairing it is sent.",
          )}
        </p>
      )}
    </>
  );
}

export function RemoteControlSetup({
  state,
  account,
  linux,
  busy,
  keeps,
  moving = false,
  takesHome,
}: {
  state: RemoteControlSetupState;
  /** The account whose files and commands the agent will use, named in the disclosure. */
  account: string;
  /** A PC's own Linux environments, any of which the setup may use instead of a new one. */
  linux?: LinuxEnvironments;
  busy: boolean;
  /** The folder of the computer this reconnects, which the ready step says it keeps. */
  keeps?: string;
  /** This Mac holds nothing of that computer, which moves here. */
  moving?: boolean;
  /** Home moves here next. */
  takesHome?: boolean;
}) {
  const t = useHereT();
  const headingId = useId();
  const { phase } = state;
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3 text-xs" data-testid="remote-control-setup">
      <h3 id={headingId} className="text-sm font-medium" style={primaryStyle}>
        {t('computers:computer.remoteControl.title', 'Remote control of this Mac')}
      </h3>
      {phase.kind === 'ready' ? (
        // No "Use a different machine": this Mac is the only one this way adds.
        <ReadySummary step={state.readyStep} ready={phase.ready} busy={busy} keeps={keeps} moving={moving} takesHome={takesHome} />
      ) : phase.kind === 'restart' || (phase.kind === 'working' && state.inSteps) ? (
        <Progress state={state} />
      ) : (
        <Disclosure state={state} account={account} linux={linux} busy={busy} />
      )}
    </section>
  );
}

/** What the setup's next step is called, where a button offers it. */
export function remoteControlActionLabel(
  t: ReturnType<typeof useTranslation>['t'],
  action: NonNullable<RemoteControlSetupState['action']>,
): string {
  if (action === 'turnOn') return t('computer.remoteControl.turnOn', 'Turn on remote control');
  if (action === 'restart') return t('computers:computer.remoteControl.restart.now');
  if (action === 'continue') return t('computers:computer.remoteControl.continue', 'Continue');
  return t('computer.remoteControl.tryAgain', 'Try again');
}

/** The footer's button where the flow waits on the user; elsewhere the dialog shows Add computer. */
export function RemoteControlActionButton({ state, busy }: { state: RemoteControlSetupState; busy: boolean }) {
  const t = useHereT();
  if (!state.action) return null;
  return (
    <Button type="button" onClick={state.start} disabled={busy || !state.acknowledged}>
      {remoteControlActionLabel(t, state.action)}
    </Button>
  );
}
