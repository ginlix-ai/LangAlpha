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
import { useId, useState } from 'react';
import { ChevronRight, KeyRound, Power, RotateCcw, Settings, Terminal, Users, type LucideIcon } from 'lucide-react';
import type { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { CheckboxChoice } from '@/components/ui/choice';
import { Disclosure as Fold } from '@/components/ui/Disclosure';
import { NoticePanel } from '@/components/ui/notice-panel';
import type { RemoteControlStatus } from '@/lib/desktop';
import { useHereT } from '@/lib/hereT';
import { cn } from '@/lib/utils';
import { ProgressList, ProgressStep, type ProgressState } from '@/pages/Setup/answers/ProgressSteps';

import { Pill } from './pill';
import { RadioCardGroup } from './radioCardGroup';
import { SETUP_STEPS, type RemoteControlSetupState } from './remoteControlSetupState';
import { PreviewNotice, ReadySummary, Working } from './sshSetup';

const primaryStyle = { color: 'var(--color-text-primary)' } as const;
const labelStyle = { color: 'var(--color-text-secondary)' } as const;
const mutedStyle = { color: 'var(--color-text-tertiary)' } as const;
const dangerStyle = { color: 'var(--color-icon-danger)' } as const;

/** Each point the user agrees to, in the order the risk reaches them. */
const POINTS: { key: string; fallback: string; icon: LucideIcon }[] = [
  {
    key: 'computers:computer.remoteControl.meansAccess',
    fallback: 'It can run any command and read or change any file {{account}} can, in any folder. Its work stays in the folder you pick, but nothing on this Mac holds it there.',
    icon: Terminal,
  },
  {
    key: 'computers:computer.remoteControl.meansBackground',
    fallback: 'It keeps working after you close {{brand}}. Remote control runs in the background and starts again when you log in, until you turn it off.',
    icon: Power,
  },
  {
    key: 'computers:computer.remoteControl.meansCredentials',
    fallback: 'It can read what command line tools keep for {{account}}, such as Git and cloud sign-ins, and reach your home or office network.',
    icon: KeyRound,
  },
  {
    key: 'computers:computer.remoteControl.meansAccount',
    fallback: 'Anyone who signs in to your {{brand}} account can direct it.',
    icon: Users,
  },
];

/** The Linux environments of the person's own a PC's setup may use, from the shell's status. */
type LinuxEnvironments = Extract<RemoteControlStatus, { supported: true }>['linux'];

/** The radio's value for a new environment; no name the shell gives one is empty. */
const NEW_LINUX = '';

/** Where on the PC the agent works, for a person with a Linux environment of their own: a new one unless they open this and say otherwise. */
export function LinuxChoice({ state, linux, disabled = false, className }: {
  state: Pick<RemoteControlSetupState, 'linux' | 'setLinux'>;
  linux: LinuxEnvironments;
  /** Once a try has taken the choice up. */
  disabled?: boolean;
  className?: string;
}) {
  const t = useHereT();
  const boxId = useId();
  const [open, setOpen] = useState(state.linux !== null);
  if (!linux?.length) return null;
  return (
    <div className={cn('text-xs', className)} data-testid="remote-control-linux">
      <button
        type="button"
        className="tap-target flex items-center gap-1.5"
        style={labelStyle}
        aria-expanded={open}
        aria-controls={boxId}
        onClick={() => setOpen(!open)}
      >
        <ChevronRight aria-hidden="true" className={cn('h-3.5 w-3.5 shrink-0 transition-transform duration-fold', open && 'rotate-90')} style={mutedStyle} />
        {t('computers:computer.remoteControl.linux.toggle')}
      </button>
      <Fold open={open} id={boxId} className="pt-2">
        <RadioCardGroup
          label={t('computers:computer.remoteControl.linux.label')}
          value={state.linux ?? NEW_LINUX}
          onChange={(id) => state.setLinux(id === NEW_LINUX ? null : id)}
          options={[
            {
              value: NEW_LINUX,
              title: t('computers:computer.remoteControl.linux.new'),
              description: t('computers:computer.remoteControl.linux.newHint'),
              note: t('computers:computer.remoteControl.linux.recommended'),
              disabled,
            },
            ...linux.map(({ id, name }) => ({
              value: id,
              title: name,
              description: t('computers:computer.remoteControl.linux.ownHint'),
              disabled,
            })),
          ]}
        />
      </Fold>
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
  return (
    <div className="flex flex-col gap-3" data-testid="remote-control-disclosure">
      <p className="text-sm" style={labelStyle}>
        {t(
          'computers:computer.remoteControl.intro',
          "{{brand}} Agent will work on this Mac as {{account}}, with everything that account can do.",
          { account },
        )}
      </p>

      <div className="flex flex-col gap-1.5">
        <h4 className="font-medium" style={primaryStyle}>{t('computers:computer.remoteControl.meansLabel', 'What it means')}</h4>
        <ul className="flex flex-col gap-2" style={labelStyle}>
          {POINTS.map(({ key, fallback, icon: Icon }) => (
            <li key={key} className="flex items-start gap-2">
              <Icon aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" style={mutedStyle} />
              <span>{t(key, fallback, { account })}</span>
            </li>
          ))}
        </ul>
      </div>

      <div className="flex flex-col gap-1">
        <h4 className="font-medium" style={primaryStyle}>{t('computers:computer.remoteControl.stopLabel', 'Stopping it')}</h4>
        <p style={labelStyle}>
          {t(
            'computers:computer.remoteControl.stop',
            'Pause it any time from the {{brand}} menu, or in System Settings under General, Login Items. Removing this computer in {{brand}} turns it off and deletes its keys from this Mac.',
          )}
        </p>
      </div>

      <p style={mutedStyle}>
        {t(
          'computers:computer.remoteControl.folderPrompts',
          "macOS may ask whether {{brand}} can open folders such as Documents or Desktop. You can say no: the agent's own folder does not need it.",
        )}
      </p>

      <PreviewNotice testId="remote-control-preview-notice">
        {t(
          'computers:computer.remoteControl.previewNotice',
          'Remote control is in preview while we build more safeguards. Until then the agent has the same access you do, so turn it on only on a Mac where that is all right.',
        )}
      </PreviewNotice>

      <LinuxChoice state={state} linux={linux} />

      <CheckboxChoice
        checked={state.acknowledged}
        onCheckedChange={state.setAcknowledged}
        disabled={busy}
        size="md"
        markClassName="mt-0.5"
        className="items-start gap-2 rounded-md text-sm"
        style={primaryStyle}
      >
        <span>
          {t(
            'computers:computer.remoteControl.acknowledge',
            "I understand {{brand}} Agent can run commands and change files on this Mac as {{account}}.",
            { account },
          )}
        </span>
      </CheckboxChoice>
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

/** What the setup is doing once the user has said yes, until the Mac or PC is ready. */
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
}) {
  const t = useHereT();
  const headingId = useId();
  const { phase } = state;
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3 text-xs" data-testid="remote-control-setup">
      <div className="flex items-center gap-2">
        <h3 id={headingId} className="text-sm font-medium" style={primaryStyle}>
          {t('computers:computer.remoteControl.title', 'Remote control of this Mac')}
        </h3>
        <Pill tone="warning">{t('computer.remoteControl.previewLabel', 'Preview')}</Pill>
      </div>
      {phase.kind === 'ready' ? (
        // No "Use a different machine": this Mac is the only one this way adds.
        <ReadySummary step={state.readyStep} ready={phase.ready} busy={busy} keeps={keeps} moving={moving} />
      ) : (
        <>
          {phase.kind === 'disclosure' && <Disclosure state={state} account={account} linux={linux} busy={busy} />}
          <Progress state={state} />
        </>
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
