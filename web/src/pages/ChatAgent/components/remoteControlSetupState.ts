/**
 * The state behind adding this Mac or PC by remote control: the disclosure
 * and its acknowledgment, a pairing the desktop helper takes up while the page
 * polls it, then the same ready step the SSH pairing ends in. On a PC the
 * shell first puts a Linux environment there, which takes minutes and may take
 * a restart. The view is `remoteControlSetup.tsx`; the dialog owns this hook,
 * as it owns the SSH one.
 */
import { useEffect, useRef, useState } from 'react';
import { useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';

import {
  appOnPc,
  canRestartComputer,
  enableRemoteControl,
  onRemoteControlProgress,
  restartComputer,
  type RemoteControlError,
  type RemoteControlProgress,
  type RemoteControlResult,
} from '@/lib/desktop';
import { setupSkipped } from '@/hooks/useSetupGate';
import { forgetSetup, rememberSetup, type SetupUnderWay } from '@/pages/ThisMac/setupUnderWay';
import type { SshPairingStatus } from '@/types/api';

import { useSshPairingStatus } from '../hooks/useComputers';
import { releaseRemoteControl, setRemoteControlStatus, withRemoteControl } from '../hooks/useRemoteControl';
import { createSshPairing } from '../utils/api';
import { sshLimitMessage } from '../utils/sshLimit';
import { useSshReadyFields } from './sshSetupState';
import { pairingReady, type SshReady } from './sshTarget';

/**
 * How far the latest try went. The pairing it polls is named by its token,
 * once minted; `message` is the sentence to show, null for our own.
 * `insecure` is the app refusing a pairing address that is not https, which
 * no retry changes.
 */
export type RemoteControlAttempt =
  | { step: 'idle' }
  | { step: 'starting'; token: string | null }
  | { step: 'enabled'; token: string }
  | { step: 'approval'; token: string }
  /** Windows has to restart first. Its pairing is over by then, so the next try makes a new one. */
  | { step: 'restart' }
  | { step: 'failed'; message: string | null; timedOut?: boolean }
  | { step: 'insecure' };

export type RemoteControlPhase =
  | { kind: 'disclosure' }
  | { kind: 'working'; stage: 'turningOn' | 'connecting' }
  | { kind: 'approval' }
  | { kind: 'restart' }
  | { kind: 'failed'; message: string | null; timedOut?: boolean }
  | { kind: 'insecure' }
  | { kind: 'ready'; ready: SshReady };

/** The footer's action in a phase that has one; the others show Add computer, closed until ready. */
export type RemoteControlAction = 'turnOn' | 'continue' | 'restart' | 'tryAgain';

/** The steps of a PC's setup, in the order they run. */
export const SETUP_STEPS: readonly RemoteControlProgress['step'][] = ['windows', 'download', 'linux', 'connect'];

/** What the shell answers having changed nothing, so the helper is as this try found it. */
const UNTOUCHED = new Set<RemoteControlError>(['cancelled', 'bad_url', 'unsupported', 'unavailable', 'not_replaced', 'needs_restart']);

/**
 * What the user sees, from the try and what its pairing says. The pairing
 * wins once it is ready, whatever the try last heard: allowing the helper in
 * System Settings starts it on the pairing it was given, with no Continue.
 */
export function remoteControlPhase(attempt: RemoteControlAttempt, pairing: SshPairingStatus | undefined): RemoteControlPhase {
  if (attempt.step === 'idle') return { kind: 'disclosure' };
  if (attempt.step === 'failed') return { kind: 'failed', message: attempt.message, timedOut: attempt.timedOut };
  if (attempt.step === 'insecure') return { kind: 'insecure' };
  if (attempt.step === 'restart') return { kind: 'restart' };
  const ready = pairingReady(pairing);
  // A PC is reached before the shell has seen to it that it stays connected.
  if (ready && attempt.step === 'starting' && appOnPc()) return { kind: 'working', stage: 'connecting' };
  if (ready) return { kind: 'ready', ready };
  // An expired pairing is what Continue replaces, so waiting on approval
  // outlasts it.
  if (pairing?.status === 'failed' && pairing.error?.code !== 'expired') {
    return { kind: 'failed', message: pairing.error?.message || null };
  }
  if (pairing?.status === 'checking' || pairing?.status === 'tunneling') return { kind: 'working', stage: 'connecting' };
  if (attempt.step === 'approval') return { kind: 'approval' };
  return { kind: 'working', stage: attempt.step === 'enabled' ? 'connecting' : 'turningOn' };
}

/** The try after the shell answered. A cancel in its own confirmation is the user's no, so it goes back quietly. */
export function attemptAfter(result: RemoteControlResult, token: string): RemoteControlAttempt {
  if (result.ok) return { step: 'enabled', token };
  switch (result.error) {
    case 'cancelled':
      return { step: 'idle' };
    // macOS's to give, so a PC that said it has only failed.
    case 'needs_approval':
      return appOnPc() ? { step: 'failed', message: null } : { step: 'approval', token };
    case 'needs_restart':
      return { step: 'restart' };
    // An in-place replacement that failed left the other pairing as it was,
    // in the deployment's words where it gave some.
    case 'failed':
    case 'not_replaced':
      return { step: 'failed', message: result.message || null };
    case 'bad_url':
      return { step: 'insecure' };
    // The helper gave up on its pairing deadline, which a page can name.
    case 'timeout':
      return { step: 'failed', message: null, timedOut: true };
    default:
      return { step: 'failed', message: null };
  }
}

/**
 * Turns the helper off again if a try from this dialog touched it and no
 * computer is this Mac by then, once: whichever of moving away and closing
 * comes first owes it. Queued behind a try still in flight and asked only
 * then, so it never lands before the enable it undoes, and a try that ends
 * without touching the helper owes nothing.
 */
function releaseTouched(queryClient: QueryClient, touched: { current: boolean }): Promise<void> {
  return releaseRemoteControl(queryClient, {
    when: () => {
      const owed = touched.current;
      touched.current = false;
      return owed;
    },
  });
}

/** Leaving a setup that waits for a restart is a no to carrying it on. */
function forgetRemembered(remembered: { current: boolean }): void {
  if (remembered.current) forgetSetup();
  remembered.current = false;
}

function actionFor(phase: RemoteControlPhase): RemoteControlAction | null {
  switch (phase.kind) {
    case 'disclosure':
      return 'turnOn';
    case 'approval':
      return 'continue';
    case 'restart':
      return canRestartComputer() ? 'restart' : null;
    case 'failed':
      return 'tryAgain';
    default:
      return null;
  }
}

/** The later of two steps: one of an earlier try's, heard late, moves nothing back. */
function furthest(was: RemoteControlProgress | null, now: RemoteControlProgress): RemoteControlProgress {
  return was && SETUP_STEPS.indexOf(now.step) < SETUP_STEPS.indexOf(was.step) ? was : now;
}

export interface RemoteControlSetupOptions {
  /** Pairs the helper to reconnect that computer rather than to add this Mac as a new one. */
  computerId?: string | null;
  /** Adds a computer beside the user's others, for a setup that a restart carries on. */
  adding?: boolean;
  /** The setup a restart left, which starts by itself, once, as it was agreed to. */
  resume?: SetupUnderWay | null;
}

export function useRemoteControlSetup(
  active: boolean,
  { computerId = null, adding = false, resume = null }: RemoteControlSetupOptions = {},
) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  // Kept through a cancel or a failure: the user read it once and said yes.
  const [acknowledged, setAcknowledged] = useState(resume !== null);
  const [attempt, setAttempt] = useState<RemoteControlAttempt>({ step: 'idle' });
  const [linux, setLinux] = useState<string | null>(resume?.linux ?? null);
  const [progress, setProgress] = useState<RemoteControlProgress | null>(null);

  const token = attempt.step === 'starting' || attempt.step === 'enabled' || attempt.step === 'approval' ? attempt.token : null;
  const pairingStatus = useSshPairingStatus(token, { enabled: active, paused: false });
  const pairing = token ? pairingStatus.data : undefined;
  const phase = remoteControlPhase(attempt, pairing);
  const fields = useSshReadyFields(phase.kind === 'ready' ? phase.ready : null);

  // A try is numbered, so the answer to one the user moved on from changes
  // nothing. `touched` is whether the helper took a pairing from this dialog,
  // which is what closing it must take back.
  const attemptId = useRef(0);
  const disposed = useRef(false);
  const touched = useRef(false);
  // Whether this setup is the one kept for after a restart, which leaving it forgets.
  const remembered = useRef(false);
  useEffect(() => onRemoteControlProgress((now) => {
    // A newer shell can have a step this page has no words for.
    if (SETUP_STEPS.includes(now.step)) setProgress((was) => furthest(was, now));
  }), []);

  // Closing after the helper took a pairing turns it off again unless a
  // computer is this Mac by then: the one this dialog just created, which
  // the list holds once its create has landed.
  useEffect(() => {
    disposed.current = false;
    return () => {
      disposed.current = true;
      forgetRemembered(remembered);
      void releaseTouched(queryClient, touched);
    };
  }, [queryClient]);

  // Picking another provider abandons this setup as closing does, so the Mac
  // is not left paired behind a dialog showing something else. Coming back
  // starts again from the disclosure.
  const [wasActive, setWasActive] = useState(active);
  if (wasActive !== active) {
    setWasActive(active);
    if (!active) setAttempt({ step: 'idle' });
  }
  useEffect(() => {
    if (active) return;
    attemptId.current += 1;
    forgetRemembered(remembered);
    void releaseTouched(queryClient, touched);
  }, [active, queryClient]);

  const action = actionFor(phase);

  // A reconnect is not kept: what carries on adds this PC as a new computer.
  const remember = () => {
    if (computerId) return;
    rememberSetup({ linux, adding, leftSetup: setupSkipped() });
    remembered.current = true;
  };

  // A ready Mac that cannot run as a computer may be fixed and tried again.
  const start = () => {
    if (!acknowledged) return;
    // The shell asks first, and a no leaves the page as it is.
    if (action === 'restart') {
      // Again, for one a no had forgotten.
      remember();
      void restartComputer();
      return;
    }
    if (!action && !(phase.kind === 'ready' && !fields.create)) return;
    const id = ++attemptId.current;
    const current = () => attemptId.current === id && !disposed.current;
    setAttempt({ step: 'starting', token: null });
    setProgress(null);
    // A helper already paired, to an abandoned setup or to another account
    // signed in on this Mac, is the app's to replace, after its own
    // confirmation says so: turning it off here would break that account's
    // computer even when the user then said no.
    void withRemoteControl(async () => {
      if (!current()) return;
      const minted = await createSshPairing(computerId ? { computerId } : undefined);
      if (!current()) return;
      setAttempt({ step: 'starting', token: minted.token });
      const result = await enableRemoteControl(minted.script_url, linux === null ? undefined : { linux });
      if (result.ok || !UNTOUCHED.has(result.error)) touched.current = true;
      setRemoteControlStatus(queryClient, result.status);
      if (!current()) return;
      if (!result.ok && result.error === 'needs_restart') remember();
      setAttempt(attemptAfter(result, minted.token));
    }).catch((err: unknown) => {
      // Only the mint rejects: every answer from the shell is a result.
      if (current()) setAttempt({ step: 'failed', message: sshLimitMessage(err, t) });
    });
  };

  // Forgotten as it starts, so a try that ends the app does not start again at every launch.
  const resumed = useRef(false);
  useEffect(() => {
    if (!resume || !active || resumed.current) return;
    resumed.current = true;
    forgetSetup();
    start();
  });

  return {
    acknowledged,
    setAcknowledged,
    phase,
    action,
    /** A PC's own Linux environment to work in; null for a new one, the app's. */
    linux,
    setLinux,
    /** Whether the work shows as a list of steps, as a PC's does. */
    inSteps: appOnPc(),
    /** The step a PC's setup is on; null until the shell has begun. */
    progress,
    /** Whether the app carries this setup on by itself after a restart. */
    carriesOn: !computerId,
    /** What `action` offers: Turn on, Continue and Try again each mint a pairing and hand it to the helper, and Restart now restarts the PC. */
    start,
    readyStep: fields.step,
    /** What the helper found on this Mac, once it is ready. */
    ready: phase.kind === 'ready' ? phase.ready : null,
    /** The machine's part of the create body, once a supported Mac is ready. */
    create: fields.create,
    defaultName: fields.defaultName,
  };
}

export type RemoteControlSetupState = ReturnType<typeof useRemoteControlSetup>;
