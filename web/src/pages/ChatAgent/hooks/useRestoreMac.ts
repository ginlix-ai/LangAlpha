import { useEffect, useRef } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';

import { canRestartRemoteControl, getRemoteControl, restartRemoteControl } from '@/lib/desktop';
import { FAIL_FAST_OFFLINE } from '@/lib/network';

import { setRemoteControlStatus } from './useRemoteControl';

/** How often the shell is asked again while a message waits for the Mac to connect. */
const WAITING_POLL_MS = 1000;

/**
 * How long a message waits for the Mac it was sent to: time to allow the app
 * in System Settings, and short of sending something the person has moved on
 * from.
 */
const WAIT_MS = 5 * 60_000;

/**
 * Bring remote control of this Mac back. It can take most of a minute, so it
 * does not hold the queue turning it on and off takes turns in: the shell ends
 * a restart either of those overtakes.
 */
export function useRestoreMac() {
  const queryClient = useQueryClient();
  const { mutateAsync, isPending } = useMutation({
    // Asked of the shell, and most of all while the Mac is offline.
    ...FAIL_FAST_OFFLINE,
    mutationFn: restartRemoteControl,
    onSuccess: (status) => setRemoteControlStatus(queryClient, status),
  });
  return { possible: canRestartRemoteControl(), restore: mutateAsync, restoring: isPending };
}

/** A message waiting for this Mac, for the card that offers to send it again. */
export interface SendOnceConnected {
  /** This shell can bring the Mac back. */
  possible: boolean;
  start: () => void;
  cancel: () => void;
  waiting: boolean;
  /** The last wait ran out of time, so its message was not sent. */
  expired: boolean;
  restoring: boolean;
}

type Ended = 'connected' | 'expired' | 'givenUp';

/**
 * Bring this Mac back, then run `send` once it is connected: the Mac paired
 * with host key `fingerprint`, and no other. The wait ends without sending
 * when the person cancels it, keeps the Mac paused or pairs it anew, when the
 * restarts give up, when the time runs out, or when its owner unmounts. So the
 * owner is the card that outlives each state of the Mac, not the notice of one.
 */
export function useSendOnceConnected(send: () => void, fingerprint: string | null | undefined): SendOnceConnected {
  const queryClient = useQueryClient();
  const { possible, restore, restoring } = useRestoreMac();
  const wait = useRef<AbortController | null>(null);
  useEffect(() => () => wait.current?.abort(), []);

  const { mutate, reset, data: ended, isPending: waiting } = useMutation({
    ...FAIL_FAST_OFFLINE,
    mutationFn: async (signal: AbortSignal): Promise<Ended> => {
      let status = await restore();
      const deadline = Date.now() + WAIT_MS;
      while (!signal.aborted && Date.now() < deadline) {
        if (status) {
          // Paused still: the shell asked, and the answer was no.
          if (status.service === 'off') return 'givenUp';
          if (status.helper === null && status.recovery === 'failed') return 'givenUp';
          if (status.fingerprint && status.fingerprint !== fingerprint) return 'givenUp';
          if (status.helper === 'connected' && status.fingerprint && !status.recovery) return 'connected';
        }
        await new Promise((resolve) => setTimeout(resolve, WAITING_POLL_MS));
        status = await getRemoteControl();
        setRemoteControlStatus(queryClient, status);
      }
      return signal.aborted ? 'givenUp' : 'expired';
    },
  });
  const start = () => {
    wait.current?.abort();
    wait.current = new AbortController();
    // The callback a call passes runs only for the latest, and only while its owner is mounted.
    mutate(wait.current.signal, { onSuccess: (how) => { if (how === 'connected') send(); } });
  };
  const cancel = () => {
    wait.current?.abort();
    reset();
  };

  return { possible, start, cancel, waiting, expired: ended === 'expired', restoring };
}
