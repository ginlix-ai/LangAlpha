import { useState } from 'react';
import { keepPreviousData, skipToken, useQuery } from '@tanstack/react-query';
import { isLastingRefusal } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import type { CommandOutput, CommandOutputSource } from '@/types/commands';
import { fetchCommandOutput } from '../utils/api';
import { isValidUuid } from '../utils/uuid';

/** How often an open call asks for what its command has printed: each ask runs a command on the computer. */
const OUTPUT_TICK_MS = 1_500;
/** How often a read that fails is tried again for a call that is over: nothing more is coming, only the computer may come back. */
const RETRY_ENDED_MS = 15_000;

interface OutputRead extends CommandOutput {
  /** Whether it was asked for as the output of a call that is over. */
  afterEnd: boolean;
}

/** A command that ended a moment before its call answers, or whose log is gone, has no more to read: what it printed stands. */
function holdPrinted(shown: unknown, read: unknown): OutputRead {
  const last = shown as OutputRead | undefined;
  const next = read as OutputRead;
  return !next.running && !next.output && last?.output ? { ...last, running: false, afterEnd: next.afterEnd } : next;
}

/**
 * What a command has printed, read while a call that shows it is open. A call
 * waiting on its command is read until it answers, since its command may have
 * yet to start; one in the background until a read says it ended, which
 * carries its last lines. `ended` is a call that is over and never answered,
 * as when its turn was stopped: read once more, or until its command has
 * ended too, into what was read while it ran. `source` null reads nothing. A
 * refusal that will not change, such as a server without the read, is not
 * asked again.
 */
export function useCommandOutput(
  threadId: string | null, source: CommandOutputSource | null, { active, ended }: { active: boolean; ended: boolean },
) {
  const thread = isValidUuid(threadId) ? threadId : null;
  const byCall = source !== null && 'toolCallId' in source;
  const waiting = byCall && !ended;
  // A call that is over never waits again: one that does is a later call given
  // the same id, whose reads are its own.
  const [call, setCall] = useState({ nth: 0, ended });
  if (call.ended !== ended) setCall({ nth: call.nth + (ended ? 0 : 1), ended });
  return useQuery({
    queryKey: queryKeys.threads.commandOutput(thread ?? '', source, call.nth),
    queryFn: thread && source
      ? async ({ signal }): Promise<OutputRead> => ({ ...(await fetchCommandOutput(thread, source, { ended, signal })), afterEnd: ended })
      : skipToken,
    enabled: active,
    staleTime: 0,
    // A provider may give a later call the same id, so nothing outlives the
    // panel that read it: a read still out is dropped through its signal.
    gcTime: byCall ? 0 : undefined,
    retry: false,
    // From the call to the command it became, which is one log.
    placeholderData: byCall ? undefined : keepPreviousData,
    structuralSharing: holdPrinted,
    refetchInterval: ({ state }) => {
      const more = waiting || state.data?.running !== false || (ended && !state.data.afterEnd);
      if (!more || isLastingRefusal(state.error)) return false;
      return ended && state.error ? RETRY_ENDED_MS : OUTPUT_TICK_MS;
    },
  });
}
