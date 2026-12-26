import { keepPreviousData, skipToken, useQuery } from '@tanstack/react-query';
import { isLastingRefusal } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import type { CommandOutput, CommandOutputSource } from '@/types/commands';
import { fetchCommandOutput } from '../utils/api';
import { isValidUuid } from '../utils/uuid';

/** How often an open call asks for what its command has printed: each ask runs a command on the computer. */
const OUTPUT_TICK_MS = 1_500;

/** A command that ended a moment before its call answers has no more to read: what it printed stands until then. */
function holdPrinted(shown: unknown, read: unknown): CommandOutput {
  const last = shown as CommandOutput | undefined;
  const next = read as CommandOutput;
  return !next.running && !next.output && last?.output ? { ...last, running: false } : next;
}

/**
 * What a command has printed, read while a call that shows it is open. A call
 * waiting on its command is read until it answers, since its command may have
 * yet to start; one in the background until a read says it ended, which
 * carries its last lines. `source` null reads nothing. A refusal that will not
 * change, such as a server without the read, is not asked again.
 */
export function useCommandOutput(threadId: string | null, source: CommandOutputSource | null, active: boolean) {
  const thread = isValidUuid(threadId) ? threadId : null;
  const waiting = source !== null && 'toolCallId' in source;
  return useQuery({
    queryKey: queryKeys.threads.commandOutput(thread ?? '', source),
    queryFn: thread && source ? ({ signal }) => fetchCommandOutput(thread, source, signal) : skipToken,
    enabled: active,
    staleTime: 0,
    // A provider may give a later call the same id, so nothing outlives the
    // panel that read it: a read still out is dropped through its signal.
    gcTime: waiting ? 0 : undefined,
    retry: false,
    // From the call to the command it became, which is one log.
    placeholderData: waiting ? undefined : keepPreviousData,
    structuralSharing: holdPrinted,
    refetchInterval: ({ state }) =>
      ((waiting || state.data?.running !== false) && !isLastingRefusal(state.error) ? OUTPUT_TICK_MS : false),
  });
}
