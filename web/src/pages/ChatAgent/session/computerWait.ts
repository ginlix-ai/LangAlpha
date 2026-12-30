/** A turn that waits for its computer, as the server's answers name it. */

/**
 * A thread whose turn waits for its computer: the turn has ended as far as
 * its stream goes, and the server runs it by itself once the machine is back.
 */
export interface ComputerWait {
  runId: string;
  /** Whose turn it is. */
  userId: string | null;
  computerId: string | null;
  computerName: string | null;
  /** The agent had begun, so the wait pauses its work rather than holding a message. */
  began: boolean;
  /** Whether an answer can come without the computer: a model that runs on it cannot give one. */
  answersWithout: boolean;
  /** The service that connects computers is down, which is no fault of this one. */
  outage: boolean;
}

export function readComputerWait(value: unknown): ComputerWait | null {
  if (!value || typeof value !== 'object') return null;
  const wait = value as Record<string, unknown>;
  if (typeof wait.run_id !== 'string' || !wait.run_id) return null;
  return {
    runId: wait.run_id,
    userId: typeof wait.user_id === 'string' ? wait.user_id : null,
    computerId: typeof wait.computer_id === 'string' ? wait.computer_id : null,
    computerName: typeof wait.computer_name === 'string' ? wait.computer_name : null,
    began: wait.began === true,
    answersWithout: wait.answers_without === true,
    outage: wait.outage === true,
  };
}

/** The waiting run a send joined, which runs both, else null. */
export function waitingRunJoined(event: { event?: string; waiting_run_id?: unknown }): string | null {
  return event.event === 'steering_accepted' && typeof event.waiting_run_id === 'string' ? event.waiting_run_id : null;
}

/** How long a turn waited, and for which computer: its workspace may be on another by now. */
export interface Waited {
  ms: number;
  computerId: string | null;
}

/** A turn's wait for its computer, as its question's metadata keeps it. */
export function readWaited(metadata: unknown): Waited | null {
  const wait = (metadata as { computer_wait?: { waited_s?: unknown; computer_id?: unknown } } | null | undefined)?.computer_wait;
  if (typeof wait?.waited_s !== 'number' || wait.waited_s <= 0) return null;
  return { ms: wait.waited_s * 1000, computerId: typeof wait.computer_id === 'string' ? wait.computer_id : null };
}
