/**
 * Getting diagnostics from a machine's helper. The server only passes the ask
 * on to the machine and keeps whatever comes back, so the answer is read by
 * polling until the report carrying this ask's id lands.
 */
import { apiErrorStatus } from '@/api/errors';
import type { HelperDiagnostics } from '@/types/api';

import { getHelperDiagnostics, requestHelperDiagnostics } from './api/computers';

/** The machine took the ask but sent nothing back in time. */
export class DiagnosticsTimeout extends Error {
  constructor() {
    super('The machine did not send its diagnostics back in time');
    this.name = 'DiagnosticsTimeout';
  }
}

export interface CollectOptions {
  logs: boolean;
  /** When the last report on hand was collected: the new one must be later. */
  previous?: string | null;
  signal?: AbortSignal;
  interval?: number;
  timeout?: number;
  request?: typeof requestHelperDiagnostics;
  read?: typeof getHelperDiagnostics;
}

/** A checks run over a slow link plus 200 log lines comes back in seconds; 30 is room for a busy machine. */
const POLL_INTERVAL_MS = 1000;
const POLL_TIMEOUT_MS = 30_000;

function pause(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/** This ask's report: its id, and newer than the one already shown, since an id alone cannot tell a clock gone back. */
export function isAnswer(report: HelperDiagnostics, id: string, previous: string | null | undefined): boolean {
  // A report the helper sent without an id can't be shown to answer this ask.
  if (report.id !== id) return false;
  if (!previous) return true;
  const at = Date.parse(report.collected_at);
  const before = Date.parse(previous);
  return Number.isNaN(before) || (!Number.isNaN(at) && at > before);
}

/** Settles with `call`, or rejects with the signal's reason once it fires, whichever comes first. */
function until<T>(call: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = () => reject(signal.reason);
    signal.addEventListener('abort', onAbort, { once: true });
    call.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
  });
}

/**
 * Ask, then read until this ask's report is there. A 404 is no report yet;
 * any other refusal ends it, as does the ask's own (a 409 says the machine
 * isn't connected). Rejects with {@link DiagnosticsTimeout} past `timeout`,
 * counted from the ask, and with the caller's reason once `signal` fires.
 */
export async function collectDiagnostics(computerId: string, options: CollectOptions): Promise<HelperDiagnostics> {
  const {
    logs,
    previous = null,
    signal,
    interval = POLL_INTERVAL_MS,
    timeout = POLL_TIMEOUT_MS,
    request = requestHelperDiagnostics,
    read = getHelperDiagnostics,
  } = options;
  // One signal for the caller leaving and the deadline, handed to every call
  // and raced against it too, so a request that never answers still ends.
  const stop = new AbortController();
  const leave = () => stop.abort(signal?.reason);
  if (signal?.aborted) leave();
  else signal?.addEventListener('abort', leave, { once: true });
  const timer = setTimeout(() => stop.abort(new DiagnosticsTimeout()), timeout);
  try {
    const { id } = await until(request(computerId, logs, { signal: stop.signal }), stop.signal);
    for (;;) {
      await pause(interval, stop.signal);
      try {
        const report = await until(read(computerId, { signal: stop.signal }), stop.signal);
        if (isAnswer(report, id, previous)) return report;
      } catch (err) {
        if (stop.signal.aborted || apiErrorStatus(err) !== 404) throw err;
      }
    }
  } catch (err) {
    // The client's own error for a call cut short says nothing of why.
    throw stop.signal.aborted ? stop.signal.reason : err;
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener('abort', leave);
  }
}
