/**
 * Getting diagnostics from a machine's helper. The server only passes the ask
 * on to the machine and keeps whatever comes back, so the answer is read by
 * polling until the report carrying this ask's id lands.
 */
import { delay } from '@/api/client';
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
  signal?: AbortSignal;
  interval?: number;
  timeout?: number;
  request?: typeof requestHelperDiagnostics;
  read?: typeof getHelperDiagnostics;
}

/** A checks run over a slow link plus 200 log lines comes back in seconds; 30 is room for a busy machine. */
const POLL_INTERVAL_MS = 1000;
const POLL_TIMEOUT_MS = 30_000;

/** This ask's report. Every ask has an id of its own, so a report carrying it answers no other. */
export function isAnswer(report: HelperDiagnostics, id: string): boolean {
  // A report the helper sent without an id can't be shown to answer this ask.
  return report.id === id;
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
    signal,
    interval = POLL_INTERVAL_MS,
    timeout = POLL_TIMEOUT_MS,
    request = requestHelperDiagnostics,
    read = getHelperDiagnostics,
  } = options;
  // One signal for the caller leaving and the deadline, handed to every call,
  // which the client ends a request on, so one that never answers still ends.
  const stop = new AbortController();
  const leave = () => stop.abort(signal?.reason);
  if (signal?.aborted) leave();
  else signal?.addEventListener('abort', leave, { once: true });
  const timer = setTimeout(() => stop.abort(new DiagnosticsTimeout()), timeout);
  try {
    const { id } = await request(computerId, logs, { signal: stop.signal });
    for (;;) {
      await delay(interval, stop.signal);
      try {
        const report = await read(computerId, { signal: stop.signal });
        if (isAnswer(report, id)) return report;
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
