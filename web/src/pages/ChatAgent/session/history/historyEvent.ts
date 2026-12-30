import type { ReportSource } from '@/types/api';
import type { TurnModel } from '@/types/chat';
import type { SenderMetadata } from '../provenance';

/** Shape of an SSE history event. */
export interface HistoryEvent {
  agent?: string;
  content?: string;
  timestamp?: string | number;
  /** On a report-back's `user_message`, the run its turn opened, ended or not. */
  report_run_id?: string;
  /** Identifies an unfinished turn without marking its reply rendered. */
  open_run_id?: string;
  reply_model?: TurnModel | null;
  /** On a `user_message`, its query row's metadata. */
  metadata?: SenderMetadata & {
    /** On a report-back only: what it reports on. */
    report_source?: ReportSource;
    [key: string]: unknown;
  };
  messages?: Array<Record<string, unknown>>;
  [key: string]: unknown;
}

/** Older checkpoints lack send times. Keep a Date for local scheduling
 *  without presenting the replay clock as a historical fact. */
export function historyTime(value: string | number | null | undefined) {
  const timestamp = value == null ? null : new Date(value);
  return timestamp && Number.isFinite(timestamp.getTime())
    ? { timestamp }
    : { timestamp: new Date(), timestampEstimated: true };
}
