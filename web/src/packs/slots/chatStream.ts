import type { QueryClient } from '@tanstack/react-query';
import type { CommandReportSource } from '@/types/api';
import type { ActionRequest } from '@/types/sse';
import type { PackApprovalFields } from '../wire';

/** What applying a side-channel artifact has to hand. */
export interface SideChannelContext {
  queryClient: QueryClient;
  /** It comes from a reconnect's backlog, which may predate what the reader did since. */
  replay: boolean;
}

/** Which of the thread's lists a call's result changed, and so is read again then rather than at turn end. */
export type ResultRefresh = 'refreshMarketWatch' | 'refreshWakeups' | 'refreshCommands';

/**
 * What a pack does with the stream, from `src/packs/<name>/slots/chatStream.ts`,
 * read by the stream processor's own chunk.
 */
export interface ChatStreamPart {
  /** The pack's tools whose result changed one of the thread's lists, by tool name. */
  refreshOnResult?: Readonly<Record<string, ResultRefresh>>;
  /**
   * A field of a result's artifact that says it changed one of the thread's
   * lists, whichever tool returned it (a call that set a wakeup of the
   * pack's kind on the way), by the field's name.
   */
  refreshOnArtifact?: Readonly<Record<string, ResultRefresh>>;
  /**
   * Artifacts about the workspace rather than the transcript (a chart layer
   * stored), by `artifact_type`: honored from either lane, since a subagent's
   * change the same workspace. The transcript draws nothing for them.
   */
  artifacts?: Readonly<Record<string, (payload: unknown, context: SideChannelContext) => void>>;
  /**
   * A background command's report, as it opens a turn or a live turn takes it
   * in: what it did after its hand-off came with no stream.
   */
  reported?(source: CommandReportSource, queryClient: QueryClient): void;
  /**
   * What a call stopped for approval carries for the pack, read off its action
   * request (live or replayed) onto the card's state, after base's own fields.
   */
  approvalFields?(request: ActionRequest): PackApprovalFields;
  /**
   * Whether an interrupt is a call of the pack's stopped for approval, beyond
   * what base routes itself (a direct tool's name, a keyed request, a gate's
   * kind): `kind` is the interrupt's, `request` its first action request, the
   * whole interrupt's or alone. A claimed one gets an approval card, which
   * asks the person; nothing a pack returns answers it.
   */
  claimsInterrupt?(kind: string | undefined, request: ActionRequest | undefined): boolean;
}
