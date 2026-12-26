import type {
  CatalogServer,
  EffectiveServer,
  ProbeVerdict,
} from '../../utils/api';
import { isOauthBroken } from './oauthState';

/**
 * Pure derivation shared by the MCP surfaces — the predicates more than one
 * module has to agree on.
 *
 * Each of these had at least two copies before. The discovery gate lived in
 * both `useMcpServers` (the self-stopping poll) and the workspace's connector
 * list (the auto-probe) and had to stay conjunct-for-conjunct identical or the
 * window would poll for a probe it never runs. Holding them here makes "these
 * agree" a property of the code rather than of review discipline.
 *
 * The OAuth predicates live in `oauthState`, apart from the labels here: the
 * sidebar asks whether a brokerage is connected on every page, and a module's
 * code ships in one chunk, so sharing a file would put the Plugins page's
 * probe copy on first load.
 */

/**
 * Where a connector form opened over another dialog sits: above that dialog
 * (1010) and under the questions a sign-in asks (1015 and 1020), which its own
 * save can raise while it stays open. The shell's own step for a stacked dialog
 * would hide them.
 */
export const STACKED_FORM_LAYER = 1012;

/**
 * The row's tools are discovered host-side, so an in-sandbox probe is wrong for
 * it (the backend 409s one). Shared by the auto-probe gate below and the row's
 * "Test connection" menu item, which have to agree.
 */
export function isHostDiscovered(server: Pick<EffectiveServer, 'oauth_status'>): boolean {
  return !!server.oauth_status;
}

/**
 * Whether a row's workspace-local detail (tool count, discovery error, missing
 * secrets) is still worth showing. A broken OAuth connection makes all of it
 * stale — the cached status predates the disconnect — and rendering it beside
 * the way to sign in hands the user two contradictory next steps.
 */
export function showsWorkspaceDetail(server: EffectiveServer): boolean {
  return server.enabled && !isOauthBroken(server.oauth_status);
}

/**
 * The row is waiting on an in-sandbox discovery probe.
 *
 * Two consumers must read this the same way: the workspace list's self-stopping
 * poll and its Connectors tab's auto-probe. If the poll counts a row the tab
 * never probes, the window polls forever; if the tab probes a row the poll ignores, the result
 * never lands. Builtins are always connected, and OAuth rows are discovered
 * host-side (an in-sandbox probe 409s) — neither qualifies.
 */
export function needsDiscoveryProbe(server: EffectiveServer): boolean {
  return (
    server.origin === 'user' &&
    !isHostDiscovered(server) &&
    server.enabled &&
    server.status === 'pending'
  );
}

/**
 * A connector still being checked, as its row says it: an i18n key, or null
 * once there is nothing to wait for. A workspace that is stopped checks
 * nothing, so its new connectors wait for it rather than read as checking.
 */
export function checkingNoteKey(
  server: EffectiveServer,
  { checking, sandboxRunning, sandboxWarming }: {
    /** A discovery probe is in flight for this row. */
    checking: boolean;
    sandboxRunning: boolean;
    /** The sandbox is coming up, and the check runs once it is. */
    sandboxWarming: boolean;
  },
): string | null {
  if (!server.enabled) return null;
  if (checking) return 'mcp:lifecycle.verifying';
  if (!needsDiscoveryProbe(server)) return null;
  if (sandboxRunning) return 'mcp:lifecycle.verifying';
  return sandboxWarming ? 'mcp:lifecycle.starting' : 'mcp:lifecycle.waiting';
}

// ---------------------------------------------------------------------------
// Probe verdicts
// ---------------------------------------------------------------------------

/** What a stored verdict asks of the row that carries it. */
export interface McpProbeRowState {
  /** What the check settled about OAuth. `wants` is the 401 that names it and
   *  `no` is a server that answered without one; `unknown` is a check that
   *  never got far enough to learn, which must leave a never-connected row its
   *  Connect button rather than take it away over a dropped packet. */
  oauth: 'wants' | 'no' | 'unknown';
  /** i18n key for the row's inline note, null when the verdict wants none. */
  noteKey: string | null;
  /** `RowNote`'s own vocabulary: a verdict the user has to act on is a fact
   *  about the row, a server that refused us is a consequence worth the
   *  warning colour. */
  tone: 'muted' | 'warning';
  /** Show the server's own line instead of the key, when it sent one. Only
   *  the unreachable arm has anything worth reading there: every other
   *  verdict is already the whole answer. */
  wire: boolean;
}

/**
 * One table for the row vocabulary, the way `taskStatusUi` holds the task one
 * and `McpProbePanel` holds the form's. The row and the form say different
 * things about the same verdict -- a row has a button and a clause, the form
 * a sentence and a tool list -- so they are two vocabularies rather than one
 * restated, but each is declared once.
 */
const PROBE_ROW_STATE: Record<ProbeVerdict, McpProbeRowState> = {
  ok: { oauth: 'no', noteKey: null, tone: 'muted', wire: false },
  ok_authed: { oauth: 'no', noteKey: null, tone: 'muted', wire: false },
  // The note is the fallback for a row Connect cannot speak for: the button is
  // offered on http only, and an sse server that answers 401 still wants one.
  oauth: { oauth: 'wants', noteKey: 'mcp:probe.rowOauth', tone: 'muted', wire: false },
  needs_credential: {
    oauth: 'no',
    noteKey: 'mcp:probe.rowCredential',
    tone: 'muted',
    wire: false,
  },
  credential_rejected: {
    oauth: 'no',
    noteKey: 'mcp:probe.rowCredentialRejected',
    tone: 'warning',
    wire: false,
  },
  // Nothing was dialled: the check stopped at the vault, so it learned as
  // little about auth as a dropped packet did and must leave Connect offered.
  missing_secrets: {
    oauth: 'unknown',
    noteKey: 'mcp:probe.rowMissingSecrets',
    tone: 'muted',
    wire: false,
  },
  unreachable: {
    oauth: 'unknown',
    noteKey: 'mcp:probe.rowUnreachable',
    tone: 'warning',
    wire: true,
  },
};

/** The row's reading of a verdict, or null when nothing has probed the row
 *  yet -- which is not the same as a verdict of `ok` and must not render as
 *  one. An unknown word from a newer backend reads as unprobed too. */
export function probeRowState(
  verdict: ProbeVerdict | null | undefined,
): McpProbeRowState | null {
  return verdict ? (PROBE_ROW_STATE[verdict] ?? null) : null;
}

/**
 * How long a kicked probe is still expected to land. The catalog list re-asks
 * for exactly this long (`useMcpCatalog`), so it is also the whole span in
 * which the page can honestly claim to be checking: past it, nothing is
 * asking.
 */
export const PROBE_KICK_WINDOW_MS = 45_000;

/**
 * Whether a verdict is still on its way for this row. A row nothing ever
 * kicked, and one whose kick has aged out of the window, are both just rows
 * with no verdict -- the copy that used to sit there said "checking" for the
 * life of the tab and never changed its mind.
 *
 * `now` is the caller's clock (`useNow`): the answer changes when the window
 * closes, and a poll that returns the same rows brings no new input to notice
 * it by.
 */
export function probeStillLanding(
  server: Pick<CatalogServer, 'enabled' | 'transport' | 'probe' | 'probe_kicked_at'>,
  now: number,
): boolean {
  // `http` is the whole probeable set (the host dials streamable HTTP, so
  // stdio and sse rows are never kicked), a disabled row is dialled by nothing
  // at all however recently it was kicked, and a verdict in hand ends the wait.
  // The catalog poll (`useMcpCatalog`) filters on the same transport and the
  // same `enabled`, so the span the copy promises and the span something is
  // asking in are one span.
  if (!server.enabled || server.transport !== 'http' || server.probe) return false;
  const kickedAt = server.probe_kicked_at ? Date.parse(server.probe_kicked_at) : NaN;
  return Number.isFinite(kickedAt) && now - kickedAt < PROBE_KICK_WINDOW_MS;
}
