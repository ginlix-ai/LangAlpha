// @vitest-environment node
import { describe, it, expect } from 'vitest';
import {
  checkingNoteKey,
  needsDiscoveryProbe,
  PROBE_KICK_WINDOW_MS,
  probeRowState,
  probeStillLanding,
  showsWorkspaceDetail,
} from '../mcpState';
import { canDisconnectOauth, isOauthBroken, needsOauthConnect } from '../oauthState';
import type {
  EffectiveServer,
  McpOauthStatus,
  ProbeVerdict,
} from '../../../utils/api';
import { httpCatalogServer } from '@/test/factories';

/**
 * The shared MCP selectors. These exist because their consumers must agree —
 * so the tests here are mostly about the *disagreements* that used to be
 * possible, not about restating each branch.
 */

function makeServer(overrides: Partial<EffectiveServer> = {}): EffectiveServer {
  return {
    name: 'placeholder_server',
    origin: 'user',
    transport: 'stdio',
    enabled: true,
    editable: true,
    status: 'pending',
    error: '',
    tool_count: 0,
    tools: [],
    missing_secrets: [],
    env_refs: [],
    header_refs: [],
    description: '',
    instruction: '',
    tool_exposure_mode: 'summary',
    command: 'npx',
    args: [],
    url: null,
    config_version: 1,
    ...overrides,
  };
}

describe('isOauthBroken', () => {
  it('is false when there is no OAuth connection at all', () => {
    expect(isOauthBroken(null)).toBe(false);
    expect(isOauthBroken(undefined)).toBe(false);
  });

  it('is false only for a live connection, true for every other state', () => {
    expect(isOauthBroken('connected')).toBe(false);
    for (const s of ['revoked', 'needs_reauth', 'refresh_ambiguous'] as const) {
      expect(isOauthBroken(s)).toBe(true);
    }
  });
});

describe('the OAuth action predicates', () => {
  // Written as negations so a newly-added status is covered by default. These
  // pin that property: the only status NOT needing a connect is 'connected',
  // and the only ones with nothing to disconnect are none-at-all and 'revoked'.
  const ALL: Array<McpOauthStatus | null | undefined> = [
    null,
    undefined,
    'connected',
    'needs_reauth',
    'refresh_ambiguous',
    'revoked',
  ];

  it('needsOauthConnect covers everything except a live connection', () => {
    for (const s of ALL) expect(needsOauthConnect(s)).toBe(s !== 'connected');
  });

  it('canDisconnectOauth covers every existing connection except an already-revoked one', () => {
    for (const s of ALL) expect(canDisconnectOauth(s)).toBe(!!s && s !== 'revoked');
  });
});

describe('showsWorkspaceDetail', () => {
  it('shows detail for a plain enabled row', () => {
    expect(showsWorkspaceDetail(makeServer({ status: 'connected' }))).toBe(true);
  });

  it('hides detail on a disabled row', () => {
    expect(showsWorkspaceDetail(makeServer({ enabled: false }))).toBe(false);
  });

  it('hides detail behind a broken OAuth connection — the cached status predates the disconnect', () => {
    // This is the invariant the needs_secret gate used to miss: a revoked row
    // whose last-known status is still needs_secret must not offer a local fix.
    expect(
      showsWorkspaceDetail(makeServer({ status: 'needs_secret', oauth_status: 'revoked' })),
    ).toBe(false);
  });

  it('still shows detail on a healthy OAuth row', () => {
    expect(
      showsWorkspaceDetail(makeServer({ status: 'connected', oauth_status: 'connected' })),
    ).toBe(true);
  });
});

describe('needsDiscoveryProbe', () => {
  it('admits an enabled, pending account server', () => {
    expect(needsDiscoveryProbe(makeServer({ origin: 'user' }))).toBe(true);
  });

  it('rejects builtins (process-global, always connected)', () => {
    expect(needsDiscoveryProbe(makeServer({ origin: 'builtin' }))).toBe(false);
  });

  it('rejects OAuth rows — discovery is host-side, an in-sandbox probe 409s', () => {
    expect(needsDiscoveryProbe(makeServer({ oauth_status: 'connected' }))).toBe(false);
    expect(needsDiscoveryProbe(makeServer({ oauth_status: 'revoked' }))).toBe(false);
  });

  it('rejects a disabled row', () => {
    expect(needsDiscoveryProbe(makeServer({ enabled: false }))).toBe(false);
  });

  it('rejects any already-resolved status', () => {
    for (const status of ['connected', 'error', 'needs_secret', 'disabled', 'unknown'] as const) {
      expect(needsDiscoveryProbe(makeServer({ status }))).toBe(false);
    }
  });
});

describe('checkingNoteKey', () => {
  const note = (server: Partial<EffectiveServer>, at: Partial<Parameters<typeof checkingNoteKey>[1]> = {}) =>
    checkingNoteKey(makeServer(server), {
      checking: false,
      sandboxRunning: true,
      sandboxWarming: false,
      ...at,
    });

  it('says what an unchecked connector waits on', () => {
    expect(note({})).toBe('mcp:lifecycle.verifying');
    expect(note({}, { sandboxRunning: false, sandboxWarming: true })).toBe('mcp:lifecycle.starting');
    expect(note({}, { sandboxRunning: false })).toBe('mcp:lifecycle.waiting');
  });

  it('says a check in flight whatever the row last knew', () => {
    expect(note({ status: 'connected' }, { checking: true })).toBe('mcp:lifecycle.verifying');
  });

  it('is silent on a row nothing is going to check', () => {
    expect(note({ status: 'connected' })).toBeNull();
    expect(note({ status: 'error' })).toBeNull();
    expect(note({ enabled: false }, { checking: true })).toBeNull();
    expect(note({ origin: 'builtin' })).toBeNull();
    expect(note({ oauth_status: 'connected' })).toBeNull();
  });
});

/**
 * The row's reading of a stored verdict. Two arms are load-bearing and were
 * both wrong: `oauth` is the only one that positively asks for a connection,
 * and `unreachable` is the only one that settled nothing at all.
 */
describe('probeRowState', () => {
  it('has no reading for a row nothing has probed, or for a word it does not know', () => {
    expect(probeRowState(null)).toBeNull();
    expect(probeRowState(undefined)).toBeNull();
    expect(probeRowState('from_a_newer_backend' as ProbeVerdict)).toBeNull();
  });

  it('asks for a connection on the 401 that names OAuth, and nowhere else', () => {
    const wants = (['ok', 'ok_authed', 'oauth', 'needs_credential', 'credential_rejected', 'missing_secrets', 'unreachable'] as const)
      .filter((v) => probeRowState(v)?.oauth === 'wants');
    expect(wants).toEqual(['oauth']);
  });

  it('carries a note for the OAuth verdict, for the rows Connect cannot speak for', () => {
    // Connect is offered on http only, and an sse server that answers 401 still
    // wants one: that row used to render nothing at all.
    expect(probeRowState('oauth')?.noteKey).toBe('mcp:probe.rowOauth');
  });

  it('settles nothing from a check that never reached the server', () => {
    // `connect: false` here took the button away from an OAuth-eligible server
    // the user had never connected, over one dropped packet.
    expect(probeRowState('unreachable')?.oauth).toBe('unknown');
    expect(probeRowState('unreachable')?.wire).toBe(true);
    // `missing_secrets` never dialled at all: the check stopped at the vault,
    // so it is the same kind of silence as a dropped packet, not an answer.
    expect(probeRowState('missing_secrets')?.oauth).toBe('unknown');
    // A server that answered is the only thing that rules a connection out.
    for (const v of ['ok', 'ok_authed', 'needs_credential', 'credential_rejected'] as const) {
      expect(probeRowState(v)?.oauth).toBe('no');
    }
  });
});

/**
 * Whether a verdict is still on its way. The copy this answers for promises
 * something is checking, so it has to agree with the poll that would go and
 * get the verdict, and that poll asks for enabled `http` rows only.
 */
describe('probeStillLanding', () => {
  const KICKED_AT = '2026-01-01T00:00:00.000Z';
  const insideWindow = Date.parse(KICKED_AT) + PROBE_KICK_WINDOW_MS - 1_000;
  const kicked = httpCatalogServer({ probe_kicked_at: KICKED_AT });

  it('is not landing on a disabled row, however recently it was kicked', () => {
    // The host dials enabled rows only, and the catalog poll stops asking for
    // this row on the same test: a row kicked and then switched off rendered
    // "checking" for the whole window with nobody checking.
    expect(probeStillLanding({ ...kicked, enabled: false }, insideWindow)).toBe(false);
  });

  it('is landing on the same row while it is enabled', () => {
    expect(probeStillLanding({ ...kicked, enabled: true }, insideWindow)).toBe(true);
  });
});
