import { beforeEach, describe, expect, it, vi } from 'vitest';
import { renderHookWithProviders } from '@/test/utils';
import { httpCatalogServer } from '@/test/factories';
import type { CatalogServer, OrgConnector } from '@/pages/ChatAgent/utils/api';
import { connectorAttention, useShellData } from '../useShellData';

let servers: CatalogServer[] = [];
let org: Partial<OrgConnector>[] = [];
let allowed = true;
vi.mock('@/hooks/useMcpServers', () => ({
  useMcpCatalog: () => ({ data: { servers } }),
  useBuiltinMcpServers: () => ({ data: { servers: [] } }),
  useBrokerages: () => ({ data: [] }),
  useOrgConnectors: () => ({ data: org }),
}));
vi.mock('@/hooks/useAccount', () => ({ useRule: () => ({ allowed, who: { start: '', mid: '' } }) }));
vi.mock('@/hooks/usePlugins', () => ({ usePlugins: () => ({ data: undefined }) }));
vi.mock('@/hooks/useSkills', () => ({ useSkills: () => ({ data: undefined }) }));
vi.mock('@/hooks/useSubagents', () => ({ useSubagents: () => ({ data: undefined }) }));
vi.mock('@/hooks/useUserVault', () => ({ useUserVaultSecrets: () => ({ data: undefined }) }));

const tally = () => renderHookWithProviders(() => useShellData()).result.current.connectors!;

/** The rail's dot and the summary line speak for every row the page lists. */
describe('the rail counts connectors', () => {
  beforeEach(() => {
    servers = [];
    org = [];
    allowed = true;
  });

  it('counts what the organization sets up, and what stopped working in it', () => {
    org = [
      { auth: 'member', connection_status: 'needs_reauth' },
      { auth: 'shared', connection_status: null, discovery: 'error' },
      { auth: 'member', connection_status: null },
      { auth: 'shared', connection_status: null, discovery: 'ok' },
    ];
    expect(tally()).toMatchObject({ total: 4, signIn: 1, unreachable: 1, off: 0 });
  });

  it('asks nothing for a row a rule holds back', () => {
    servers = [httpCatalogServer({ name: 'mine', oauth_status: 'needs_reauth' })];
    expect(connectorAttention(tally())).toBe(1);
    allowed = false;
    expect(tally()).toMatchObject({ total: 1, signIn: 0, off: 1 });
  });
});
