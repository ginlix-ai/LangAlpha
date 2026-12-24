// @vitest-environment node
/**
 * The binding words cross the API in two spellings. Rows written before this
 * release, and a server of the previous release, say `ptc` and `ptc_only`;
 * this build reads both as `computer` and `computer_only`, and writes the
 * previous spelling, since a server of the previous release refuses any other.
 * Each path is driven through the mocked client, so a reader or writer that
 * skips the mapping fails here.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';

vi.mock('@/api/client', () => ({
  api: { get: vi.fn(), post: vi.fn(), put: vi.fn(), patch: vi.fn(), delete: vi.fn() },
}));

import { api } from '@/api/client';
import {
  discoverWorkspaceMcpServer,
  encodeBindingPatch,
  getMcpCatalog,
  getMcpCatalogServerTools,
  getWorkspaceMcpServers,
  setMcpCatalogServerBinding,
} from '../api/mcp';
import { setBrokerageEnabled } from '@/packs/finance/plugins/brokerageApi';

const get = api.get as Mock;
const post = api.post as Mock;
const patch = api.patch as Mock;

const storedRow = { name: 'moomoo', tool_binding: { quote: 'ptc', order: 'direct' }, binding_preset: 'ptc_only' };
const readRow = { name: 'moomoo', tool_binding: { quote: 'computer', order: 'direct' }, binding_preset: 'computer_only' };
const storedTool = { name: 'quote', binding: 'ptc', allowed: ['ptc', 'both'] };
const readTool = { name: 'quote', binding: 'computer', allowed: ['computer', 'both'] };

beforeEach(() => {
  vi.clearAllMocks();
});

describe('reading the binding words', () => {
  it('reads a catalog row', async () => {
    get.mockResolvedValue({ data: { servers: [storedRow], max_servers: 20 } });
    expect((await getMcpCatalog()).servers).toEqual([readRow]);
  });

  it("reads a catalog server's tools", async () => {
    get.mockResolvedValue({ data: { server_name: 'moomoo', order_modes: [], tools: [storedTool], discovered_at: null } });
    expect((await getMcpCatalogServerTools('moomoo')).tools).toEqual([readTool]);
  });

  it('reads the row a binding change answers with', async () => {
    patch.mockResolvedValue({ data: storedRow });
    expect(await setMcpCatalogServerBinding('moomoo', {})).toEqual(readRow);
  });

  it('reads the row a brokerage switch answers with', async () => {
    patch.mockResolvedValue({ data: storedRow });
    expect(await setBrokerageEnabled('moomoo', true)).toEqual(readRow);
  });

  it("reads a workspace's servers' tools", async () => {
    get.mockResolvedValue({ data: { servers: [{ name: 'moomoo', tools: [storedTool] }], max_servers: 20 } });
    expect((await getWorkspaceMcpServers('ws-1')).servers[0].tools).toEqual([readTool]);
  });

  it("reads a workspace discovery's tools", async () => {
    post.mockResolvedValue({ data: { server: { server_name: 'moomoo', status: 'connected', tools: [storedTool], error: '' } } });
    expect((await discoverWorkspaceMcpServer('ws-1', 'moomoo')).tools).toEqual([readTool]);
  });
});

describe('writing the binding words', () => {
  it('spells a patch the way a server of the previous release takes it', () => {
    expect(encodeBindingPatch({
      tool_binding_set: { quote: 'computer', order: 'direct', news: 'both' },
      tool_binding_unset: ['old'],
      binding_preset: 'computer_only',
      order_approval: { live: false },
    })).toEqual({
      tool_binding_set: { quote: 'ptc', order: 'direct', news: 'both' },
      tool_binding_unset: ['old'],
      binding_preset: 'ptc_only',
      order_approval: { live: false },
    });
    expect(encodeBindingPatch({ binding_preset: null })).toEqual({ binding_preset: null });
  });

  it('sends a binding change in that spelling', async () => {
    patch.mockResolvedValue({ data: storedRow });
    await setMcpCatalogServerBinding('moomoo', { tool_binding_set: { quote: 'computer' }, binding_preset: 'computer_only' });
    expect(patch).toHaveBeenCalledWith('/api/v1/mcp/servers/moomoo/binding', {
      tool_binding_set: { quote: 'ptc' },
      binding_preset: 'ptc_only',
    });
  });
});
