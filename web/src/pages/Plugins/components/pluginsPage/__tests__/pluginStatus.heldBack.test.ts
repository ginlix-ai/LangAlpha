import { describe, expect, it } from 'vitest';
import { httpCatalogServer } from '@/test/factories';
import type { PluginInfo } from '@/pages/ChatAgent/utils/api/plugins';
import { pluginStatus } from '../pluginStatus';

const plugin = {
  name: 'acme',
  enabled: true,
  components: [{ kind: 'mcp', name: 'acme', key: 'acme' }],
} as PluginInfo;
const servers = [httpCatalogServer({ name: 'acme', plugin_name: 'acme', oauth_status: 'needs_reauth' })];

describe('a plugin whose connector a rule holds back', () => {
  it('asks the user for nothing until the rule changes', () => {
    expect(pluginStatus(plugin, servers, () => true).needsUser).toBe(true);
    expect(pluginStatus(plugin, servers, () => false)).toMatchObject({ problem: null, needsUser: false, fix: null });
  });
});
