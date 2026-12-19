import { useQuery } from '@tanstack/react-query';
import { useMemo } from 'react';
import { useSettledServerPacks } from '@/hooks/useServerPacks';
import { queryKeys } from '@/lib/queryKeys';
import { needsOauthConnect } from '@/pages/ChatAgent/components/mcp/oauthState';
import { brokerageForUrl } from '@/pages/Plugins/brokerageHost';

// The nav asks this on every page, so it loads with the app shell, and the
// fetchers are imported only when a query runs: `useBrokerages` and
// `useMcpCatalog` would bring all of useMcpServers and the MCP client into the
// first load. The keys and stale times are theirs, so both halves still read
// and fill the cache the Plugins page uses.
const mcpApi = () => import('@/pages/ChatAgent/utils/api/mcp');
const brokerageApi = () => import('@/packs/finance/plugins/brokerageApi');

/**
 * Whether the user has a live connection to one of the shipped brokerages.
 *
 * Three answers, not two: `undefined` is "not known yet", and a caller that
 * reads it as `false` announces "you have no broker" to someone whose catalog
 * simply has not landed. Both halves are queries the Plugins page already
 * owns, so this is a cache read once that page has been opened, and the join
 * is the same host match every brokerage surface uses -- a row pointed at
 * another address has stopped being the broker, here as everywhere else.
 * With `enabled` false it asks nothing and stays `undefined` unless the cache
 * already holds both halves. The list is finance's, under the key base keeps
 * it at while finance is offered, so it is asked only once the server has said
 * it runs finance, whatever the caller passes.
 */
export function useHasConnectedBrokerage(enabled = true): boolean | undefined {
  const served = useSettledServerPacks()?.has('finance') === true;
  const { data: brokerages } = useQuery({
    queryKey: queryKeys.brokerages.list(),
    queryFn: () => brokerageApi().then((api) => api.getBrokerages()),
    staleTime: Infinity,
    enabled: enabled && served,
  });
  const { data: catalog } = useQuery({
    queryKey: queryKeys.mcp.catalog(),
    queryFn: () => mcpApi().then((api) => api.getMcpCatalog()),
    staleTime: 60_000,
    enabled,
  });
  return useMemo(() => {
    if (!brokerages || !catalog) return undefined;
    return catalog.servers.some(
      (row) => !needsOauthConnect(row.oauth_status) && !!brokerageForUrl(row.url, brokerages),
    );
  }, [brokerages, catalog]);
}
