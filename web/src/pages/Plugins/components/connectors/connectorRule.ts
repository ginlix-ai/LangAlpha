import { useRule } from '@/hooks/useAccount';
import { useBrokerages } from '@/hooks/useMcpServers';
import { RULE } from '@/lib/accountRules';
import type { CatalogServer } from '@/pages/ChatAgent/utils/api';
import type { ConnectorState } from '../../utils/connectorState';
import { useVendorOf } from '../../hooks/useVendorOf';
import { connectorNeedsUser } from './attention';

/**
 * Whether a row is the user's to use. `held-back`: the organization keeps it
 * off, so there is nothing in it to fix or switch on, only to switch off,
 * disconnect or remove. `unknown`: it cannot be told yet, or the read that
 * tells it failed, so nothing is said of it and nothing in it offered.
 */
export type Availability = 'usable' | 'held-back' | 'unknown';

export interface ConnectorRule {
  availability: (server: Pick<CatalogServer, 'url'>) => Availability;
  usable: (server: Pick<CatalogServer, 'url'>) => boolean;
  /** Something in it is the user's to fix: what every pill, group and dot counts. */
  needsUser: (server: CatalogServer, state?: ConnectorState) => boolean;
  /** Which rows are held back is still being read. */
  pending: boolean;
}

/**
 * The organization's rule on the user's own connectors, row by row. A
 * brokerage's is the trading rule's, told apart by its address as the server
 * tells it, so under the rule a row says nothing until the registry of them
 * has answered: a sign-in asked for before that could be one nobody can make.
 */
export function useConnectorRule(): ConnectorRule {
  const { allowed } = useRule(RULE.userConnectors);
  const { data: brokerages, error } = useBrokerages();
  const vendorOf = useVendorOf();
  const availability = (server: Pick<CatalogServer, 'url'>): Availability => {
    if (allowed) return 'usable';
    const vendor = vendorOf(server.url);
    if (vendor === undefined) return 'unknown';
    return vendor ? 'usable' : 'held-back';
  };
  const usable = (server: Pick<CatalogServer, 'url'>) => availability(server) === 'usable';
  return {
    availability,
    usable,
    needsUser: (server, state) => usable(server) && connectorNeedsUser(server, state),
    pending: !allowed && !brokerages && !error,
  };
}
