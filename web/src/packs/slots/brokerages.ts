import type { Brokerage, CatalogServer } from '@/pages/ChatAgent/utils/api';

/**
 * The brokerage registry and the server routes behind it, from
 * `src/packs/<name>/slots/brokerages.ts`: the vendors a connect asks about
 * first, which the Plugins page, the MCP forms and a vendor's mark all read.
 * A slot apart from `plugins` because those load outside the Plugins page and
 * would otherwise bring its badges and blocks along. At most one selected pack
 * keeps one, and a server that does not run it lists no vendors.
 */
export interface BrokeragesPart {
  /** The brokerages the server ships connectors for. */
  list: () => Promise<Brokerage[]>;
  /** Turns one on or off; the server creates its catalog row the first time. */
  setEnabled: (name: string, enabled: boolean) => Promise<CatalogServer>;
  /** The path of the server's proxy for a listed vendor's own logo. */
  iconPath: (name: string) => string;
}
