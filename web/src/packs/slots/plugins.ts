import type { ComponentType } from 'react';
import type {
  CatalogServer,
  McpOrderMode,
  McpServerBindingPatch,
  McpToolSummary,
} from '@/pages/ChatAgent/utils/api';

/** Drawn at the start of a tool's row, before what base says about the tool. */
export interface ToolBadge {
  key: string;
  Badge: ComponentType<{ tool: McpToolSummary }>;
}

export interface ServerSwitchesProps {
  catalog: CatalogServer;
  /** The kinds of order this vendor has, as the server answers it. Off the
   *  vendor's curation and not the tool snapshot, so a row discovery has not
   *  reached yet still offers the gates that will govern its orders. */
  orderModes: McpOrderMode[] | undefined;
  busy: boolean;
  onPatch: (body: McpServerBindingPatch) => void;
}

/** Rows a pack adds under a server's row-wide switches; each renders `<li>`s of that list. */
export interface ServerSwitches {
  key: string;
  Switches: ComponentType<ServerSwitchesProps>;
}

/** The places on the Plugins page that draw a pack's block: the column beside a
 *  Brokerages tab, and the one line said above the orders where it has no room. */
export type PluginBlockPlace = 'brokeragesAside' | 'brokeragesLine';

/** A tab of the Brokerages section, before the connections themselves. */
export interface BrokerageTab {
  /** Its `?view=` value. */
  id: string;
  labelKey: string;
  Body: ComponentType;
  /** Offered only on a settled `true` for this name from the pack's `useGates` (`slots/shell`). */
  gate?: string;
  /** The section opens on this tab, where a link names none, on a settled `true` for this name, which it waits a moment for. */
  landsOn?: string;
  /** Once opened, it stays mounted and hidden behind the other tabs, for one whose state costs something to load again. */
  keepMounted?: boolean;
}

/** What a pack adds to the Plugins page, from `src/packs/<name>/slots/plugins.ts(x)`. */
export interface PluginsPart {
  toolBadges?: readonly ToolBadge[];
  serverSwitches?: readonly ServerSwitches[];
  /** At most one block per place across the selected packs. */
  blocks?: Readonly<Partial<Record<PluginBlockPlace, ComponentType>>>;
  brokerageTabs?: readonly BrokerageTab[];
}
