import type {
  BuiltinMcpServer,
  CatalogServer,
  OrgConnector,
  PluginInfo,
  SkillInfo,
} from '@/pages/ChatAgent/utils/api';
import { skillScope } from './provenance';

/**
 * Every Plugins list's row keys, in one place. A key is what select mode
 * remembers and what a bulk action resolves back to its row, so the list that
 * draws a checkbox and the hook that acts on it have to spell it the same way.
 */

export const pluginRowKey = (plugin: Pick<PluginInfo, 'name'>) => `plugin:${plugin.name}`;

/**
 * Scope-qualified: a workspace row may share its name with the inherited
 * user-tier row it shadows, and an organization row with the user's own, and
 * only the mutated row should read busy.
 */
export const skillRowKey = (skill: Pick<SkillInfo, 'name' | 'origin' | 'workspace_id'>) =>
  `${skillScope(skill) ?? ''}:${skill.name}`;

/**
 * A connector row of any tier. One list spans the user's rows, the ones the
 * app ships and the organization's, which go to different endpoints, so the
 * rows travel tagged rather than as parallel arrays and the key carries the
 * tier. An organization's row is searched and counted with the others but
 * never selected: a member has nothing to switch, move or remove on it.
 */
export type ConnectorRow = SelectableConnectorRow | { tier: 'org'; server: OrgConnector };

export type SelectableConnectorRow =
  | { tier: 'builtin'; server: BuiltinMcpServer }
  | { tier: 'catalog'; server: CatalogServer };

export const connectorRowKey = (row: ConnectorRow) => `${row.tier}:${row.server.name}`;
