import type { TFunction } from 'i18next';
import type { EffectiveServer } from '../../utils/api';

export interface ConnectorGroup {
  key: string;
  title: string;
  items: EffectiveServer[];
}

const byName = (a: { name: string }, b: { name: string }) => a.name.localeCompare(b.name);

/**
 * A workspace's connectors by who put each one here, under the headings
 * `skillSections` gives its skills: the user's own, the organization's, each
 * installed plugin's, each the app ships with, then a built-in no plugin
 * claims. Sorted by name, since the server lists the ones that are off last
 * and a row must not move for being switched.
 */
export function connectorGroups(t: TFunction, servers: readonly EffectiveServer[]): ConnectorGroup[] {
  const own: EffectiveServer[] = [];
  const org: EffectiveServer[] = [];
  const builtIn: EffectiveServer[] = [];
  const installed = new Map<string, EffectiveServer[]>();
  const shipped = new Map<string, EffectiveServer[]>();
  for (const server of [...servers].sort(byName)) {
    const plugin = server.plugin_name;
    if (server.origin === 'org') org.push(server);
    else if (plugin) {
      const bundle = server.origin === 'builtin' ? shipped : installed;
      bundle.set(plugin, [...(bundle.get(plugin) ?? []), server]);
    } else if (server.origin === 'builtin') builtIn.push(server);
    else own.push(server);
  }
  const plugins = (bundles: Map<string, EffectiveServer[]>) =>
    [...bundles]
      .map(([name, items]) => ({ key: `plugin:${name}`, title: name, items }))
      .sort((a, b) => a.title.localeCompare(b.title));
  return [
    { key: 'own', title: t('plugins:skillsPage.addedByYou'), items: own },
    { key: 'org', title: t('plugins:skillsPage.organization'), items: org },
    ...plugins(installed),
    ...plugins(shipped),
    { key: 'builtIn', title: t('plugins:skillsPage.builtIn'), items: builtIn },
  ].filter((group) => group.items.length > 0);
}
