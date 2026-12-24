import { describe, it, expect, vi } from 'vitest';
import { act, render, renderHook } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createElement, type ReactNode } from 'react';
import i18n from '@/i18n';

/**
 * A build that carries no pack: Settings draws base's sections alone, an
 * address naming a pack's section opens the first one as an unknown one does,
 * the palette finds none of a pack's settings, and the Plugins page draws
 * without a pack's block, badges or order gates.
 */

vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
vi.mock('virtual:packs/settingsMeta', () => ({ default: [] }));
vi.mock('virtual:packs/settings', () => ({ default: [] }));
vi.mock('virtual:packs/plugins', () => ({ default: [] }));

const panel = vi.hoisted(() => (name: string) => async () => {
  const { createElement: h } = await import('react');
  return { [name]: () => h('i', { 'data-panel': name }) };
});
vi.mock('@/pages/Settings/panels/AccountPanel', panel('AccountPanel'));
vi.mock('@/pages/Settings/panels/GeneralPanel', panel('GeneralPanel'));
vi.mock('@/pages/Settings/panels/InvestingProfilePanel', panel('InvestingProfilePanel'));
vi.mock('@/pages/Settings/panels/TradingPermissionSection', panel('TradingPermissionSection'));
vi.mock('@/pages/ChatAgent/components/ComputersDialogHost', () => ({ default: () => null }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null, isLoading: false }) }));
vi.mock('@/hooks/usePreferences', () => ({ usePreferences: () => ({ preferences: null, isLoading: false, isLoaded: true }) }));
vi.mock('@/hooks/useFeatures', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useFeatures')>()),
  useFeatures: () => ({ data: [], isPending: false }),
}));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/components/CreateWorkspaceHost', () => ({ useOpenCreateWorkspace: () => () => {} }));

import Settings from '@/pages/Settings/Settings';
import { GROUPS, SECTIONS, SETTINGS, readSection, searchableSettings } from '@/pages/Settings/sections';
import { useLocalSources } from '@/components/CommandPalette/useLocalSources';
import { ToolAccessSwitches, ToolBindingControl } from '@/pages/Plugins/components/ToolAccess';
import { Brokerages } from '@/pages/Plugins/components/Brokerages';
import type { CatalogServer, McpToolSummary } from '@/pages/ChatAgent/utils/api';

const FINANCE_ANCHORS = ['investing-profile', 'reset-preferences', 'trading-permission'];

function shell(children: ReactNode, at = '/settings') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return createElement(
    QueryClientProvider,
    { client },
    createElement(MemoryRouter, { initialEntries: [at] }, children),
  );
}

describe('Settings with no pack', () => {
  it('holds base’s sections and groups alone, the portal’s pages after Profile', () => {
    expect(Object.keys(SECTIONS)).not.toContain('preferences');
    expect(Object.keys(SECTIONS)).not.toContain('trading');
    expect(GROUPS.map((group) => [group.labelKey, group.sections, group.portalAfter])).toEqual([
      ['settings:group.account', ['account', 'plan'], 'account'],
      ['settings:group.app', ['general', 'appearance', 'chat', 'artifacts', 'desktop'], undefined],
      ['settings:group.agent', ['agent', 'computers', 'model', 'server', 'integrations'], undefined],
      ['settings:group.labs', ['experiments'], undefined],
    ]);
  });

  it('finds none of finance’s settings', () => {
    const anchors = searchableSettings(true).map((entry) => entry.anchor);
    expect(anchors).toContain('theme');
    for (const anchor of FINANCE_ANCHORS) expect(anchors).not.toContain(anchor);
    expect(Object.keys(SETTINGS)).not.toContain('tradingPermission');
  });

  it('reads an address naming a finance section as an unknown one', () => {
    expect(readSection(new URLSearchParams('tab=trading'), '')).toBe('account');
    expect(readSection(new URLSearchParams('tab=preferences'), '')).toBe('account');
    expect(readSection(new URLSearchParams('tab=general'), '#trading-permission')).toBe('general');
  });

  it('opens ?tab=trading on the first section, with no finance link in the rail', async () => {
    const { container } = render(shell(createElement(Settings), '/settings?tab=trading'));
    await act(async () => {});
    expect(container.querySelector('.settings-head h1')?.textContent).toBe(i18n.t('settings:section.account'));
    expect(container.querySelector('[data-panel]')?.getAttribute('data-panel')).toBe('AccountPanel');
    const links = [...container.querySelectorAll('.settings-rail a')].map((a) => a.getAttribute('href'));
    expect(links).toContain('/settings?tab=general');
    expect(links).not.toContain('/settings?tab=trading');
    expect(links).not.toContain('/settings?tab=preferences');
  });
});

describe('the command palette with no pack', () => {
  it('lists no finance setting', () => {
    const verbs = {
      t: (key: string) => i18n.t(key),
      newWork: { workspaceId: undefined, canStartThread: false, where: '' },
      openInNewTab: null,
    } as unknown as Parameters<typeof useLocalSources>[0];
    const { result } = renderHook(() => useLocalSources(verbs), { wrapper: ({ children }) => shell(children, '/chat') });
    const ids = result.current.settings.map((item) => item.id);
    expect(ids).toContain('setting:theme');
    for (const anchor of FINANCE_ANCHORS) expect(ids).not.toContain(`setting:${anchor}`);
  });
});

describe('the Plugins page with no pack', () => {
  it('draws the row-wide switch without order gates', () => {
    const catalog = { binding_preset: null, trading_permission: 'approve_each' } as unknown as CatalogServer;
    const { container } = render(shell(createElement(ToolAccessSwitches, {
      catalog, orderModes: ['live', 'paper', 'staged'], busy: false, onPatch: () => {},
    }), '/plugins'));
    expect(container.querySelectorAll('li')).toHaveLength(1);
  });

  it('badges no tool with its kind of order', () => {
    const tool = {
      name: 'place_order', description: '', input_schema: {}, binding: 'direct', binding_source: 'policy', approval: false,
      order: { mode: 'live' },
    } as unknown as McpToolSummary;
    const { container } = render(shell(createElement(ToolBindingControl, { tool, busy: false, onPatch: () => {} }), '/plugins'));
    expect(container.textContent).not.toMatch(/live/i);
  });

  it('draws the brokerages without the trading permission beside them', async () => {
    const { container } = render(shell(createElement(Brokerages), '/plugins?section=brokerages'));
    await act(async () => {});
    const aside = container.querySelector('.accounts-aside');
    expect(aside?.children).toHaveLength(1);
    expect(aside?.querySelector('.accounts-aside-lead')).not.toBeNull();
  });
});
