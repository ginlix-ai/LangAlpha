import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, render, renderHook, screen, waitFor, within } from '@testing-library/react';
import { createElement } from 'react';
import { renderWithProviders } from '@/test/utils';
import { userLocalStorage } from '@/lib/userStorage';

/**
 * A build that carries no pack: the file panel offers no chart, a chart a
 * strip stored is dropped and the strip written back without it, an ask for
 * one opens nothing, and a send carries nothing for the panel's charts.
 */

vi.mock('virtual:packs/filePanel', () => ({ default: [] }));
vi.mock('virtual:packs/chat', () => ({ default: [] }));
vi.mock('virtual:packs/chatView', () => ({ default: [] }));
vi.mock('virtual:packs/chatPanels', () => ({ default: [] }));
vi.mock('virtual:packs/chatTools', () => ({ default: [] }));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { status: 'running', name: 'ws' } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));
vi.mock('@/pages/ChatAgent/components/SandboxSettingsPanel', () => ({ SandboxSettingsContent: () => null }));

import FilePanel from '@/pages/ChatAgent/components/FilePanel';
import { ActiveTabBody } from '@/pages/ChatAgent/components/filePanel/ActiveTabBody';
import { PACK_TAB_BODIES, liveViewsFor, packTabKind } from '@/pages/ChatAgent/components/filePanel/tabKinds';
import { packTabView } from '@/pages/ChatAgent/components/filePanel/tabViews';
import { panelWidthFor, panelWidthKind } from '@/pages/ChatAgent/components/filePanel/panelWidths';
import { useFileTabs, threadTabsStorageKey, type FileTab } from '@/pages/ChatAgent/components/filePanel/useFileTabs';
import { PackChatProviders } from '@/pages/ChatAgent/components/chatView/packProviders';
import { createSendContext } from '@/pages/ChatAgent/components/chatView/sendContext';
import { hostSendParts } from '@/pages/ChatAgent/components/chatView/hostSendParts';

const CHART = { kind: 'pack', packKind: 'chart', ask: { symbol: 'GOOGL', timeframe: '1day' }, seq: 1 } as const;

beforeEach(() => localStorage.clear());

describe('the file panel with no pack', () => {
  it('has only its own kinds and the browser among its live views', () => {
    expect(liveViewsFor()).toEqual([{ base: 'browser' }]);
    expect(packTabKind('chart')).toBeUndefined();
    expect(PACK_TAB_BODIES).toEqual({});
    expect(packTabView('chart')).toBeUndefined();
    expect(panelWidthKind('chart')).toBe('document');
    expect(panelWidthFor('chart', {}, 640)).toEqual(panelWidthFor('file', {}, 640));
  });

  it('drops a stored chart on read and writes the strip back without it', () => {
    const key = threadTabsStorageKey('ws', 't1');
    userLocalStorage.setItem(key, JSON.stringify({
      tabs: [{ kind: 'chart', symbol: 'NVDA', timeframe: '1day' }, { kind: 'file', path: 'a.md', preview: false }],
      active: 0,
    }));
    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    expect(result.current.tabs.map((t) => t.kind)).toEqual(['file']);

    act(() => result.current.openFile('b.md', { pin: true }));
    expect(JSON.parse(userLocalStorage.getItem(key)!)).toEqual({
      tabs: [{ kind: 'file', path: 'a.md', preview: false }, { kind: 'file', path: 'b.md', preview: false }],
      active: 1,
    });
  });

  it('opens nothing for an ask of a kind no pack registers', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    act(() => result.current.openTab('chart', { symbol: 'NVDA' }));
    expect(result.current.tabs.map((t) => t.kind)).toEqual(['empty']);
  });

  it('shows the empty tab for a pack tab it has no body for', () => {
    const body = (activeTab: FileTab) => render(createElement(ActiveTabBody, {
      activeTab,
      tabs: { updateTab: () => {}, retargetTab: () => {} } as unknown as Parameters<typeof ActiveTabBody>[0]['tabs'],
      workspaceId: 'ws', apiAdapter: null, target: null, onOpenFile: null, onOpenSubagentTask: null, transcript: null,
      onAddContext: null, onOpenPage: null, file: {} as Parameters<typeof ActiveTabBody>[0]['file'], onPageCount: () => {},
      canUpload: false, browser: null, browserComputer: null, commentUi: null, active: true,
    })).container.innerHTML;
    expect(body({ id: 'p', kind: 'pack', packKind: 'chart', spec: { symbol: 'NVDA' } })).toBe(body({ id: 'e', kind: 'empty' }));
  });

  it('offers no chart, and an ask for one leaves the strip as it was', async () => {
    const onTargetHandled = vi.fn();
    const { rerender } = renderWithProviders(createElement(FilePanel, { workspaceId: 'ws', onClose: () => {}, files: ['notes.md'] }));
    expect(screen.queryByRole('button', { name: 'Chart' })).toBeNull();

    rerender(createElement(FilePanel, { workspaceId: 'ws', onClose: () => {}, files: ['notes.md'], target: CHART, onTargetHandled }));
    await waitFor(() => expect(onTargetHandled).toHaveBeenCalledWith(1));
    expect(within(screen.getByRole('tablist')).getAllByRole('tab')).toHaveLength(1);
    expect(within(screen.getByRole('tablist')).queryByText('GOOGL')).toBeNull();
  });
});

describe('a send with no pack', () => {
  it('carries nothing beyond its own parts', () => {
    const sendContext = createSendContext();
    render(createElement(PackChatProviders, { composer: { current: null }, sendContext }, createElement('p', null, 'chat')));
    expect(screen.getByText('chat')).toBeTruthy();
    expect(sendContext.collect()).toEqual({});
    expect(hostSendParts(false, [], sendContext.collect()).options).toEqual({});
  });
});
