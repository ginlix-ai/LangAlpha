import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { DesktopSettingsPatch, DesktopSettingsView, TrayItemText } from '@/lib/desktop';

/**
 * A build that carries no pack: the menu bar panel draws the agent section
 * alone from stored settings that name the market's sections too, the page
 * sets no lines beside the icon, its open button goes to the opening page,
 * and the Desktop settings panel offers its own rows and writes the sections
 * it does not offer back where they were.
 */

vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
vi.mock('virtual:packs/menubar', () => ({ default: [] }));
vi.mock('virtual:packs/desktopSettings', () => ({ default: [] }));
vi.mock('virtual:packs/settings', () => ({ default: [] }));
vi.mock('virtual:packs/settingsMeta', () => ({ default: [] }));

const h = vi.hoisted(() => ({
  view: null as DesktopSettingsView | null,
  patches: [] as DesktopSettingsPatch[],
  tray: [] as TrayItemText[][],
  opened: [] as string[],
}));

vi.mock('@/lib/desktop', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/desktop')>()),
  canDesktopSettings: () => true,
  canSetTrayItems: () => true,
  getDesktopSettings: async () => h.view,
  setDesktopSettings: async (patch: DesktopSettingsPatch) => {
    h.patches.push(patch);
    const next: Record<string, unknown> = { ...h.view };
    for (const [key, value] of Object.entries(patch)) next[key] = { ...(next[key] as object), ...(value as object) };
    h.view = next as unknown as DesktopSettingsView;
    return h.view;
  },
  onDesktopSettings: () => () => {},
  setTrayItems: (items: TrayItemText[]) => h.tray.push(items),
  onTrayRefresh: () => () => {},
  openInMain: (path: string) => h.opened.push(path),
}));
vi.mock('@/contexts/AuthContext', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/contexts/AuthContext')>()),
  useAuth: () => ({ isLoggedIn: true, userId: 'u1' }),
}));
vi.mock('@/lib/threadLifecycle/ThreadLifecycleFeed', () => ({ ThreadLifecycleFeed: () => null }));
vi.mock('@/lib/desktopNotifications/DesktopNotifier', () => ({ DesktopNotifier: () => null }));
vi.mock('@/pages/ChatAgent/utils/threadQueries', async (importOriginal) => {
  const { queryOptions } = await import('@tanstack/react-query');
  return {
    ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/threadQueries')>()),
    recentThreadsQuery: (limit: number) => queryOptions({ queryKey: ['threads', 'recent', limit], queryFn: async () => ({ threads: [] }) }),
  };
});

import MenubarPage from '@/pages/DesktopMenubar/MenubarPage';
import { DesktopPanel } from '@/pages/Settings/panels/DesktopPanel';
import { DEFAULT_PANEL } from '@/lib/desktopSettings';

const SECTIONS = [
  { id: 'market', visible: true },
  { id: 'agent', visible: true },
  { id: 'portfolio', visible: false },
  { id: 'watchlist', visible: true },
] as const;

function view(): DesktopSettingsView {
  return {
    notifications: { turn: true, needs_input: true, wakeup: true, automation: true, started: true },
    menubar: {
      enabled: true,
      items: [{ kind: 'portfolio' }, { symbol: 'NVDA', kind: 'stock' }],
      style: 'rotate',
      rotateSeconds: 4,
      show: 'change',
      extendedHours: true,
      logo: true,
    },
    panel: {
      sections: SECTIONS.map((s) => ({ ...s })),
      tiles: [{ symbol: 'GSPC', kind: 'index' }],
      watchlistId: 'w2',
      watchlistRows: 5,
    },
    badge: 'count',
    openAtLogin: false,
    shortcut: '',
    keepRunningInTray: true,
    support: {
      menubarPanel: true,
      trayTitle: true,
      trayLogo: true,
      badge: ['count', 'dot', 'off'],
      openAtLogin: true,
      shortcut: true,
      keepRunningInTray: true,
      notificationActions: true,
    },
  };
}

beforeEach(() => {
  h.view = view();
  h.patches = [];
  h.tray = [];
  h.opened = [];
});

describe('the menu bar page with no pack', () => {
  it('draws the agent section alone, sets no lines beside the icon, and opens the opening page', async () => {
    const { container, unmount } = renderWithProviders(<MenubarPage />, { route: '/desktop/menubar' });
    expect(await screen.findByText('Nothing running or waiting for you.')).toBeInTheDocument();
    expect([...container.querySelectorAll('.mb-panel > section')].map((s) => s.getAttribute('aria-label'))).toEqual(['Agent']);
    expect(container.querySelector('.mb-live')).toBeNull();
    expect(h.tray).toEqual([]);

    fireEvent.click(screen.getByRole('button', { name: 'Open LangAlpha' }));
    fireEvent.click(screen.getByRole('button', { name: 'Desktop app settings' }));
    expect(h.opened).toEqual(['/chat', '/settings?tab=desktop']);

    unmount();
    expect(h.tray).toEqual([[]]);
  });

  it('stands on defaults with no tiles where there is no shell to ask', () => {
    expect(DEFAULT_PANEL.tiles).toEqual([]);
    expect(DEFAULT_PANEL.sections.map((s) => s.id)).toEqual(['market', 'portfolio', 'watchlist', 'agent']);
  });
});

describe('the Desktop settings panel with no pack', () => {
  it('draws its own rows and none of the market’s', async () => {
    renderWithProviders(<DesktopPanel />, { route: '/settings?tab=desktop' });
    expect(await screen.findByText('Show icon in the menu bar')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Rotate' })).toBeInTheDocument();
    expect(screen.getByText('Sections')).toBeInTheDocument();
    expect(screen.queryByText('In the menu bar')).not.toBeInTheDocument();
    expect(screen.queryByText('Extended hours')).not.toBeInTheDocument();
    expect(screen.queryByLabelText('Which watchlist')).not.toBeInTheDocument();
    expect(screen.getAllByRole('checkbox').map((box) => box.getAttribute('aria-label') ?? box.closest('label')?.textContent)).toEqual(['Agent']);
  });

  it('writes the sections it does not offer back where they were', async () => {
    renderWithProviders(<DesktopPanel />, { route: '/settings?tab=desktop' });
    fireEvent.click(await screen.findByRole('checkbox', { name: 'Agent' }));
    await waitFor(() => expect(h.patches).toHaveLength(1));
    expect(h.patches[0]).toEqual({
      panel: {
        sections: [
          { id: 'market', visible: true },
          { id: 'agent', visible: false },
          { id: 'portfolio', visible: false },
          { id: 'watchlist', visible: true },
        ],
      },
    });
  });

  it('opens a search for the sections on the icon switch while the icon is off', async () => {
    h.view = { ...view(), menubar: { ...view().menubar, enabled: false } };
    renderWithProviders(<DesktopPanel />, { route: '/settings?tab=desktop#panel-sections' });
    const icon = (await screen.findByText('Show icon in the menu bar')).closest('.settings-row');
    expect(icon).toHaveAttribute('id', 'panel-sections');
  });
});
