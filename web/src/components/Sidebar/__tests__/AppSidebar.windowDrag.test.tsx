/** index.html's fallback drag strip stands down only while the sidebar's own
 *  strip is in the page: left retired, a page with no sidebar could not be
 *  dragged; left up, it covers the app's top row. */
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';

vi.mock('@/pages/ChatAgent/components/NavigationPanel', () => ({ default: () => null }));
vi.mock('@/pages/ChatAgent/components/useNavLead', () => ({ useNavLead: () => null }));
vi.mock('@/pages/ChatAgent/components/NavDisplayOptions', () => ({ default: () => null }));
vi.mock('@/pages/ChatAgent/hooks/useNavTreeProps', () => ({ useNavTreeProps: () => ({}) }));
vi.mock('@/hooks/useWorkspaceLabel', () => ({ useWorkspaceLabel: () => () => '' }));
vi.mock('@/pages/Onboarding', () => ({ GettingStartedGate: () => null }));
vi.mock('../AccountMenu', () => ({ default: () => null }));
vi.mock('../../nav/useNavItems', () => ({ useDesktopNavItems: () => [] }));
vi.mock('../../nav/useNavActive', () => ({ useNavActive: () => () => false }));
vi.mock('../useChatRoute', () => ({ useChatRoute: () => ({ currentWorkspaceId: null, currentThreadId: null }) }));
vi.mock('../../CommandPalette/CommandPaletteProvider', () => ({
  useCommandPalette: () => null, paletteKeyShortcuts: () => '', paletteShortcut: () => '',
}));
vi.mock('../../CreateWorkspaceHost', () => ({ useOpenCreateWorkspace: () => null }));
vi.mock('@/lib/desktop', () => ({ canShowUpdates: () => false }));

import AppSidebar from '../AppSidebar';

const fallback = document.createElement('div');
fallback.id = 'window-drag';

beforeEach(() => { document.body.append(fallback); });
afterEach(() => { fallback.remove(); });

it('retires the fallback strip while it is mounted, hidden or not, and gives it back after', () => {
  const sidebar = (hidden: boolean) => (
    <MemoryRouter>
      <AppSidebar hidden={hidden} width={260} onWidthChange={() => {}} peek={{ open: false } as never} panelRef={null} />
    </MemoryRouter>
  );
  const { rerender, unmount } = render(sidebar(false));
  expect(fallback).toHaveAttribute('data-handed-over');
  rerender(sidebar(true));
  expect(fallback).toHaveAttribute('data-handed-over');
  unmount();
  expect(fallback).not.toHaveAttribute('data-handed-over');
});
