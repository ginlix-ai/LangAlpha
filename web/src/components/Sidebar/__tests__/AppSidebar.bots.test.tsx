/**
 * The sidebar's Bots section scrolls with the workspace tree as one list:
 * it and the Workspaces header lead the tree's own scroll, so no height cap
 * on the section can clip a bot, and the Workspaces header stays on that
 * list's bottom edge while it is below the fold.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import type { ReactNode } from 'react';

const flags = vi.hoisted(() => ({ bots: true }));

vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: () => flags.bots }));
// The tree stands in as its scroller, holding what it is handed to lead with.
vi.mock('@/pages/ChatAgent/components/NavigationPanel', () => ({
  default: ({ lead }: { lead?: ReactNode }) => <div data-testid="tree-scroll">{lead}<div data-testid="tree-rows" /></div>,
}));
// The lead's own order (section, then header) is BotsSection's test.
vi.mock('@/pages/ChatAgent/components/bots/useBotsLead', () => ({
  useBotsLead: (header: ReactNode) => (flags.bots ? <><section data-testid="sidebar-bots" />{header}</> : undefined),
}));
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

function renderSidebar() {
  return render(
    <MemoryRouter>
      <AppSidebar hidden={false} width={260} onWidthChange={() => {}} peek={{ open: false } as never} panelRef={null} />
    </MemoryRouter>,
  );
}

describe('AppSidebar with bots', () => {
  beforeEach(() => { flags.bots = true; });

  it('puts the Bots section and the Workspaces header in the workspace tree\'s scroll', () => {
    renderSidebar();
    const scroll = screen.getByTestId('tree-scroll');
    const bots = within(scroll).getByTestId('sidebar-bots');
    const header = within(scroll).getByRole('button', { name: 'Workspaces' }).closest('.sidebar-section-header');
    expect(header).toHaveClass('is-sticky-foot');
    // Bots, then the header, then the tree's rows: one list in reading order.
    expect(bots.compareDocumentPosition(header!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(header!.compareDocumentPosition(screen.getByTestId('tree-rows')) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getAllByRole('button', { name: 'Workspaces' })).toHaveLength(1);
  });

  it('keeps the Workspaces header above the tree, and still, with bots off', () => {
    flags.bots = false;
    renderSidebar();
    expect(screen.queryByTestId('sidebar-bots')).toBeNull();
    const header = screen.getByRole('button', { name: 'Workspaces' }).closest('.sidebar-section-header');
    expect(screen.getByTestId('tree-scroll')).not.toContainElement(header as HTMLElement);
    expect(header).not.toHaveClass('is-sticky-foot');
  });
});
