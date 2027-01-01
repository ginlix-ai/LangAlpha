import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { httpCatalogServer } from '@/test/factories';
import { renderHookWithProviders, renderWithProviders } from '@/test/utils';
import { getHomeWorkspace } from '@/pages/ChatAgent/utils/api/workspaces';

// Inline dropdown, as in BulkScopeMenu.test: jsdom does not drive Radix portals.
vi.mock('@/components/ui/dropdown-menu', () => ({
  DropdownMenu: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuTrigger: ({ children }: { children: React.ReactNode }) => <>{children}</>,
  DropdownMenuContent: ({ children }: { children: React.ReactNode }) => (
    <div role="menu">{children}</div>
  ),
  DropdownMenuItem: ({
    children,
    onSelect,
  }: {
    children: React.ReactNode;
    onSelect?: (e?: { preventDefault: () => void }) => void;
  }) => (
    <button role="menuitem" onClick={() => onSelect?.({ preventDefault: () => {} })}>
      {children}
    </button>
  ),
  DropdownMenuCheckboxItem: ({
    children,
    checked,
    onSelect,
  }: {
    children: React.ReactNode;
    checked?: boolean;
    onSelect?: (e?: { preventDefault: () => void }) => void;
  }) => (
    <button
      role="menuitemcheckbox"
      aria-checked={checked}
      onClick={() => onSelect?.({ preventDefault: () => {} })}
    >
      {children}
    </button>
  ),
  DropdownMenuLabel: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuSeparator: () => <hr />,
  DropdownMenuSub: ({ children }: { children: React.ReactNode }) => (
    <div data-testid="submenu">{children}</div>
  ),
  DropdownMenuSubTrigger: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuSubContent: ({ children }: { children: React.ReactNode }) => (
    <div>{children}</div>
  ),
}));

vi.mock('@/hooks/useWorkspaces', () => ({
  useWorkspaces: () => ({ data: { workspaces: [{ workspace_id: 'ws-1', name: 'Research' }] } }),
}));
vi.mock('@/hooks/useAllWorkspaces', () => ({
  useAllWorkspaces: () => ({ data: { workspaces: [{ workspace_id: 'ws-1', name: 'Research' }] } }),
}));
vi.mock('@/pages/ChatAgent/utils/api/workspaces', () => ({
  getHomeWorkspace: vi.fn().mockResolvedValue({ workspace_id: 'home-1' }),
}));

import { BulkScopeMenu } from '../components/BulkScopeMenu';
import { DetailPageProvider } from '../components/DetailPage';
import { ServerDetail } from '../components/ServerDetail';
import { useHomeOption, useWorkspaceOptions } from '../hooks/useWorkspaceOptions';

describe('useHomeOption', () => {
  it('names the row Home, since All workspaces already means every workspace in a scope', async () => {
    const { result } = renderHookWithProviders(() => useHomeOption());
    await waitFor(() => expect(result.current).toEqual({ id: 'home-1', name: 'Home' }));
  });
});

describe('the bulk scope menu', () => {
  it('keeps Home out of the bulk move-to-workspace destinations', async () => {
    function Harness() {
      const { workspaces: wsOptions } = useWorkspaceOptions();
      const home = useHomeOption();
      return (
        <>
          <span data-testid="home-resolved">{home?.id ?? 'none'}</span>
          <BulkScopeMenu
            workspaces={wsOptions}
            everywhereCount={2}
            onEverywhere={vi.fn()}
            onlyInCount={2}
            onOnlyIn={vi.fn()}
            move={{ count: 2, onMoveTo: vi.fn() }}
          />
        </>
      );
    }
    renderWithProviders(<Harness />);
    // The move list is only meaningful once Home has actually resolved:
    // an unresolved query would pass this test for the wrong reason.
    await screen.findByText('home-1');

    const moveSub = screen
      .getAllByTestId('submenu')
      .find((el) => el.textContent?.includes('Move into one workspace'));
    expect(moveSub).toBeDefined();
    expect(within(moveSub as HTMLElement).getByText('Research')).toBeInTheDocument();
    expect(within(moveSub as HTMLElement).queryByText('Home')).not.toBeInTheDocument();
    // Nor anywhere else in the bulk menu: the "Only in" checklist writes a
    // deny the selected rows' own checklists may not show.
    expect(screen.queryByText('Home')).not.toBeInTheDocument();
  });
});

describe("a connector page's workspace choice", () => {
  it('waits for Home, which a save would otherwise leave on unasked', async () => {
    let answer!: () => void;
    vi.mocked(getHomeWorkspace).mockImplementationOnce(
      () => new Promise((resolve) => { answer = () => resolve({ workspace_id: 'home-1' } as never); }),
    );
    renderWithProviders(
      <DetailPageProvider value={{ section: 'Connectors' }}>
        <ServerDetail data={{ origin: 'user', server: httpCatalogServer({ name: 'notes' }) }} onClose={() => {}} />
      </DetailPageProvider>,
    );
    await waitFor(() => expect(answer).toBeDefined());
    // The box holds its place, and nothing in it can be pressed yet.
    expect(screen.getByRole('radio', { name: /All workspaces/ })).toBeDisabled();
    expect(screen.getByTestId('reach-summary')).toBeEmptyDOMElement();
    answer();
    await waitFor(() => expect(screen.getByRole('radio', { name: /All workspaces/ })).toBeEnabled());
  });
});
