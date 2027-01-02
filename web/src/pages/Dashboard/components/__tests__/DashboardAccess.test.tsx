/**
 * Taking a grant back answers at once on the switch, and the frame loads
 * again once the popover closes, not under the pointer.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { DashboardAccess } from '../DashboardAccess';

const mocks = vi.hoisted(() => ({
  granted: new Set<string>(),
  settle: (() => {}) as (saved: boolean) => void,
  revoke: vi.fn(),
}));

vi.mock('@/lib/appBridge/useAppScopes', () => ({
  useAppScopes: () => ({ granted: mocks.granted, grant: vi.fn(), revoke: mocks.revoke }),
}));

// Two of Draw's reads the user allowed, and a tool of Notes that may do more.
const tool = (server: string, name: string, access: 'read' | 'ask', label: string) =>
  [`mcp:${server}/${name}`, { server, tool: name, access, connector: `c-${server}`, label, reason: null, code: null }] as const;
vi.mock('@/lib/appBridge/pageTools', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/appBridge/pageTools')>()),
  useToolVerdicts: (_: string, asked: string[]) => new Map(
    [tool('draw', 'list', 'read', 'Draw'), tool('draw', 'get', 'read', 'Draw'), tool('notes', 'search', 'ask', 'Notes')]
      .filter(([scope]) => asked.includes(scope)),
  ),
}));

beforeEach(() => {
  mocks.granted = new Set(['portfolio', 'threads']);
  mocks.revoke = vi.fn(() => new Promise<boolean>((resolve) => { mocks.settle = resolve; }));
});

function open(onRevoked = vi.fn(), onDone = vi.fn(), asked = ['quotes', 'portfolio', 'threads']) {
  renderWithProviders(
    <DashboardAccess grantKey="pg1" workspaceId="ws" asked={asked} onRevoked={onRevoked} onDone={onDone} />,
  );
  fireEvent.click(screen.getByRole('button', { name: 'Data access' }));
  return { onRevoked, onDone };
}

describe('DashboardAccess', () => {
  it('lists only what needs leave', () => {
    open();
    expect(screen.getAllByRole('switch')).toHaveLength(2);
  });

  it("has one switch for a connector's reads and one for each tool that may do more", async () => {
    mocks.granted = new Set(['mcp:draw/list@c-draw', 'mcp:draw/get@c-draw']);
    open(vi.fn(), vi.fn(), ['mcp:draw/list', 'mcp:draw/get', 'mcp:notes/search']);
    expect(screen.getAllByRole('switch').map((s) => s.getAttribute('aria-checked'))).toEqual(['true', 'false']);
    fireEvent.click(screen.getByRole('switch', { name: 'Draw data' }));
    expect(mocks.revoke).toHaveBeenCalledWith(['mcp:draw/list@c-draw', 'mcp:draw/get@c-draw']);
    await act(async () => mocks.settle(true));
    expect(screen.getByRole('switch', { name: 'search in Notes (may change things there)' })).toBeInTheDocument();
  });

  it('turns the switch at once and reloads the frame only when closed', async () => {
    const { onRevoked, onDone } = open();
    const portfolio = screen.getByRole('switch', { name: 'Portfolio' });
    fireEvent.click(portfolio);
    expect(portfolio).toHaveAttribute('aria-checked', 'false');
    // A second press while it saves is not a second change.
    fireEvent.click(portfolio);
    expect(mocks.revoke).toHaveBeenCalledTimes(1);
    await act(async () => mocks.settle(true));
    expect(onRevoked).toHaveBeenCalledTimes(1);
    expect(onDone).not.toHaveBeenCalled();
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    expect(onDone).toHaveBeenCalledTimes(1);
  });

  it('puts the switch back when the change was not saved', async () => {
    const { onRevoked, onDone } = open();
    const portfolio = screen.getByRole('switch', { name: 'Portfolio' });
    fireEvent.click(portfolio);
    await act(async () => mocks.settle(false));
    expect(portfolio).toHaveAttribute('aria-checked', 'true');
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    expect(onRevoked).not.toHaveBeenCalled();
    expect(onDone).not.toHaveBeenCalled();
  });
});
