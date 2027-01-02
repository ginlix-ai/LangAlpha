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
  grant: vi.fn(),
}));

vi.mock('@/lib/appBridge/useAppScopes', () => ({
  useAppScopes: () => ({ granted: mocks.granted, grant: mocks.grant, revoke: mocks.revoke }),
}));

// Two of Draw's reads the user allowed, and a tool of Notes that may do more.
const tool = (server: string, name: string, access: 'read' | 'ask' | 'paid', label: string) =>
  [`mcp:${server}/${name}`, { server, tool: name, name, access, connector: `c-${server}`, label, reason: null, code: null }] as const;
vi.mock('@/lib/appBridge/pageTools', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/appBridge/pageTools')>()),
  useToolVerdicts: (_: string, asked: string[]) => new Map(
    [tool('draw', 'list', 'read', 'Draw'), tool('draw', 'get', 'read', 'Draw'), tool('notes', 'search', 'ask', 'Notes'), tool('feed', 'run', 'paid', 'Feed'), tool('feed', 'more', 'paid', 'Feed')]
      .filter(([scope]) => asked.includes(scope)),
  ),
  usePageSpend: () => 24.5,
}));

beforeEach(() => {
  mocks.granted = new Set(['portfolio', 'threads']);
  mocks.revoke = vi.fn(() => new Promise<boolean>((resolve) => { mocks.settle = resolve; }));
});

/** What the last switch turned off left of the grants held. */
const left = () => [...mocks.granted].filter((g) => !(mocks.revoke.mock.lastCall![0] as (grant: string) => boolean)(g));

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
    expect(left()).toEqual([]);
    await act(async () => mocks.settle(true));
    expect(screen.getByRole('switch', { name: 'search in Notes (may change things there)' })).toBeInTheDocument();
  });

  it.each([['1000', 1], ['200', 0]])('shows what paid data cost beside its limit, and loads the frame again once it is raised (%s)', async (to, loads) => {
    mocks.granted = new Set(['mcp:feed/run@c-feed$', 'paid:500']);
    mocks.grant = vi.fn(async () => true);
    const { onRevoked, onDone } = open(vi.fn(), vi.fn(), ['mcp:feed/run']);
    expect(screen.getByText('24.5 credits used in the last 24 hours')).toBeInTheDocument();
    await act(async () => { fireEvent.change(screen.getByRole('combobox', { name: 'Daily limit' }), { target: { value: to } }); });
    expect(mocks.grant).toHaveBeenCalledWith([`paid:${to}`]);
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    expect(onDone).toHaveBeenCalledTimes(loads);
    expect(onRevoked).not.toHaveBeenCalled();
  });

  it('loads the frame again when a raised limit is saved after the panel closed', async () => {
    mocks.granted = new Set(['mcp:feed/run@c-feed$', 'paid:200']);
    let saved = (_: boolean) => {};
    mocks.grant = vi.fn(() => new Promise<boolean>((resolve) => { saved = resolve; }));
    const { onDone } = open(vi.fn(), vi.fn(), ['mcp:feed/run']);
    fireEvent.change(screen.getByRole('combobox', { name: 'Daily limit' }), { target: { value: '1000' } });
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    expect(onDone).not.toHaveBeenCalled();
    await act(async () => saved(true));
    expect(onDone).toHaveBeenCalledTimes(1);
  });

  it('shows paid data on while any of it is, and turns all of it off', async () => {
    // The page came to name another paid tool after this one was allowed.
    mocks.granted = new Set(['mcp:feed/run@c-feed$', 'mcp:draw/list@c-draw', 'paid:500']);
    open(vi.fn(), vi.fn(), ['mcp:feed/more']);
    const paid = screen.getByRole('switch', { name: 'Paid data from Feed' });
    expect(paid).toHaveAttribute('aria-checked', 'true');
    fireEvent.click(paid);
    expect(left()).toEqual(['mcp:draw/list@c-draw']);
  });

  it("takes back a connector's reads the page no longer names, and no other's", () => {
    mocks.granted = new Set(['mcp:draw/list@c-draw', 'mcp:draw/old@c-draw', 'mcp:draw/save@c-draw!', 'mcp:notes/find@c-notes']);
    open(vi.fn(), vi.fn(), ['mcp:draw/list']);
    fireEvent.click(screen.getByRole('switch', { name: 'Draw data' }));
    expect(left()).toEqual(['mcp:draw/save@c-draw!', 'mcp:notes/find@c-notes']);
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

  it('reloads the frame once when several changes are saved after the panel closed', async () => {
    const saves: ((saved: boolean) => void)[] = [];
    mocks.revoke = vi.fn(() => new Promise<boolean>((resolve) => { saves.push(resolve); }));
    mocks.granted = new Set(['portfolio', 'threads']);
    const { onDone } = open();
    for (const name of ['Portfolio', /chats|threads/i]) fireEvent.click(screen.getByRole('switch', { name }));
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    await act(async () => saves[0]!(true));
    expect(onDone).not.toHaveBeenCalled();
    await act(async () => saves[1]!(false));
    expect(onDone).toHaveBeenCalledTimes(1);
  });

  it('reloads the frame for a limit picked over a higher one that was then not saved', async () => {
    const saves: ((saved: boolean) => void)[] = [];
    mocks.grant = vi.fn(() => new Promise<boolean>((resolve) => { saves.push(resolve); }));
    mocks.granted = new Set(['mcp:feed/run@c-feed$', 'paid:200']);
    const { onDone } = open(vi.fn(), vi.fn(), ['mcp:feed/run']);
    const pick = (value: string) => fireEvent.change(screen.getByRole('combobox', { name: 'Daily limit' }), { target: { value } });
    mocks.granted = new Set(['mcp:feed/run@c-feed$', 'paid:1000']); // shown before it is saved
    pick('1000');
    await act(async () => {});
    fireEvent.keyDown(document.activeElement ?? document.body, { key: 'Escape' });
    fireEvent.click(screen.getByRole('button', { name: 'Data access' }));
    pick('500');
    await act(async () => { saves[0]!(false); saves[1]!(true); });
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
