import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, within } from '@testing-library/react';
import type { Bot, BotSeat } from '@/types/bots';
import type { SharedWorkspaceEntry } from '@/types/sharedWorkspaces';

const place = vi.hoisted(() => vi.fn());
const shared = vi.hoisted(() => ({ entries: [] as SharedWorkspaceEntry[] }));
vi.mock('@/hooks/useBotSeats', () => ({
  useBotsInSharedAccess: () => ({ read: true, act: true }),
  usePlaceBot: () => ({ isPending: false, mutateAsync: place }),
}));
vi.mock('@/hooks/useSharedWorkspaces', () => ({
  useSharedWorkspaces: () => ({ data: { workspaces: shared.entries, can_create: false } }),
}));
// Inline dropdown: jsdom does not drive Radix portals.
vi.mock('@/components/ui/dropdown-menu', () => ({
  DropdownMenu: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuTrigger: ({ children }: { children: React.ReactNode }) => <>{children}</>,
  DropdownMenuContent: ({ children }: { children: React.ReactNode }) => <div role="menu">{children}</div>,
  DropdownMenuItem: ({ children, onSelect }: { children: React.ReactNode; onSelect?: () => void }) => (
    <button type="button" role="menuitem" onClick={() => onSelect?.()}>{children}</button>
  ),
}));

import { BotSeatsRow } from '../BotSeatsRow';

const whole = (id: string, name: string): BotSeat => ({ workspace_id: id, workspace_name: name, added_at: '', place: 'workspace', chats: [] });
const inChats = (id: string, name: string, n: number): BotSeat => ({
  workspace_id: id, workspace_name: name, added_at: '', place: 'chats',
  chats: Array.from({ length: n }, (_, i) => ({ thread_id: `t${i}`, title: null, added_at: '' })),
});
const entry = (id: string, name: string, member_bots: boolean) => ({ workspace: { workspace_id: id, name }, shared: { member_bots } }) as SharedWorkspaceEntry;
const bot = (seats: BotSeat[]) => ({ bot_id: 'ada', name: 'Ada', handle: 'ada', seats }) as Bot;

describe('BotSeatsRow', () => {
  beforeEach(() => {
    place.mockReset().mockResolvedValue(null);
    shared.entries = [entry('w1', 'Semis', true), entry('w2', 'Macro', true), entry('w3', 'Rates', true), entry('w4', 'Credit', false)];
  });

  it('says when a bot is in single group chats rather than the whole workspace', () => {
    render(<BotSeatsRow bot={bot([whole('w1', 'Semis'), inChats('w2', 'Macro', 2), inChats('w5', 'FX', 1)])} />);
    const rows = within(screen.getByTestId('bot-seats')).getAllByRole('listitem');
    expect(rows.map((r) => r.textContent)).toEqual(['Semis', 'MacroIn 2 group chats', 'FXIn 1 group chat']);
  });

  it('takes it out of the whole workspace, chats included', () => {
    render(<BotSeatsRow bot={bot([inChats('w2', 'Macro', 2)])} />);
    fireEvent.click(screen.getByRole('button', { name: 'Remove from Macro' }));
    expect(place).toHaveBeenCalledWith({ botId: 'ada', workspaceId: 'w2', place: 'out' });
  });

  it('offers the whole of a workspace that allows bots and does not hold it yet', () => {
    render(<BotSeatsRow bot={bot([whole('w1', 'Semis'), inChats('w2', 'Macro', 1)])} />);
    const items = within(screen.getByRole('menu')).getAllByRole('menuitem');
    expect(items.map((i) => i.textContent)).toEqual(['Rates']);
    fireEvent.click(items[0]);
    expect(place).toHaveBeenCalledWith({ botId: 'ada', workspaceId: 'w3', place: 'workspace' });
  });

  it('says so when no shared workspace lets members bring bots', () => {
    shared.entries = [entry('w4', 'Credit', false)];
    render(<BotSeatsRow bot={bot([])} />);
    expect(screen.getByRole('button', { name: /No shared workspace lets members bring bots yet/ })).toBeDisabled();
    expect(screen.queryAllByRole('menuitem')).toEqual([]);
  });

  it('says so when the person is in no shared workspace', () => {
    shared.entries = [];
    render(<BotSeatsRow bot={bot([])} />);
    expect(screen.getByRole('button', { name: /No shared workspaces yet/ })).toBeDisabled();
  });
});
