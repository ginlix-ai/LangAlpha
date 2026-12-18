// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { botPlace, seatableWorkspaces, seatIn, seatsWithout } from '../botSeats';
import type { BotSeat } from '@/types/bots';
import type { SharedWorkspaceEntry } from '@/types/sharedWorkspaces';

const whole = (workspace_id: string): BotSeat => ({ workspace_id, workspace_name: workspace_id, added_at: '', place: 'workspace', chats: [] });
const chats = (workspace_id: string, ...threads: string[]): BotSeat => ({
  workspace_id, workspace_name: workspace_id, added_at: '', place: 'chats',
  chats: threads.map((thread_id) => ({ thread_id, title: null, added_at: '' })),
});
const entry = (id: string, member_bots: boolean) => ({ workspace: { workspace_id: id, name: id }, shared: { member_bots } }) as SharedWorkspaceEntry;

describe('where one of my bots is', () => {
  const bot = { seats: [whole('w1'), chats('w2', 't1', 't2')] };

  it('reads a whole-workspace seat the same from the workspace or any chat in it', () => {
    expect(botPlace(bot, 'w1')).toBe('workspace');
    expect(botPlace(bot, 'w1', 't9')).toBe('workspace');
  });

  it('tells this chat from the others', () => {
    expect(botPlace(bot, 'w2', 't1')).toBe('this_chat');
    expect(botPlace(bot, 'w2', 't9')).toBe('other_chats');
    expect(botPlace(bot, 'w2')).toBe('other_chats');
  });

  it('is out of a workspace it has no seat in, and with no seats at all', () => {
    expect(botPlace(bot, 'w3', 't1')).toBe('out');
    expect(botPlace({}, 'w1')).toBe('out');
    expect(seatIn(bot, 'w3')).toBeNull();
    expect(seatIn(bot, 'w2')?.chats).toHaveLength(2);
  });
});

describe('a removal applied to the cached seats', () => {
  const seats = [whole('w1'), chats('w2', 't1', 't2'), chats('w3', 't3')];

  it('takes the bot out of the workspace and all its chats', () => {
    expect(seatsWithout(seats, 'w2').map((s) => s.workspace_id)).toEqual(['w1', 'w3']);
  });

  it('takes it out of one chat, ending the seat with its last chat', () => {
    expect(seatsWithout(seats, 'w2', 't1')[1].chats.map((c) => c.thread_id)).toEqual(['t2']);
    expect(seatsWithout(seats, 'w3', 't3').map((s) => s.workspace_id)).toEqual(['w1', 'w2']);
  });

  it('leaves a whole-workspace seat alone when one chat is named', () => {
    expect(seatsWithout(seats, 'w1', 't1')).toEqual(seats);
  });
});

describe('the workspace picker in a bot\'s settings', () => {
  it('offers only workspaces that let members bring bots and do not hold it yet', () => {
    const entries = [entry('w1', true), entry('w2', true), entry('w3', false), entry('w4', true)];
    const bot = { seats: [whole('w1'), chats('w2', 't1')] };
    expect(seatableWorkspaces(entries, bot).map((e) => e.workspace.workspace_id)).toEqual(['w4']);
    expect(seatableWorkspaces(undefined, bot)).toEqual([]);
  });
});
