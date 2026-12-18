// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { listSeatedBots, seatBot, unseatBot } from '../bots';

const client = vi.hoisted(() => ({ get: vi.fn(), put: vi.fn(), delete: vi.fn() }));
vi.mock('@/api/client', () => ({ api: client }));

const SEATS = '/api/v1/bots/b%201/seats/w%2F1';

describe('the seat routes', () => {
  beforeEach(() => {
    client.get.mockReset();
    client.put.mockReset().mockResolvedValue({ data: { bot_id: 'b 1' } });
    client.delete.mockReset().mockResolvedValue({ data: null });
  });

  it('puts a bot in the whole workspace, or in one chat by its thread', async () => {
    await expect(seatBot('b 1', 'w/1')).resolves.toEqual({ bot_id: 'b 1' });
    expect(client.put).toHaveBeenLastCalledWith(SEATS, undefined, undefined);
    await seatBot('b 1', 'w/1', 't1');
    expect(client.put).toHaveBeenLastCalledWith(SEATS, undefined, { params: { thread_id: 't1' } });
  });

  it('takes it out of the workspace, or out of one chat', async () => {
    await unseatBot('b 1', 'w/1');
    expect(client.delete).toHaveBeenLastCalledWith(SEATS, undefined);
    await unseatBot('b 1', 'w/1', 't1');
    expect(client.delete).toHaveBeenLastCalledWith(SEATS, { params: { thread_id: 't1' } });
  });

  it("lists a workspace's bots, or a chat's, with whether members may bring them", async () => {
    client.get.mockResolvedValue({ data: { member_bots: true, bots: [{ bot_id: 'b' }] } });
    await expect(listSeatedBots('w')).resolves.toEqual({ member_bots: true, bots: [{ bot_id: 'b' }] });
    expect(client.get).toHaveBeenLastCalledWith('/api/v1/shared-workspaces/w/bots', { signal: undefined });
    await listSeatedBots('w', { threadId: 't1' });
    expect(client.get).toHaveBeenLastCalledWith('/api/v1/shared-workspaces/w/bots', { signal: undefined, params: { thread_id: 't1' } });
  });

  it('reads a switched-off answer as no bots', async () => {
    client.get.mockResolvedValue({ data: { member_bots: false } });
    await expect(listSeatedBots('w')).resolves.toEqual({ member_bots: false, bots: [] });
  });
});
