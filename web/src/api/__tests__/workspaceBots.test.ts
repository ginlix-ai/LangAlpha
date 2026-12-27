// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from 'vitest';
import {
  createWorkspaceBot, deleteWorkspaceBot, getWorkspaceBotMemory, listWorkspaceBots, moveWorkspaceBot,
  listWorkspaceBotCalls, openWorkspaceBotChat, putWorkspaceBotMemory, resetWorkspaceBot, updateWorkspaceBot, uploadWorkspaceBotPhoto,
} from '../workspaceBots';

const client = vi.hoisted(() => ({ get: vi.fn(), post: vi.fn(), patch: vi.fn(), put: vi.fn(), delete: vi.fn() }));
vi.mock('@/api/client', () => ({ api: client }));

const ONE = '/api/v1/workspace-bots/b%201';

describe('the workspace bot routes', () => {
  beforeEach(() => {
    for (const fn of Object.values(client)) fn.mockReset().mockResolvedValue({ data: { bot_id: 'b 1' } });
  });

  it('lists the bots of the viewer\'s workspaces, and reads a missing list as none and nowhere to make one', async () => {
    const mayMake = { workspace_ids: ['ws-1'] };
    client.get.mockResolvedValueOnce({ data: { bots: [{ bot_id: 'b' }], may_make: mayMake } });
    await expect(listWorkspaceBots()).resolves.toEqual({ bots: [{ bot_id: 'b' }], may_make: mayMake });
    expect(client.get).toHaveBeenLastCalledWith('/api/v1/workspace-bots', { signal: undefined });
    client.get.mockResolvedValueOnce({ data: {} });
    await expect(listWorkspaceBots()).resolves.toEqual({ bots: [], may_make: { workspace_ids: [] } });
  });

  it("lists one workspace's bots", async () => {
    client.get.mockResolvedValueOnce({ data: { bots: [], may_make: { workspace_ids: [] } } });
    await listWorkspaceBots({ workspaceId: 'ws-1' });
    expect(client.get).toHaveBeenLastCalledWith('/api/v1/workspace-bots', { signal: undefined, params: { workspace_id: 'ws-1' } });
  });

  it('makes a bot in a shared workspace', async () => {
    const body = { workspace_id: 'ws-1', name: 'Desk', handle: 'desk', description: 'Watch the book.' };
    await expect(createWorkspaceBot(body)).resolves.toEqual({ bot_id: 'b 1' });
    expect(client.post).toHaveBeenLastCalledWith('/api/v1/workspace-bots', body);
  });

  it('saves part of a bot, its model and effort with it', async () => {
    await updateWorkspaceBot('b 1', { name: 'Desk', model: null, effort: 'high' });
    expect(client.patch).toHaveBeenLastCalledWith(ONE, { name: 'Desk', model: null, effort: 'high' });
  });

  it('uploads a photo as a form with its file', async () => {
    const file = new File(['x'], 'me.png', { type: 'image/png' });
    await uploadWorkspaceBotPhoto('b 1', file);
    const [path, body] = client.post.mock.lastCall!;
    expect(path).toBe(`${ONE}/avatar`);
    expect((body as FormData).get('file')).toBeInstanceOf(File);
  });

  it("asks for the viewer's private chat with a bot", async () => {
    client.post.mockResolvedValueOnce({ data: { thread_id: 't-mine', workspace_id: 'ws-acme' } });
    await expect(openWorkspaceBotChat('b 1')).resolves.toEqual({ thread_id: 't-mine', workspace_id: 'ws-acme' });
    expect(client.post).toHaveBeenLastCalledWith(`${ONE}/chat`);
  });

  it('reads a page of the calls to a bot, from a cursor when given one', async () => {
    client.get.mockResolvedValueOnce({ data: { calls: [{ post_id: 'p1' }], next_cursor: 'c1' } });
    await expect(listWorkspaceBotCalls('b 1')).resolves.toEqual({ calls: [{ post_id: 'p1' }], next_cursor: 'c1' });
    expect(client.get).toHaveBeenLastCalledWith(`${ONE}/calls`, { signal: undefined, params: { limit: 30 } });
    client.get.mockResolvedValueOnce({ data: {} });
    await expect(listWorkspaceBotCalls('b 1', { before: 'c1', limit: 5 })).resolves.toEqual({ calls: [], next_cursor: null });
    expect(client.get).toHaveBeenLastCalledWith(`${ONE}/calls`, { signal: undefined, params: { limit: 5, before: 'c1' } });
  });

  it('moves a bot to another workspace', async () => {
    await expect(moveWorkspaceBot('b 1', 'ws-2')).resolves.toEqual({ bot_id: 'b 1' });
    expect(client.post).toHaveBeenLastCalledWith(`${ONE}/move`, { workspace_id: 'ws-2' });
  });

  it('deletes a bot and starts one over', async () => {
    await deleteWorkspaceBot('b 1');
    expect(client.delete).toHaveBeenLastCalledWith(ONE);
    await expect(resetWorkspaceBot('b 1')).resolves.toEqual({ bot_id: 'b 1' });
    expect(client.post).toHaveBeenLastCalledWith(`${ONE}/reset`);
  });

  it('reads and replaces its memory, an empty one as empty text', async () => {
    client.get.mockResolvedValueOnce({ data: { workspace_id: 'w1', content: '', modified_at: null } });
    await expect(getWorkspaceBotMemory('b 1')).resolves.toEqual({ workspace_id: 'w1', content: '', modified_at: null });
    expect(client.get).toHaveBeenLastCalledWith(`${ONE}/memory`, { signal: undefined });

    client.put.mockResolvedValueOnce({ data: { workspace_id: 'w1', content: '# Desk', modified_at: '2026-12-19T10:00:00Z' } });
    await expect(putWorkspaceBotMemory('b 1', '# Desk', 'w1', 't1')).resolves.toEqual({
      workspace_id: 'w1', content: '# Desk', modified_at: '2026-12-19T10:00:00Z',
    });
    expect(client.put).toHaveBeenLastCalledWith(`${ONE}/memory`, { content: '# Desk', workspace_id: 'w1', modified_at: 't1' });
  });
});
