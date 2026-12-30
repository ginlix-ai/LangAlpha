// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { clearBotMemory, deleteBotMemoryFile, getBotMemory, putBotMemoryFile } from '../botMemory';

const client = vi.hoisted(() => ({ get: vi.fn(), put: vi.fn(), delete: vi.fn() }));
vi.mock('@/api/client', () => ({ api: client }));

beforeEach(() => {
  for (const fn of Object.values(client)) fn.mockReset().mockResolvedValue({ data: {} });
});

describe.each([
  ["a person's bot", false, '/api/v1/bots/b%201/memory'],
  // `/memory` there is the workspace's.
  ["a workspace's bot", true, '/api/v1/workspace-bots/b%201/own-memory'],
])('the memory routes of %s', (_whose, shared, root) => {
  const owner = { botId: 'b 1', shared };

  it('read, replace one file over the version read, delete one and clear', async () => {
    await expect(getBotMemory(owner)).resolves.toEqual({ files: [], truncated: false });
    expect(client.get).toHaveBeenCalledWith(root, { signal: undefined });
    const file = { key: 'memory/a.md', content: 'x', modified_at: null };
    await putBotMemoryFile(owner, file);
    expect(client.put).toHaveBeenCalledWith(root, file);
    await deleteBotMemoryFile(owner, 'memory/a.md');
    expect(client.delete).toHaveBeenLastCalledWith(`${root}/file`, { params: { key: 'memory/a.md' } });
    await clearBotMemory(owner);
    expect(client.delete).toHaveBeenLastCalledWith(root);
  });
});
