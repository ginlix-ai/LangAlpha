import { expect, it, vi } from 'vitest';
import { workspacePeople } from '../sharedWorkspaces';

const get = vi.hoisted(() => vi.fn());
vi.mock('@/api/client', () => ({ api: { get } }));

it('surfaces a directory outage only if every fallback roster failed', async () => {
  const unavailable = { status: 503 };
  get.mockRejectedValueOnce({ status: 403 }).mockRejectedValueOnce(unavailable).mockRejectedValueOnce(unavailable);
  await expect(workspacePeople(['a', 'b'])).rejects.toBe(unavailable);

  const roster = [{ user_id: '1', name: 'Maya', email: 'maya@example.org' }];
  get.mockRejectedValueOnce({ status: 403 }).mockRejectedValueOnce(unavailable).mockResolvedValueOnce({ data: { roster } });
  await expect(workspacePeople(['a', 'b'])).resolves.toEqual(roster);
});
