/** A file shared by link in a chat's panel, once the person reaches it outside the Drive: the chat stays. */
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { beforeEach, expect, it, vi } from 'vitest';
import { api } from '@/api/client';
import type { LinkOpens, LinkPlace } from '@/api/linkOpens';
import { getSharedMetadata } from '@/pages/SharedChat/api';
import { renderWithProviders } from '@/test/utils';
import { SharedFilePane } from '../components/SharedFilePane';
import { DriveContext, type DriveContextValue } from '../driveContext';
import { askStub, personalHere } from './spaceFixture';

vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ isInitialized: true, isLoggedIn: true, userId: 'u1' }) }));
vi.mock('@/pages/SharedChat/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/SharedChat/api')>()),
  getSharedMetadata: vi.fn(),
}));

const openRoute = vi.fn();
const answer = (data: unknown) => ({ data, status: 200, statusText: 'OK', headers: {} });
const opened = (place: LinkPlace, metadata: object = { kind: 'workspace', name: 'q3.md', workspace: { id: 'ws1', path: 'q3.md' } }) => {
  const link: LinkOpens = { kind: 'file', name: 'q3.md', audience: 'team', audience_name: 'Research', shared_by: 'Mei', place };
  vi.spyOn(api, 'get').mockImplementation(async (url: string) => answer(url.endsWith('/opens') ? link : { files: [], more: false, features: [] }) as never);
  vi.mocked(getSharedMetadata).mockResolvedValue(metadata as never);
  const ctx = { here: personalHere(), openRoute, back: vi.fn(), host: 'panel', ask: askStub() } as unknown as DriveContextValue;
  renderWithProviders(<DriveContext value={ctx}><SharedFilePane code="chip" mobile={false} /></DriveContext>);
};
beforeEach(() => { vi.restoreAllMocks(); openRoute.mockClear(); });

it('offers the way to its workspace, and goes there only when asked', async () => {
  opened({ kind: 'workspace', workspace_id: 'ws1', path: 'q3.md', name: 'Earnings' });
  const open = await screen.findByRole('button', { name: 'Open' });
  expect(openRoute).not.toHaveBeenCalled();
  fireEvent.click(open);
  expect(openRoute).toHaveBeenCalledWith('/chat/ws1?file=q3.md');
});

it('offers it to a member too, over the published version they could also read', async () => {
  opened({ kind: 'workspace', workspace_id: 'ws1', path: 'q3.md', name: 'Earnings' }, { kind: 'file', access: 'public', name: 'q3.md', path: 'q3.md', seq: 1 });
  expect(await screen.findByRole('button', { name: 'Open' })).toBeInTheDocument();
  expect(screen.queryByRole('button', { name: 'Save a copy' })).toBeNull();
});

it('goes on by itself to a Drive, which the panel shows', async () => {
  opened({ kind: 'drive', space: 'team-research', path: 'q3.md', name: 'Research' });
  await waitFor(() => expect(openRoute).toHaveBeenCalledWith('/drive?space=team-research&file=q3.md', { replace: true }));
});
