/**
 * `/shared/<code>` in the app's shell sends a link to where the person can
 * work on it, and shows only what has no such place on its own page.
 */
import React from 'react';
import { act, fireEvent, screen } from '@testing-library/react';
import { Route, Routes, useLocation } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { api, ApiError } from '@/api/client';
import type { LinkOpens } from '@/api/linkOpens';
import { renderWithProviders } from '@/test/utils';
import { useShareInApp } from '../shareInApp';
import SharedInApp from '../SharedInApp';

vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ isInitialized: true, isLoggedIn: true, userId: 'u1' }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('../SharePage', () => ({
  default: function Page() {
    return <div data-testid="share-page">{useShareInApp() ? 'in the app' : 'public'}</div>;
  },
  Loading: () => <div data-testid="loading" />,
}));

const refusal = (status: number) => new ApiError(`Request failed with status code ${status}`, 'ERR_BAD_REQUEST', { status, data: {}, statusText: '', headers: {} });
let opens: () => Promise<Partial<LinkOpens>>;
let features: () => Promise<unknown>;
const drive = (enabled: boolean) => async () => ({ features: [{ key: 'drive', enabled }] });

beforeEach(() => {
  vi.restoreAllMocks();
  opens = async () => ({ kind: 'file', place: null });
  features = drive(true);
  vi.spyOn(api, 'get').mockImplementation(async (url: string) =>
    ({ data: await (url === '/api/v1/features' ? features() : opens()), status: 200, statusText: 'OK', headers: {} }) as never);
});

function Where() {
  const { pathname, search } = useLocation();
  return <output data-testid="where">{pathname + search}</output>;
}
const open = (hash = '') => renderWithProviders(
  <Routes>
    <Route path="/shared/:shareToken" element={<SharedInApp />} />
    <Route path="*" element={<Where />} />
  </Routes>,
  { route: `/shared/codeA${hash}` },
);
const went = async () => (await screen.findByTestId('where')).textContent;

describe('SharedInApp', () => {
  it.each<[string, LinkOpens['place'], string]>([
    ['its Drive', { kind: 'drive', space: 'team-research', path: 'a/q3.md', name: 'Research' }, '/drive?space=team-research&file=a%2Fq3.md'],
    ['its workspace', { kind: 'workspace', workspace_id: 'ws1', path: 'q3.md', name: 'Earnings' }, '/chat/ws1?file=q3.md'],
    ['its thread', { kind: 'thread', thread_id: 't1' }, '/chat/t/t1'],
  ])('goes to %s for someone who reaches it there, Drive or no Drive', async (_where, place, to) => {
    features = drive(false);
    opens = async () => ({ kind: place!.kind === 'thread' ? 'thread' : 'file', place });
    open();
    expect(await went()).toBe(to);
  });

  it('keeps the section the link names', async () => {
    opens = async () => ({ kind: 'file', place: { kind: 'workspace', workspace_id: 'ws1', path: 'q3.html', name: 'Earnings' } });
    open('#costs');
    expect(await went()).toBe('/chat/ws1?file=q3.html&section=costs');
  });

  it('opens any other file in the Drive, beside the files shared with the person', async () => {
    open();
    expect(await went()).toBe('/drive?shared=1&link=codeA');
  });

  it('shows a file on its page, in the shell, to someone with no Drive, once that is known', async () => {
    let know!: () => void;
    features = () => new Promise((resolve) => { know = () => resolve({ features: [] }); });
    open();
    await vi.waitFor(() => expect(api.get).toHaveBeenCalledTimes(2));
    // The link's own answer lands, and is not enough.
    await act(() => new Promise((resolve) => { setTimeout(resolve, 20); }));
    expect(screen.getByTestId('loading')).toBeInTheDocument();
    know();
    expect(await screen.findByTestId('share-page')).toHaveTextContent('in the app');
  });

  it.each(['thread', 'app'] as const)('shows a %s on its page, which the Drive has no view of', async (kind) => {
    opens = async () => ({ kind, place: null });
    open();
    expect(await screen.findByTestId('share-page')).toBeInTheDocument();
  });

  it('says a link that does not open for the person is not available', async () => {
    opens = async () => { throw refusal(404); };
    open();
    expect(await screen.findByText("You don't have access, or this link is unavailable")).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull();
  });

  it('asks again after any other failure', async () => {
    opens = async () => { throw refusal(403); };
    open();
    const retry = await screen.findByRole('button', { name: 'Retry' });
    opens = async () => ({ kind: 'file', place: null });
    fireEvent.click(retry);
    expect(await went()).toBe('/drive?shared=1&link=codeA');
  });
});
