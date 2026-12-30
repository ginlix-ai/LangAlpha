/** "Save a copy" over a shared file's page: offered in the app, to whoever only views it. */
import { screen } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import type { SharedPublicFileMetadata } from '../api';
import { ShareInAppContext } from '../shareInApp';
import SharedPageView from '../SharedPageView';

vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('../SharedVersion', () => ({ SharedVersion: () => <p>content</p> }));

const metadata = {
  kind: 'file', access: 'public', audience: 'public', artifact_id: 'a1', name: 'q3.html', path: 'q3.html', title: null,
  seq: 1, frame_base: '/api/v1/public/artifacts/g1/', isolated: false, expires_in: 3600,
} as SharedPublicFileMetadata;
const show = (inApp: boolean, over: Partial<SharedPublicFileMetadata> = {}) => renderWithProviders(
  <ShareInAppContext value={inApp}><SharedPageView code="chip" metadata={{ ...metadata, ...over }} onStale={() => {}} /></ShareInAppContext>,
);
const copy = () => screen.queryByRole('button', { name: 'Save a copy' });

it('is there in the app', async () => {
  show(true);
  expect(await screen.findByRole('button', { name: 'Save a copy' })).toBeInTheDocument();
});

it.each([
  ['a visitor to the public page', false, {}],
  ['someone who has the file itself', true, { workspace: { id: 'ws1', path: 'q3.html' } }],
])('is not offered to %s', async (_who, inApp, over) => {
  show(inApp, over);
  await screen.findByText('content');
  expect(copy()).toBeNull();
});
