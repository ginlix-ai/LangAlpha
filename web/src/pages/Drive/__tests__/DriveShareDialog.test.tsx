/**
 * A Drive file's link through the shared publish review: the file's own link
 * is made by its space, one team is an audience like any other, and what the
 * dialog changes the list's mark reads again.
 */
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import type { Artifact } from '@/types/api';
import DriveShareDialog from '../components/DriveShareDialog';
import { SharedMarker } from '../components/SharedMarker';
import { DriveContext, type DriveContextValue } from '../driveContext';
import { askStub, knowledgeHere, personalHere } from './spaceFixture';

const calls = vi.hoisted(() => ({
  ensureDriveLink: vi.fn(), getArtifactStatus: vi.fn(), listArtifactVersions: vi.fn(async () => []),
  publishArtifact: vi.fn(), setArtifactAudience: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api/artifacts', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api/artifacts')>()), ...calls,
}));
const getDriveLinks = vi.hoisted(() => vi.fn());
vi.mock('@/api/drive', async (importOriginal) => ({ ...(await importOriginal<typeof import('@/api/drive')>()), getDriveLinks }));

const ENTRY = 'entry-1';
const target = { space: 'space-1', entryId: ENTRY, name: 'a.md', shared: true };

function link(over: Partial<Artifact> = {}): Artifact {
  return {
    artifact_id: 'art-1', code: 'k7f2m9q1x4z8', url: '/a/k7f2m9q1x4z8', workspace_id: null, kind: 'drive_link', revision: 2,
    path: 'Coverage/a.md', name: 'a.md', shared: false, shared_at: null, keep_updated: false, latest_seq: 0, shared_seq: 0,
    bound_thread_id: null, open_comments: 0, unread: 0, created_at: '2026-12-01T00:00:00Z',
    audience: 'team', team_id: 't1', team_name: 'Research', audiences: ['organization'],
    teams: [{ id: 't1', name: 'Research' }, { id: 't2', name: 'Macro' }],
    drive: { space_id: 'space-1', space: 'team-research', entry_id: ENTRY }, ...over,
  };
}

const entry = { id: ENTRY, path: 'Coverage/a.md', name: 'a.md', kind: 'file' } as never;
const context = (over: Partial<DriveContextValue> = {}) =>
  ({ here: personalHere('space-1'), ask: askStub(), ...over }) as unknown as DriveContextValue;

beforeEach(() => {
  vi.clearAllMocks();
  calls.ensureDriveLink.mockResolvedValue(link());
  calls.getArtifactStatus.mockResolvedValue({
    latest_seq: 0, live_sha256: 's', page_sha256: null, left_out: [], total_size: 5, changed: null, drift: null,
    files: [{ path: 'Coverage/a.md', size: 5, reason: 'entry', optional: false }],
  });
  getDriveLinks.mockResolvedValue({});
});

describe('sharing a Drive file', () => {
  it("opens the file's own link, at its team, with no one offered it by link alone", async () => {
    renderWithProviders(<DriveShareDialog open target={target} onClose={vi.fn()} />);
    const dialog = await screen.findByRole('dialog');
    expect(await within(dialog).findByText('Only people who can open this Drive can open the link.')).toBeInTheDocument();
    expect(calls.ensureDriveLink).toHaveBeenCalledWith('space-1', ENTRY);
    expect(within(dialog).getByLabelText('Members of Research')).toBeChecked();
    expect(within(dialog).queryByLabelText('Anyone with the link')).toBeNull();

    calls.setArtifactAudience.mockImplementation(async () => {
      const moved = link({ team_id: 't2', team_name: 'Macro' });
      calls.ensureDriveLink.mockResolvedValue(moved);
      return moved;
    });
    await userEvent.click(within(dialog).getByLabelText('Members of Macro'));
    expect(calls.setArtifactAudience).toHaveBeenCalledWith('art-1', { audience: 'team', team_id: 't2' }, { revision: 2, audience: 'team', team_id: 't1' });
    await waitFor(() => expect(within(dialog).getByLabelText('Members of Macro')).toBeChecked());
  });

  it('marks the file once it is published', async () => {
    const shared = link({ shared: true, shared_at: '2026-12-01T00:00:00Z', latest_seq: 1, shared_seq: 1 });
    calls.publishArtifact.mockImplementation(async () => {
      getDriveLinks.mockResolvedValue({ [ENTRY]: { artifact_id: 'art-1', url: '/a/k7f2m9q1x4z8', path: 'Coverage/a.md', audience: 'team' } });
      calls.ensureDriveLink.mockResolvedValue(shared);
      return { artifact: shared, version: { seq: 1 }, cut: true };
    });
    renderWithProviders(
      <DriveContext value={context()}>
        <SharedMarker entry={entry} />
        <DriveShareDialog open target={target} onClose={vi.fn()} />
      </DriveContext>,
    );
    const publish = await screen.findByRole('button', { name: 'Publish' });
    await waitFor(() => expect(publish).toBeEnabled());
    expect(screen.queryByTestId(`drive-shared-marker-${ENTRY}`)).toBeNull();
    await userEvent.click(publish);
    expect(calls.publishArtifact).toHaveBeenCalledWith('art-1', expect.objectContaining({ files: ['Coverage/a.md'] }));
    expect(await screen.findByTestId(`drive-shared-marker-${ENTRY}`)).toHaveAttribute('title', 'Shared by link with a team');
  });
});

describe('the mark of a shared file', () => {
  it('asks nothing of a knowledge base, which is not shared by link', () => {
    renderWithProviders(<DriveContext value={context({ here: knowledgeHere() })}><SharedMarker entry={entry} /></DriveContext>);
    expect(getDriveLinks).not.toHaveBeenCalled();
  });
});
