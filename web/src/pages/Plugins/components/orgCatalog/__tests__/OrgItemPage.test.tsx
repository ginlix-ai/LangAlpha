import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import type { CatalogItemDetail } from '@/types/orgCatalog';
import { DetailPageProvider } from '../../DetailPage';
import { OrgItemRoute } from '../OrgItemPage';
import { detail } from './fixtures';

const state = vi.hoisted(() => ({
  item: undefined as CatalogItemDetail | undefined,
  calls: [] as [string, unknown][],
}));

function mutation(name: string) {
  return () => ({ isPending: false, mutate: (vars: unknown) => state.calls.push([name, vars]) });
}

vi.mock('@/hooks/useOrgCatalog', () => ({
  useOrgCatalogEnabled: () => true,
  useOrgCatalogItem: () => ({ data: state.item, isLoading: false, error: null, refetch: vi.fn() }),
  useOrgCatalogEvents: () => ({ data: [], isLoading: false, error: null }),
  useOrgCatalogDiff: () => ({ data: [], isLoading: false, isError: false }),
  useMakeCatalogVersionLive: mutation('live'),
  useUnpublishCatalogItem: mutation('unpublish'),
  useDiscardCatalogDraft: mutation('discard'),
  useSetCatalogAudience: mutation('audience'),
  useAddCatalogMaintainer: mutation('addMaintainer'),
  useRemoveCatalogMaintainer: mutation('removeMaintainer'),
  useRequestCatalogAudience: mutation('request'),
  useDismissCatalogRequest: mutation('dismiss'),
}));
vi.mock('@/hooks/useUser', () => ({
  useUser: () => ({
    user: { user_id: 'u-1', organization: { id: 'org-1', name: 'Northfield', teams: [{ id: 't-2', name: 'Credit', role: 'member' }] } },
  }),
}));

function renderPage() {
  return renderWithProviders(
    <DetailPageProvider value={{ section: 'Skills' }}>
      <OrgItemRoute itemId="i-1" />
    </DetailPageProvider>,
    { route: '/plugins?tab=skills&detail=org:i-1' },
  );
}

beforeEach(() => {
  state.item = detail();
  state.calls = [];
});

describe('OrgItemPage', () => {
  it('lets a member read it and change nothing', () => {
    renderPage();
    expect(screen.getByRole('heading', { name: 'dcf-model' })).toBeInTheDocument();
    expect(screen.getByText('Uses the new WACC sheet')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Make live' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Roll back to this' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Unpublish' })).not.toBeInTheDocument();
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Add' })).not.toBeInTheDocument();
    expect(screen.queryByText('Ask for a wider audience')).not.toBeInTheDocument();
    // Comparing is reading.
    expect(screen.getAllByRole('button', { name: 'Compare' }).length).toBe(3);
  });

  it('offers no ask once the item reaches the whole organization', () => {
    state.item = detail({
      maintainer: true,
      audience: { org: true, teams: [] },
      rights: { publish: true, deploy_org: false, deploy_teams: [], manage_maintainers: true },
    });
    renderPage();
    expect(screen.queryByText('Ask for a wider audience')).not.toBeInTheDocument();
  });

  it('gives a maintainer the version verbs, unpublish and the ask, but not the audience', () => {
    state.item = detail({ maintainer: true, audience: { org: false, teams: [{ id: 't-9', name: 'Ops' }] }, rights: { publish: true, deploy_org: false, deploy_teams: [], manage_maintainers: true } });
    renderPage();
    const draft = screen.getByTestId('org-version-4');
    expect(within(draft).getByRole('button', { name: 'Make live' })).toBeInTheDocument();
    expect(within(draft).getByRole('button', { name: 'Discard draft' })).toBeInTheDocument();
    expect(within(screen.getByTestId('org-version-2')).getByRole('button', { name: 'Roll back to this' })).toBeInTheDocument();
    expect(within(screen.getByTestId('org-version-3')).queryByRole('button', { name: /live|Roll back/ })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Unpublish' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Add' })).toBeInTheDocument();
    expect(screen.queryByRole('checkbox', { name: 'Whole organization' })).not.toBeInTheDocument();

    fireEvent.click(screen.getByText('Ask for a wider audience'));
    // A maintainer asks for the teams they are in.
    expect(screen.getByRole('checkbox', { name: 'Credit' })).toBeInTheDocument();
  });

  it('asks before a rollback, then makes that version live', () => {
    state.item = detail({ rights: { publish: true, deploy_org: false, deploy_teams: [], manage_maintainers: false } });
    renderPage();
    fireEvent.click(within(screen.getByTestId('org-version-2')).getByRole('button', { name: 'Roll back to this' }));
    expect(state.calls).toEqual([]);
    expect(screen.getByText(/Roll back to v2\?/)).toBeInTheDocument();
    fireEvent.click(within(screen.getByTestId('org-version-2')).getByRole('button', { name: 'Roll back' }));
    expect(state.calls).toEqual([
      ['live', { itemId: 'i-1', version: 2, expected: { live_version: 3, draft_version: 4 } }],
    ]);
  });

  it('sends the item as it stood when the user chose, not as it reads by the time they confirm', () => {
    const publisher = { publish: true, deploy_org: false, deploy_teams: [], manage_maintainers: false };
    state.item = detail({ rights: publisher });
    const { rerender } = renderPage();
    fireEvent.click(within(screen.getByTestId('org-version-4')).getByRole('button', { name: 'Discard draft' }));
    fireEvent.click(screen.getByRole('button', { name: 'Unpublish' }));

    // Someone makes the draft live while the two confirmations are open.
    const before = detail({ rights: publisher });
    state.item = {
      ...before,
      live_version: 4,
      draft_version: null,
      versions: before.versions.map((v) => ({ ...v, live: v.version === 4, draft: false })),
    };
    rerender(
      <DetailPageProvider value={{ section: 'Skills' }}>
        <OrgItemRoute itemId="i-1" />
      </DetailPageProvider>,
    );
    // v4 is live now, so its row offers no verbs: the one button left is the confirmation's.
    fireEvent.click(within(screen.getByTestId('org-version-4')).getByRole('button', { name: 'Discard draft' }));
    fireEvent.click(screen.getAllByRole('button', { name: 'Unpublish' }).at(-1)!);

    expect(state.calls).toEqual([
      ['discard', { itemId: 'i-1', version: 4 }],
      ['unpublish', { itemId: 'i-1', version: 3 }],
    ]);
  });

  it('lets an organization admin set the audience, and a team admin only their teams', () => {
    state.item = detail({
      audience: { org: false, teams: [{ id: 't-9', name: 'Ops' }] },
      rights: { publish: false, deploy_org: true, deploy_teams: [{ id: 't-1', name: 'Research' }, { id: 't-9', name: 'Ops' }], manage_maintainers: false },
    });
    const { unmount } = renderPage();
    fireEvent.click(screen.getByRole('checkbox', { name: 'Whole organization' }));
    fireEvent.click(screen.getByRole('button', { name: 'Save audience' }));
    expect(state.calls).toEqual([['audience', { itemId: 'i-1', org: true, team_ids: ['t-9'], expected: { org: false, team_ids: ['t-9'] } }]]);
    unmount();

    state.calls = [];
    state.item = detail({
      audience: { org: false, teams: [{ id: 't-9', name: 'Ops' }] },
      rights: { publish: false, deploy_org: false, deploy_teams: [{ id: 't-1', name: 'Research' }], manage_maintainers: false },
    });
    renderPage();
    expect(screen.getByRole('checkbox', { name: 'Whole organization' })).toBeDisabled();
    expect(screen.getByRole('checkbox', { name: 'Ops' })).toBeDisabled();
    fireEvent.click(screen.getByRole('checkbox', { name: 'Research' }));
    fireEvent.click(screen.getByRole('button', { name: 'Save audience' }));
    expect(state.calls).toEqual([['audience', { itemId: 'i-1', org: false, team_ids: ['t-9', 't-1'], expected: { org: false, team_ids: ['t-9'] } }]]);
  });

  it('puts who it reaches before the versions, with a Save that waits for a change', () => {
    state.item = detail({
      audience: { org: false, teams: [] },
      rights: { publish: false, deploy_org: true, deploy_teams: [{ id: 't-1', name: 'Research' }], manage_maintainers: false },
    });
    renderPage();
    const team = screen.getByRole('checkbox', { name: 'Research' });
    const versions = screen.getByTestId('org-version-4');
    expect(team.compareDocumentPosition(versions) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    expect(screen.getByRole('button', { name: 'Save audience' })).toBeDisabled();
    expect(screen.queryByRole('button', { name: 'Cancel' })).not.toBeInTheDocument();
    fireEvent.click(team);
    expect(screen.getByRole('button', { name: 'Save audience' })).toBeEnabled();
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(team).not.toBeChecked();
    expect(screen.getByRole('button', { name: 'Save audience' })).toBeDisabled();
  });
});
