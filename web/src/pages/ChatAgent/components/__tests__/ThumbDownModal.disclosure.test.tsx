import { describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import ThumbDownModal from '../ThumbDownModal';

const state = vi.hoisted(() => ({ reports: undefined as boolean | undefined }));
vi.mock('@/hooks/useReportsEnabled', () => ({ useReportsState: () => state.reports }));

function open(reports: boolean | undefined, humanReview = true) {
  state.reports = reports;
  renderWithProviders(<ThumbDownModal isOpen humanReview={humanReview} onSubmit={vi.fn()} onCancel={vi.fn()} />);
}

// The server forwards a thumbs-down whenever the deployment takes reports, so
// the dialog says it goes to the team unless that is known not to be so.
describe('ThumbDownModal: what it says about where the rating goes', () => {
  it('says the team gets it while the setting is not known, with no review offered', () => {
    open(undefined);
    expect(screen.getByText(/goes to our team/)).toBeInTheDocument();
    expect(screen.queryByText('Request human review')).not.toBeInTheDocument();
  });

  it('offers a review where reports reach the team', () => {
    open(true);
    expect(screen.getByText(/goes to our team/)).toBeInTheDocument();
    expect(screen.getByText('Request human review')).toBeInTheDocument();
  });

  it('keeps it local where the deployment takes no reports', () => {
    open(false);
    expect(screen.getByText('Help us improve the quality of responses')).toBeInTheDocument();
    expect(screen.queryByText('Request human review')).not.toBeInTheDocument();
  });

  it("offers no review on another member's turn, and does not mention one", () => {
    open(true, false);
    expect(screen.getByText(/The messages in it are not shared/)).toBeInTheDocument();
    expect(screen.queryByText(/ask for a human review/)).not.toBeInTheDocument();
    expect(screen.queryByText('Request human review')).not.toBeInTheDocument();
  });
});

describe('ThumbDownModal: the reasons it offers', () => {
  function openFor(packs: string[]) {
    state.reports = undefined;
    const queryClient = createTestQueryClient();
    queryClient.setQueryData(queryKeys.features.list(), { features: [], packs });
    renderWithProviders(<ThumbDownModal isOpen onSubmit={vi.fn()} onCancel={vi.fn()} />, { queryClient });
  }

  it("offers a pack's reason where the server runs the pack", () => {
    openFor(['finance']);
    expect(screen.getByRole('button', { name: 'Wrong ticker or company' })).toBeInTheDocument();
  });

  it("leaves a pack's reason out where the server does not run the pack, and keeps base's", () => {
    openFor([]);
    expect(screen.queryByRole('button', { name: 'Wrong ticker or company' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Outdated information' })).toBeInTheDocument();
  });
});
