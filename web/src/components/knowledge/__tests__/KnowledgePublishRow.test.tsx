import { afterEach, describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { ShareOutState } from '@/hooks/useSharedWorkspaces';
import { KnowledgePublishRow } from '../KnowledgePublishRow';

const state: { shareOut: ShareOutState | null } = { shareOut: null };

vi.mock('@/hooks/useKnowledge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useKnowledge')>()),
  useCanPublishKnowledge: () => true,
}));

vi.mock('@/hooks/useSharedWorkspaces', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useSharedWorkspaces')>()),
  useShareOut: () => state.shareOut,
}));

const shareOut = (over: Partial<ShareOutState>): ShareOutState => ({
  rule: 'members', canShareOut: true, canChangeLinks: true, people: null, ...over,
});

function renderRow() {
  return renderWithProviders(<KnowledgePublishRow target={{ kind: 'thread', threadId: 't-1' }} workspaceId="ws-1" />);
}

afterEach(() => {
  state.shareOut = null;
});

describe('KnowledgePublishRow', () => {
  it('offers to publish from a personal workspace', async () => {
    renderRow();
    expect(await screen.findByRole('button', { name: 'Publish…' })).toBeInTheDocument();
  });

  it('offers to publish where the workspace lets the person take its work out', async () => {
    state.shareOut = shareOut({ rule: 'managers', canShareOut: true });
    renderRow();
    expect(await screen.findByRole('button', { name: 'Publish…' })).toBeInTheDocument();
  });

  it.each([
    ['only managers may, to a member', shareOut({ rule: 'managers', canShareOut: false }), /Only a manager of this conversation's workspace/],
    ['no one may', shareOut({ rule: 'none', canShareOut: false, canChangeLinks: true }), /keeps its work inside it/],
  ])('says why it is not offered where %s', async (_name, held, words) => {
    state.shareOut = held;
    renderRow();
    expect(await screen.findByText(words)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Publish…' })).toBeNull();
    expect(screen.getByText(words)).toBeInTheDocument();
  });
});
