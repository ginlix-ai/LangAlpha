/**
 * A bot's own conversation is never published to a knowledge base (the
 * server refuses it), so its share panel offers no publish row.
 */
import { describe, it, expect, vi } from 'vitest';
import { screen } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';

vi.mock('@/hooks/useSharedWorkspaces', () => ({ useShareOut: () => null }));
vi.mock('@/hooks/useUser', () => ({
  useUser: () => ({ user: { user_id: 'u-1', organization: null, policy: null } }),
}));
vi.mock('../../hooks/useThreadShareStatus', () => ({
  useThreadShareStatus: () => ({
    data: { is_shared: false, permissions: { allow_files: false, allow_download: false }, audiences: ['public'] },
    isPending: false,
    isError: false,
    refetch: vi.fn(),
  }),
  saveThreadSharing: vi.fn(async () => undefined),
}));
vi.mock('@/components/knowledge/KnowledgePublishRow', () => ({
  KnowledgePublishRow: () => <div data-testid="kb-publish" />,
}));

import { ThreadSharePanel } from '../ThreadSharePanel';

describe('ThreadSharePanel and the knowledge base', () => {
  it('offers to publish an ordinary thread', () => {
    renderWithProviders(<ThreadSharePanel threadId="th-1" workspaceId="ws-1" />);
    expect(screen.getByTestId('kb-publish')).toBeInTheDocument();
  });

  it("offers no publish for a bot's own conversation", () => {
    renderWithProviders(<ThreadSharePanel threadId="th-1" workspaceId="ws-1" botConversation />);
    expect(screen.getByRole('switch', { name: 'Share conversation' })).toBeInTheDocument();
    expect(screen.queryByTestId('kb-publish')).toBeNull();
  });
});
