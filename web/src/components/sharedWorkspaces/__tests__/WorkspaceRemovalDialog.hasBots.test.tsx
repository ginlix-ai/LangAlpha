import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { describe, expect, it, vi } from 'vitest';
import { WorkspaceRemovalDialog } from '../WorkspaceRemovalDialog';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'me' } }) }));
vi.mock('@/hooks/useSharedWorkspaces', () => ({
  useChangeMembers: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useWorkspaceMembers: () => ({ data: undefined, isError: false }),
}));
vi.mock('@/pages/ChatAgent/utils/api', () => ({ deleteWorkspace: vi.fn() }));
import { deleteWorkspace } from '@/pages/ChatAgent/utils/api';

function renderDialog(onRemoved = vi.fn()) {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <WorkspaceRemovalDialog
        action="delete"
        workspaceId="ws-1"
        workspaceName="Lab"
        onClose={vi.fn()}
        onRemoved={onRemoved}
        onAddPeople={vi.fn()}
      />
    </QueryClientProvider>,
  );
  return onRemoved;
}

describe('deleting a workspace that still has bots', () => {
  it('names the bots to move or remove first, and stays open', async () => {
    vi.mocked(deleteWorkspace).mockRejectedValue({
      response: { status: 409, data: { detail: { type: 'workspace_has_bots', bot_ids: ['a', 'b'], bot_names: ['Sage', 'Ledger'] } } },
    });
    const onRemoved = renderDialog();
    fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
    expect(await screen.findByText('Move or remove its bots first: Sage, Ledger')).toBeInTheDocument();
    expect(onRemoved).not.toHaveBeenCalled();
  });

  it('says it without names when the server gives none', async () => {
    vi.mocked(deleteWorkspace).mockRejectedValue({
      response: { status: 409, data: { detail: { type: 'workspace_has_bots', bot_ids: ['a'] } } },
    });
    renderDialog();
    fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
    expect(await screen.findByText('Move or remove its bots first.')).toBeInTheDocument();
  });
});
