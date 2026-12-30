/** A message that waited says how long, and for which computer. */
import { describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';

const NAMES: Record<string, string> = { 'c-1': 'studio', 'c-2': 'Cloud' };
vi.mock('../../../hooks/useComputers', () => ({
  useComputer: (id: string | null) => ({ data: id ? { computer_id: id, kind: 'ssh', name: NAMES[id] } : null }),
}));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { computer_id: 'c-2' } }) }));
vi.mock('../../../contexts/WorkspaceContext', () => ({ useWorkspaceId: () => 'ws' }));

import { readWaited } from '../../../session/computerWait';
import { ComputerWaitedBadge } from '../ComputerWaitedBadge';

const draw = (computerWait: Record<string, unknown>) =>
  renderWithProviders(<ComputerWaitedBadge waited={readWaited({ computer_wait: computerWait })!} />);

describe('ComputerWaitedBadge', () => {
  it('names the computer it waited for, not the one its workspace moved to', () => {
    draw({ waited_s: 7800, computer_id: 'c-1' });
    expect(screen.getByText('Waited 2h 10m for studio')).toBeInTheDocument();
  });

  it('names the workspace\'s own when the wait kept none', () => {
    draw({ waited_s: 180, computer_id: null });
    expect(screen.getByText('Waited 3m for Cloud')).toBeInTheDocument();
  });

  it('reads no wait from a message that did not wait', () => {
    expect(readWaited({})).toBeNull();
    expect(readWaited({ computer_wait: { waited_s: 0 } })).toBeNull();
  });
});
