/**
 * A turn whose machine answered but could not be set up: the card names the
 * machine, gives the server's reason, and on the latest reply offers a try
 * and, where the workspace can carry on from its backup, the cloud.
 */
import { beforeEach, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';

const api = vi.hoisted(() => ({ computers: [] as Record<string, unknown>[], workspace: {} as Record<string, unknown> }));
vi.mock('../../hooks/useComputers', () => ({
  useComputers: () => ({ data: { computers: api.computers } }),
  useComputer: (id: string | null) => ({ data: api.computers.find((c) => c.computer_id === id) ?? null }),
}));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: (id: string | null) => ({ data: id ? api.workspace : undefined }) }));
vi.mock('../MoveWorkspaceDialog', () => ({
  default: ({ restoreOn }: { restoreOn: string | null }) => (restoreOn ? <div role="dialog">{restoreOn}</div> : null),
}));

import { WorkspaceProvider } from '../../contexts/WorkspaceContext';
import { TurnErrorCard } from '../TextMessageContent';

const MAC = { computer_id: 'c-mac', kind: 'ssh', name: 'work-mac', status: 'stopped', ssh: { os: 'Darwin', tunnel: true } };
const BOX = { computer_id: 'c-box', kind: 'ssh', name: 'lab-box', status: 'stopped', ssh: { os: 'Linux' } };
const CLOUD = { computer_id: 'c-cloud', kind: 'cloud', name: 'Cloud', status: 'running', provider_ref: 'r-1' };
const REASON = "Couldn't download Python from github.com. Try another network, or turn off any VPN or firewall.";

function draw(computer: { id: string; name: string } = { id: 'c-mac', name: 'work-mac' }, latest = true) {
  const retry = vi.fn();
  renderWithProviders(
    <WorkspaceProvider workspaceId="ws" downloadFile={null}>
      <TurnErrorCard
        err={{ message: REASON, kind: 'computer_not_ready', computer: { code: 'install_failed', ...computer } }}
        actions={latest ? { retry } : undefined}
      />
    </WorkspaceProvider>,
  );
  return retry;
}
const buttons = () => screen.queryAllByRole('button').map((b) => b.textContent);

beforeEach(() => {
  api.computers = [MAC, BOX, CLOUD];
  api.workspace = { workspace_id: 'ws', name: 'Research', computer_id: 'c-mac', files_backed_up_at: '2026-12-01T00:00:00Z' };
});

it('says the Mac could not start and why, and tries again', async () => {
  const retry = draw();
  expect(screen.getByText("Your Mac couldn't start")).toBeInTheDocument();
  expect(screen.getByText(REASON)).toBeInTheDocument();
  expect(buttons()).toEqual(['Try again', 'Use the cloud']);
  await userEvent.click(screen.getByRole('button', { name: 'Try again' }));
  expect(retry).toHaveBeenCalledOnce();
});

it('asks before it restores the backup on the cloud computer', async () => {
  draw();
  await userEvent.click(screen.getByRole('button', { name: 'Use the cloud' }));
  expect(await screen.findByRole('dialog')).toHaveTextContent('c-cloud');
});

it('offers no cloud without a backup', () => {
  api.workspace = { ...api.workspace, files_backed_up_at: null };
  draw();
  expect(buttons()).toEqual(['Try again']);
});

it('offers no cloud for a machine the workspace is not on, which moving it would not help', () => {
  draw({ id: 'c-box', name: 'lab-box' });
  expect(screen.getByText("lab-box couldn't start")).toBeInTheDocument();
  expect(buttons()).toEqual(['Try again']);
});

it('keeps an earlier reply\'s card to its words', () => {
  draw(undefined, false);
  expect(screen.getByText("Your Mac couldn't start")).toBeInTheDocument();
  expect(buttons()).toEqual([]);
});
