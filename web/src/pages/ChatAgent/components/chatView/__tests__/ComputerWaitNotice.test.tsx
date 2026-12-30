/**
 * What a turn says while it waits for its computer: which machine is away,
 * what happens by itself, and the ways not to wait that this turn has.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';

const api = vi.hoisted(() => ({
  answerWithoutComputer: vi.fn(async () => {}),
  computers: [] as Record<string, unknown>[],
  workspace: {} as Record<string, unknown>,
}));
vi.mock('../../../utils/api', () => ({ answerWithoutComputer: api.answerWithoutComputer }));
vi.mock('../../../hooks/useComputers', () => ({
  useComputers: () => ({ data: { computers: api.computers } }),
  useComputer: (id: string | null) => ({ data: api.computers.find((c) => c.computer_id === id) ?? null }),
}));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: api.workspace }) }));
vi.mock('../../MoveWorkspaceDialog', () => ({
  default: ({ restoreOn }: { restoreOn: string | null }) => (restoreOn ? <div role="dialog">{restoreOn}</div> : null),
}));

import type { ComputerWait } from '../../../session/computerWait';
import { ComputerWaitNotice } from '../ComputerWaitNotice';

const SERVER = { computer_id: 'c-1', kind: 'ssh', name: 'studio', status: 'stopped', ssh: { tunnel: 't-1' } };
const CLOUD = { computer_id: 'c-2', kind: 'cloud', name: 'Cloud', status: 'running', provider_ref: 'r-1' };
const WAIT: ComputerWait = {
  runId: 'run-0', userId: 'u-1', computerId: 'c-1', computerName: 'studio', began: false, answersWithout: true, outage: false,
};

const draw = (wait: Partial<ComputerWait> | null, { began = !!wait?.began, mine = true } = {}) => {
  const onStop = vi.fn();
  renderWithProviders(
    <ComputerWaitNotice threadId="th-1" workspaceId="ws" wait={wait && { ...WAIT, ...wait }} began={began} mine={mine} onStop={onStop} />,
  );
  return onStop;
};
const buttons = () => screen.getAllByRole('button').map((b) => b.textContent);

describe('ComputerWaitNotice', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    api.computers = [SERVER, CLOUD];
    api.workspace = { workspace_id: 'ws', computer_id: 'c-1', files_backed_up_at: '2026-12-01T00:00:00Z' };
  });

  it('says it reconnects while the stream still tries, with only a cancel', async () => {
    const onStop = draw(null);
    expect(screen.getByText('Reconnecting to studio')).toBeInTheDocument();
    expect(buttons()).toEqual(['Cancel']);
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(onStop).toHaveBeenCalledOnce();
  });

  it('offers to stop, not cancel, a turn that had begun its work', () => {
    draw(null, { began: true });
    expect(screen.getByText('Reconnecting to studio')).toBeInTheDocument();
    expect(buttons()).toEqual(['Stop']);
  });

  it('says the message sends by itself, and the ways not to wait', () => {
    draw({});
    expect(screen.getByText('studio is offline')).toBeInTheDocument();
    expect(screen.getByText("Your message sends when it's back")).toBeInTheDocument();
    expect(buttons()).toEqual(['Answer without it', 'Use the cloud', 'Cancel']);
  });

  it('says paused once the work had begun', () => {
    draw({ began: true });
    expect(screen.getByText("Paused until it's back")).toBeInTheDocument();
    expect(buttons()).toEqual(['Answer without it', 'Use the cloud', 'Stop']);
  });

  it('leaves what becomes of another member\'s turn to them', () => {
    draw({}, { mine: false });
    expect(screen.getByText("The message sends when it's back")).toBeInTheDocument();
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('names no machine for an outage of the service that connects them', () => {
    draw({ outage: true });
    expect(screen.getByText("Can't reach your computers")).toBeInTheDocument();
    expect(screen.getByText('Your message sends when the connection is back')).toBeInTheDocument();
  });

  it('offers no answer without the computer to a model that runs on it', () => {
    draw({ answersWithout: false });
    expect(buttons()).toEqual(['Use the cloud', 'Cancel']);
  });

  it.each([
    ['no backup', () => { api.workspace = { ...api.workspace, files_backed_up_at: null }; }],
    ['no cloud computer', () => { api.computers = [SERVER]; }],
    ['Home, which has its own stand-in', () => { api.workspace = { ...api.workspace, is_home: true }; }],
    ['someone else\'s machine', () => { api.computers = [CLOUD]; }],
  ])('offers no cloud computer with %s', (_name, arrange) => {
    arrange();
    draw({});
    expect(buttons()).toEqual(['Answer without it', 'Cancel']);
  });

  it('asks before it restores the backup on the cloud computer', async () => {
    draw({});
    await userEvent.click(screen.getByRole('button', { name: 'Use the cloud' }));
    expect(await screen.findByRole('dialog')).toHaveTextContent('c-2');
  });

  it('answers without the computer at once, and then offers nothing more', async () => {
    draw({});
    await userEvent.click(screen.getByRole('button', { name: 'Answer without it' }));
    expect(api.answerWithoutComputer).toHaveBeenCalledWith('th-1', 'run-0');
    await waitFor(() => expect(screen.getByText('Starting without the computer…')).toBeInTheDocument());
    expect(screen.queryByRole('button')).toBeNull();
  });
});
