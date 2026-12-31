/**
 * Moving a whole computer, from the dialog's side: what each press asks of the
 * server, the way past each refusal, and that how a move ended is told once,
 * by the dialog where it shows and by a toast where it does not.
 */
import { beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';

import { ApiError } from '@/api/client';
import i18n from '@/i18n';
import { runAuthResets } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { renderWithProviders } from '@/test/utils';
import type { Computer, ComputerMove, ComputerMoveReport } from '@/types/api';

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../utils/api')>()),
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(),
  getComputerMove: vi.fn(),
  getComputerMoveNeeds: vi.fn(),
  moveComputer: vi.fn(),
  goOnWithComputerMove: vi.fn(),
  cancelComputerMove: vi.fn(),
  createComputer: vi.fn(),
  createSshPairing: vi.fn(() => new Promise(() => {})),
  probeSsh: vi.fn(),
}));

import { toast } from '@/components/ui/use-toast';
import * as api from '../../utils/api';
import { ComputerMoveOutcomes } from '../ComputerMoveOutcomes';
import MoveComputerDialog from '../MoveComputerDialog';

const G = 2 ** 30;
const mock = api as unknown as Record<string, Mock>;
const t = (key: string, o?: Record<string, unknown>) => i18n.t(`computers:computer.move.${key}`, o);

function computer(computer_id: string, name: string, o: Partial<Computer> = {}): Computer {
  return {
    computer_id, user_id: 'u1', kind: 'daytona', name, status: 'running', resource_tier: 'standard', is_always_on: false,
    is_primary: false, workspace_count: 2, root_dir: '/home/workspace', provider_ref: 'sbx', spec_change: null, ssh: null, ...o,
  };
}
const ALPHA = computer('a', 'Alpha');
const BETA = computer('b', 'Beta');

function move(phase: ComputerMove['phase'], o: Partial<ComputerMove> = {}): ComputerMove {
  return {
    move_id: 'm1', source_computer_id: 'a', target_computer_id: 'b', target_kind: null, target_name: null, target_tier: null,
    back: false, from_backup: false, phase, done_count: 0, total_count: 2, report: null, error: null, backup_at: null,
    created_at: '2026-12-31T00:00:00Z', finished_at: null, ...o,
  };
}
function report(o: Partial<ComputerMoveReport> = {}): ComputerMoveReport {
  return { unsaved: [], unsaved_count: 0, packages: [], outside: [], left_out: [], needs_bytes: G, has_bytes: 10 * G, backup_at: null, ...o };
}
const refusal = (detail: Record<string, unknown>) =>
  new ApiError('Request failed with status code 409', 'ERR_BAD_REQUEST', { status: 409, data: { detail }, headers: {} } as never);

let server: ComputerMove | null;
let computers: Computer[];
const press = (name: string) => fireEvent.click(screen.getByRole('button', { name }));
const picker = (name: string) => screen.findByRole('button', { name: new RegExp(`${name}.*${t('to')}`) });
const show = (c = ALPHA, props = {}) => renderWithProviders(<MoveComputerDialog computer={c} onClose={vi.fn()} {...props} />);

beforeEach(() => {
  vi.clearAllMocks();
  runAuthResets();
  server = null;
  computers = [ALPHA, BETA];
  mock.getComputers.mockImplementation(async () => ({ computers, total: computers.length }));
  mock.getComputerProviders.mockResolvedValue({ providers: [], default: 'daytona' });
  mock.getComputerMove.mockImplementation(async () => server);
  mock.getComputerMoveNeeds.mockResolvedValue({ new_bytes: G, beside_bytes: G });
  mock.moveComputer.mockImplementation(async () => (server = move('backing_up')));
  mock.goOnWithComputerMove.mockImplementation(async () => (server = move('moving')));
});

describe('MoveComputerDialog', () => {
  it('names what is running and stops it only on a second word', async () => {
    mock.moveComputer.mockRejectedValueOnce(refusal({ code: 'turn_active', message: 'x', running: [{ thread_id: 't', title: 'Morning brief' }] }));
    show();
    await picker('Beta');
    press(t('continue'));
    expect(await screen.findByText('Morning brief')).toBeInTheDocument();
    press(t('stopChats', { count: 1 }));
    await screen.findByText(t('backingUp'));
    expect(mock.moveComputer.mock.calls.map((c) => [c[1], c[2].stopRunning])).toEqual([
      [{ computer_id: 'b' }, false], [{ computer_id: 'b' }, true],
    ]);
  });

  it('holds a computer with too little free disk, saying how much', async () => {
    computers = [ALPHA, { ...BETA, disk: { used_bytes: 9 * G, total_bytes: 10 * G, free_bytes: G, level: 'ok' } as never }];
    mock.getComputerMoveNeeds.mockResolvedValue({ new_bytes: 3 * G, beside_bytes: 3 * G });
    show();
    expect(await screen.findByText(t('noRoom', { needs: '3 GB', free: '1 GB' }))).toBeInTheDocument();
    expect(screen.getByRole('button', { name: t('continue') })).toBeDisabled();
  });

  it.each([
    ['whose setup failed', { status: 'stopped', provider_ref: null }, false],
    ['that is away', { status: 'stopped', ssh: { tunnel: true } }, false],
    ['with no backup, for the primary', { files_backup: false }, true],
  ] as [string, object, boolean][])('holds a machine of their own %s', async (_, o, primary) => {
    computers = [ALPHA, computer('m', 'Mine', { kind: 'ssh', ...o } as Partial<Computer>)];
    show({ ...ALPHA, is_primary: primary });
    expect(await picker('Mine')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: t('continue') })).toBeDisabled();
  });

  it('moves to the computer picked from the menu, and leaves a held one be', async () => {
    computers = [ALPHA, BETA, computer('c', 'Gamma'), computer('d', 'Delta', { status: 'starting', provider_ref: null })];
    show();
    fireEvent.click(await picker('Beta'));
    expect(await screen.findByRole('option', { name: 'Delta' })).toHaveAttribute('aria-disabled', 'true');
    fireEvent.click(screen.getByRole('option', { name: 'Gamma' }));
    expect(await picker('Gamma')).toBeInTheDocument();
    press(t('continue'));
    await waitFor(() => expect(mock.moveComputer).toHaveBeenCalledWith('a', { computer_id: 'c' }, expect.anything()));
  });

  it('shows a few of many files and the rest a press away', async () => {
    const unsaved = Array.from({ length: 9 }, (_, i) => ({ workspace_id: 'w', workspace: 'research', path: `f${i}.csv`, reason: 'changed' as const }));
    server = move('ready', { report: report({ unsaved_count: 12, unsaved }) });
    show({ ...ALPHA, move: move('ready') });
    expect(await screen.findByText('f3.csv')).toBeInTheDocument();
    expect(screen.queryByText('f4.csv')).toBeNull();
    press(i18n.t('computers:homePlacement.andMore', { count: 8 }));
    expect(await screen.findByText('f8.csv')).toBeInTheDocument();
    expect(screen.getByText('+3')).toBeInTheDocument();
  });

  it('goes on without the files the report names, and only as many as it named', async () => {
    server = move('ready', { report: report({ unsaved_count: 2, unsaved: [{ workspace_id: 'w', workspace: 'research', path: 'live/feed.db', reason: 'changed' }] }) });
    show({ ...ALPHA, move: move('ready') });
    fireEvent.click(await screen.findByRole('button', { name: t('without', { count: 2 }) }));
    await waitFor(() => expect(mock.goOnWithComputerMove).toHaveBeenCalledWith('a', 'm1', 2, false));
  });

  it('never offers to go on where the files do not fit', async () => {
    server = move('ready', { report: report({ needs_bytes: 11.2 * G, has_bytes: 10 * G }) });
    show({ ...ALPHA, move: move('ready') });
    expect(await screen.findByText(t('noRoom', { needs: '12 GB', free: '10 GB' }))).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: i18n.t('workspace.move.submit') })).toBeNull();
    press(t('chooseAnother'));
    expect(await picker('Beta')).toBeInTheDocument();
  });

  it('says a cancel that failed over the room that is short', async () => {
    server = move('ready', { report: report({ needs_bytes: 12 * G }) });
    mock.cancelComputerMove.mockRejectedValueOnce(refusal({ code: 'x', message: 'It could not be cancelled.' }));
    show({ ...ALPHA, move: move('ready') });
    await screen.findByText(t('noRoom', { needs: '12 GB', free: '10 GB' }));
    press(i18n.t('common.cancel'));
    expect(await screen.findByRole('alert')).toHaveTextContent('It could not be cancelled.');
  });

  it('says a shortage of a hair as one', async () => {
    server = move('ready', { report: report({ needs_bytes: 5 * G + 1, has_bytes: 5 * G }) });
    show({ ...ALPHA, move: move('ready') });
    expect(await screen.findByText(t('noRoom', { needs: '5.1 GB', free: '5 GB' }))).toBeInTheDocument();
  });

  it('shows a report the row had not heard of, until it is left for another choice', async () => {
    server = move('ready', { report: report({ needs_bytes: 12 * G }) });
    show();
    fireEvent.click(await screen.findByRole('button', { name: t('chooseAnother') }));
    expect(await picker('Beta')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: t('chooseAnother') })).toBeNull();
  });

  it('drops what was refused of one move once another takes its place', async () => {
    server = move('ready', { report: report() });
    mock.goOnWithComputerMove.mockRejectedValueOnce(refusal({ code: 'turn_active', message: 'x', running: [{ thread_id: 't', title: 'Morning brief' }] }));
    const { queryClient } = show({ ...ALPHA, move: move('ready') });
    fireEvent.click(await screen.findByRole('button', { name: i18n.t('workspace.move.submit') }));
    await screen.findByText('Morning brief');
    server = move('ready', { move_id: 'm2', report: report() });
    await act(() => queryClient.invalidateQueries({ queryKey: queryKeys.computers.moves() }));
    fireEvent.click(await screen.findByRole('button', { name: i18n.t('workspace.move.submit') }));
    await waitFor(() => expect(mock.goOnWithComputerMove).toHaveBeenLastCalledWith('a', 'm2', 0, false));
  });

  it('offers the last backup of a computer it cannot reach', async () => {
    mock.moveComputer.mockRejectedValueOnce(refusal({ code: 'source_unavailable', message: 'x', backup_at: '2026-12-30T00:00:00Z' }));
    show();
    await picker('Beta');
    press(t('continue'));
    fireEvent.click(await screen.findByRole('button', { name: t('useBackup') }));
    await waitFor(() => expect(mock.moveComputer).toHaveBeenLastCalledWith('a', { computer_id: 'b' }, { fromBackup: true, stopRunning: false }));
  });

  it('moves back to the computer the last move left', async () => {
    show({ ...ALPHA, kept: { kind: 'e2b', until: '2027-01-07T00:00:00Z' } }, { back: true });
    press(t('continue'));
    await waitFor(() => expect(mock.moveComputer).toHaveBeenCalledWith('a', { back: true }, expect.anything()));
  });

  const E2B = { kind: 'e2b', default_name: 'Cloud', allowed: true, tiers: [
    { tier: 'standard', cpu: 1, memory_gib: 1, disk_gib: 5 }, { tier: 'performance', cpu: 2, memory_gib: 4, disk_gib: 20 },
  ] };

  it('holds a new computer where the plan has no other provider', async () => {
    computers = [ALPHA];
    mock.getComputerProviders.mockResolvedValue({ providers: [{ ...E2B, allowed: false }], default: 'daytona' });
    show();
    expect(await screen.findByText(i18n.t('workspace.quotaNotOnPlan'))).toBeInTheDocument();
    expect(screen.getByRole('button', { name: t('continue') })).toBeDisabled();
  });

  it('starts a new computer at the size of the one it takes over from', async () => {
    mock.getComputerProviders.mockResolvedValue({ providers: [E2B], default: 'daytona' });
    const medium = { ...ALPHA, resource_tier: 'performance' as const };
    computers = [medium];
    show(medium);
    await picker(i18n.t('computer.newComputer'));
    press(t('continue'));
    const form = await screen.findByRole('textbox');
    expect(form).toHaveValue('Alpha');
    fireEvent.click(screen.getAllByRole('button', { name: t('continue') }).at(-1)!);
    await waitFor(() => expect(mock.moveComputer).toHaveBeenCalledWith(
      'a', { new: { kind: 'e2b', name: 'Alpha', resource_tier: 'performance' } }, expect.anything(),
    ));
  });

  /** Adds the machine at `me@studio` from the move, which the server answers with `row`. */
  const addStudio = async (row: Computer) => {
    mock.getComputerProviders.mockResolvedValue({ providers: [E2B, { kind: 'ssh', default_name: 'SSH', allowed: true }], default: 'daytona' });
    mock.probeSsh.mockResolvedValue({
      host_key: 'k', fingerprint: 'SHA256:x', os: 'Linux', arch: 'x86_64', distro: 'Ubuntu 24.04', home: '/home/me', shell: '/bin/bash', is_root: false,
      has_sudo: true, disk_free_bytes: 50 * G, supported: true, problems: [], suggested_root_dir: '/home/me/langalpha', hostname: 'studio', helper: false,
    });
    mock.createComputer.mockImplementation(async () => { computers = [ALPHA, BETA, row]; return row; });
    const view = show();
    await picker(i18n.t('computer.newComputer'));
    press(t('continue'));
    fireEvent.click(await screen.findByRole('radio', { name: i18n.t('computer.provider.sshLabel') }));
    fireEvent.click(await screen.findByRole('button', { name: 'Set it up by hand' }));
    fireEvent.change(screen.getByPlaceholderText('ubuntu@203.0.113.10'), { target: { value: 'me@studio' } });
    press('Connect');
    // Named as the machine is, not as the computer that moves.
    expect(await screen.findByDisplayValue('studio')).toBeInTheDocument();
    press(i18n.t('computer.add'));
    return view;
  };

  it('adds a machine of their own, and moves there only once it is set up', async () => {
    const studio = computer('c', 'studio', { kind: 'ssh', status: 'starting', provider_ref: null });
    const { queryClient } = await addStudio(studio);
    expect(await picker('studio')).toBeInTheDocument();
    expect(screen.queryByTestId('keep-awake-dialog')).toBeNull();
    expect(screen.getByRole('button', { name: t('continue') })).toBeDisabled();
    expect(mock.createComputer.mock.calls[0][0]).toMatchObject({ kind: 'ssh', ssh: { host: 'studio', username: 'me' } });

    computers = [ALPHA, BETA, { ...studio, status: 'running', provider_ref: 'x' }];
    await act(() => queryClient.invalidateQueries({ queryKey: queryKeys.computers.lists() }));
    await waitFor(() => expect(screen.getByRole('button', { name: t('continue') })).toBeEnabled());
    press(t('continue'));
    await waitFor(() => expect(mock.moveComputer).toHaveBeenCalledWith('a', { computer_id: 'c' }, expect.anything()));
  });

  it('asks whether this Mac stays awake once it is added, then goes back to the choice', async () => {
    await addStudio(computer('c', 'studio', {
      kind: 'ssh', status: 'starting', provider_ref: null, ssh: { tunnel: true, helper: true, os: 'Darwin', keep_awake: null, health: null } as never,
    }));
    expect(await screen.findByTestId('keep-awake-dialog')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: i18n.t('computer.keepAwake.no') }));
    await waitFor(() => expect(screen.queryByTestId('keep-awake-dialog')).toBeNull());
    expect(await picker('studio')).toBeInTheDocument();
  });

  it('asks again for the computer already made for it, once some of it is there', async () => {
    computers = [ALPHA, BETA];
    server = move('moving', { target_kind: 'e2b', target_name: 'Beta' });
    show({ ...ALPHA, kind: 'ssh', move: server });
    await screen.findByText(t('moving'));
    server = { ...server, phase: 'failed', error: { code: 'unknown', message: 'It stopped.', workspace_name: null } };
    await screen.findByText('It stopped.', undefined, { timeout: 3000 });
    press(t('tryAgain'));
    await waitFor(() => expect(mock.moveComputer).toHaveBeenCalledWith('a', { computer_id: 'b' }, expect.anything()));
  });

  it('stays, and says so, when a cancel fails', async () => {
    const onClose = vi.fn();
    server = move('ready', { report: report() });
    mock.cancelComputerMove.mockRejectedValueOnce(refusal({ code: 'x', message: 'Not now.' }));
    show({ ...ALPHA, move: server }, { onClose });
    await screen.findByText(t('saved'));
    press(i18n.t('common.cancel'));
    expect(await screen.findByText('Not now.')).toBeInTheDocument();
    expect(mock.cancelComputerMove).toHaveBeenCalledWith('a', 'm1');
    expect(onClose).not.toHaveBeenCalled();
  });

  it('starts from the choices again after a move that ended before it opened', async () => {
    server = move('failed', { error: { code: 'unknown', message: 'Old news', workspace_name: null } });
    show({ ...ALPHA, move: server });
    expect(await picker('Beta')).toBeInTheDocument();
    expect(screen.queryByText('Old news')).toBeNull();
  });
});

describe('ComputerMoveOutcomes', () => {
  const poll = async (next: ComputerMove) => {
    server = next;
    await act(async () => { await new Promise((r) => setTimeout(r, 1700)); });
  };

  it('tells an ending once, however many are mounted', async () => {
    server = move('moving');
    const rows = [{ ...ALPHA, move: move('moving') }, BETA];
    renderWithProviders(<><ComputerMoveOutcomes computers={rows} /><ComputerMoveOutcomes computers={rows} /></>);
    await waitFor(() => expect(mock.getComputerMove).toHaveBeenCalled());
    await poll(move('done'));
    expect(toast).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledWith({ title: i18n.t('workspace.move.done', { computer: 'Beta' }), description: 'Alpha' });
  });

  it('tells of a report that came back a second time', async () => {
    server = move('ready', { report: report() });
    const rows = [{ ...ALPHA, move: move('ready') }, BETA];
    const { queryClient } = renderWithProviders(<ComputerMoveOutcomes computers={rows} />);
    await waitFor(() => expect(toast).toHaveBeenCalledTimes(1));
    server = move('moving');
    await act(() => queryClient.refetchQueries());
    await poll(move('ready', { report: report({ unsaved_count: 1 }) }));
    expect(toast).toHaveBeenCalledTimes(2);
  });

  it('tells an ending that came while no page here could', async () => {
    server = move('moving');
    const first = renderWithProviders(<ComputerMoveOutcomes computers={[{ ...ALPHA, move: move('moving') }, BETA]} />);
    await waitFor(() => expect(mock.getComputerMove).toHaveBeenCalled());
    first.unmount();
    server = move('done');
    renderWithProviders(<ComputerMoveOutcomes computers={[{ ...ALPHA, move: move('done') }, BETA]} />);
    await waitFor(() => expect(toast).toHaveBeenCalledTimes(1));
  });

  it('leaves it to the dialog that shows it', async () => {
    server = move('moving');
    const row = { ...ALPHA, move: move('moving') };
    renderWithProviders(<><ComputerMoveOutcomes computers={[row, BETA]} /><MoveComputerDialog computer={row} onClose={vi.fn()} /></>);
    await screen.findByText(t('moving'));
    await poll(move('failed', { error: { code: 'start_failed', message: 'It did not start.', workspace_name: null } }));
    expect(screen.getByText('It did not start.')).toBeInTheDocument();
    expect(toast).not.toHaveBeenCalled();
  });
});
