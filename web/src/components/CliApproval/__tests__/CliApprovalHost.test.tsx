/**
 * The approval dialog the agent's command requests open on every page: what
 * each request says, who it names, how an answer goes out, and what happens
 * to the queue behind it.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { Route, Routes, useLocation } from 'react-router';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import type { CliApproval } from '@/api/cliApprovals';

const api = vi.hoisted(() => ({
  getPendingCliApprovals: vi.fn(),
  decideCliApproval: vi.fn(),
  submitCliApprovalSecret: vi.fn(),
}));
vi.mock('@/api/cliApprovals', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/cliApprovals')>()),
  ...api,
}));

const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));

const approveAlways = vi.hoisted(() => vi.fn((then: () => void) => then()));
vi.mock('@/hooks/useAutoApprove', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useAutoApprove')>();
  return { AUTO_APPROVE: actual.AUTO_APPROVE, useApproveAlways: () => ({ approveAlways, saving: false }) };
});

import { CliApprovalHost } from '../CliApprovalHost';

let seq = 0;
function approval(over: Partial<CliApproval> = {}): CliApproval {
  seq += 1;
  return {
    approval_id: `ap-${seq}`,
    status: 'pending',
    action: 'workspace_delete',
    target: { id: 'w-1', name: 'Research' },
    details: { delete_files: false },
    requester: {
      kind: 'chief_of_staff',
      thread_id: 't-1',
      thread_title: 'Morning brief',
      workspace_id: null,
      workspace_name: null,
      computer_name: null,
    },
    created_at: new Date().toISOString(),
    expires_at: new Date(Date.now() + 5 * 60_000).toISOString(),
    ...over,
  } as CliApproval;
}

function requester(over: Partial<CliApproval['requester']>): CliApproval['requester'] {
  return { kind: 'chief_of_staff', thread_id: null, thread_title: null, workspace_id: null, workspace_name: null, computer_name: null, ...over };
}

function Where() {
  return <div data-testid="where">{useLocation().pathname}</div>;
}

function renderHost(queryClient = createTestQueryClient()) {
  return renderWithProviders(
    <>
      <CliApprovalHost />
      <Routes>
        <Route path="*" element={<Where />} />
      </Routes>
    </>,
    { queryClient },
  );
}

// The dialog is lazy, so its first render waits on a cold module load.
const LOAD = { timeout: 5000 };
const dialog = () => screen.findByRole('dialog', {}, LOAD);
/** The description's text, with the thread link's text joined in. */
const sentence = async () => (await dialog()).querySelector('[data-slot="dialog-desc"]')?.textContent;

beforeEach(() => {
  api.getPendingCliApprovals.mockReset();
  api.decideCliApproval.mockReset();
  api.decideCliApproval.mockResolvedValue(undefined);
  api.submitCliApprovalSecret.mockReset();
  api.submitCliApprovalSecret.mockResolvedValue({ delivered: true });
  toast.mockReset();
  approveAlways.mockClear();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('CliApprovalHost: what each request says', () => {
  it.each<[string, Partial<CliApproval>, string, string]>([
    [
      'thread_delete',
      { action: 'thread_delete', target: { id: 't-9', name: 'Old notes' }, details: {} },
      'Delete thread “Old notes”?',
      'Your Chief of Staff asked in “Morning brief” to delete this thread.',
    ],
    [
      'workspace_delete with its files',
      { action: 'workspace_delete', details: { delete_files: true } },
      'Delete workspace “Research”?',
      'Your Chief of Staff asked in “Morning brief” to delete this workspace, its threads and its files.',
    ],
    [
      'workspace_delete keeping its files',
      { action: 'workspace_delete', details: { delete_files: false } },
      'Delete workspace “Research”?',
      'Your Chief of Staff asked in “Morning brief” to delete this workspace and its threads.',
    ],
    [
      'workspace_create on a computer',
      {
        action: 'workspace_create',
        target: { id: null, name: 'NVDA' },
        details: { computer_id: 'c-2', computer_name: 'My Mac', description: 'Track Nvidia' },
      },
      'Create workspace “NVDA”?',
      'Your Chief of Staff asked in “Morning brief” to create this workspace on “My Mac”.',
    ],
    [
      'automation_delete',
      { action: 'automation_delete', target: { id: 'a-1', name: 'Daily digest' }, details: {} },
      'Delete automation “Daily digest”?',
      'Your Chief of Staff asked in “Morning brief” to delete this automation.',
    ],
    [
      'computer_remove with its workspaces',
      {
        action: 'computer_remove',
        target: { id: 'c-1', name: 'Old box' },
        details: { remove_key: false, delete_files: false, delete_workspaces: ['w-1'], delete_workspace_names: ['Research'] },
      },
      'Remove computer “Old box”?',
      'Your Chief of Staff asked in “Morning brief” to remove this computer and delete the workspaces on it.',
    ],
    [
      'an unnamed target',
      { action: 'thread_delete', target: { id: 't-9', name: null }, details: {} },
      'Delete this thread?',
      'Your Chief of Staff asked in “Morning brief” to delete this thread.',
    ],
  ])('%s', async (_name, over, title, body) => {
    api.getPendingCliApprovals.mockResolvedValue([approval(over)]);
    renderHost();
    expect(await screen.findByRole('heading', { name: title }, LOAD)).toBeInTheDocument();
    expect(await sentence()).toBe(body);
  });

  it.each<[string, CliApproval['requester'], string]>([
    ['the Chief of Staff outside a thread', requester({ kind: 'chief_of_staff' }), 'Your Chief of Staff asked to delete this workspace and its threads.'],
    [
      'an analyst in its workspace and thread',
      requester({ kind: 'analyst', workspace_id: 'w-2', workspace_name: 'NVDA', thread_id: 't-2', thread_title: 'Q3 prep' }),
      'The analyst in “NVDA” asked in “Q3 prep” to delete this workspace and its threads.',
    ],
    ['an analyst with no workspace named', requester({ kind: 'analyst' }), 'An analyst asked to delete this workspace and its threads.'],
    ['a command on a named computer', requester({ kind: 'command', computer_name: 'My Mac' }), 'A command on “My Mac” asked to delete this workspace and its threads.'],
    [
      'a command from a thread',
      requester({ kind: 'command', computer_name: 'My Mac', thread_id: 't-3', thread_title: 'Cleanup' }),
      'A command from “Cleanup” on “My Mac” asked to delete this workspace and its threads.',
    ],
    ['a command on no named computer', requester({ kind: 'command' }), 'A command on one of your computers asked to delete this workspace and its threads.'],
  ])('names %s', async (_name, who, body) => {
    api.getPendingCliApprovals.mockResolvedValue([approval({ requester: who })]);
    renderHost();
    expect(await sentence()).toBe(body);
  });

  it('says what else a computer removal takes, and that it cannot be undone', async () => {
    api.getPendingCliApprovals.mockResolvedValue([
      approval({
        action: 'computer_remove',
        target: { id: 'c-1', name: 'Box' },
        details: { delete_files: true, remove_key: true, delete_workspaces: [], delete_workspace_names: [] },
      }),
    ]);
    renderHost();
    const box = await dialog();
    expect(within(box).getByText("LangAlpha's files on the machine are deleted too.")).toBeInTheDocument();
    expect(within(box).getByText('Our key is removed from ~/.ssh/authorized_keys too.')).toBeInTheDocument();
    expect(within(box).getByText("This can't be undone.")).toBeInTheDocument();
    expect(within(box).getByRole('button', { name: 'Remove' })).toHaveAttribute('data-variant', 'destructive');
  });

  it('opens the thread that asked', async () => {
    api.getPendingCliApprovals.mockResolvedValue([approval()]);
    renderHost();
    fireEvent.click(await screen.findByRole('link', { name: '“Morning brief”' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-1');
  });
});

describe('CliApprovalHost: requests that start work on another computer', () => {
  const analyst = requester({ kind: 'analyst', workspace_id: 'w-2', workspace_name: 'NVDA', thread_id: 't-2', thread_title: 'Earnings prep' });
  const message = 'Pull the latest guidance.\nThen compare it with last quarter.';
  const prompt = 'Summarize overnight moves in my holdings.';

  it.each<[string, Partial<CliApproval>, string, string, string | null, string]>([
    [
      'a message to a thread',
      {
        action: 'thread_send',
        target: { id: 't-5', name: 'Q3 prep' },
        details: { kind: 'send', message_preview: message, workspace_name: 'AMD', computer_name: 'Laptop', in_home: false },
      },
      'Send a message to “Q3 prep”?',
      'The analyst in “NVDA” asked in “Earnings prep” to send a message to this thread on “Laptop”.',
      message,
      'Send',
    ],
    [
      'a retry, to an unnamed thread on no named computer',
      {
        action: 'thread_send',
        target: { id: 't-5', name: null },
        details: { kind: 'retry', message_preview: null, workspace_name: null, computer_name: null, in_home: true },
      },
      'Retry the failed turn in this thread?',
      "The analyst in “NVDA” asked in “Earnings prep” to run this thread's failed turn again.",
      null,
      'Retry',
    ],
    [
      'a new thread in a workspace',
      {
        action: 'thread_create',
        target: { id: 'w-3', name: 'AMD' },
        details: { message_preview: message, workspace_name: 'AMD', computer_name: 'Laptop', in_home: false },
      },
      'Start a thread in “AMD”?',
      'The analyst in “NVDA” asked in “Earnings prep” to start a thread in this workspace on “Laptop”.',
      message,
      'Start',
    ],
    [
      'a new thread in Home',
      {
        action: 'thread_create',
        target: { id: 'w-home', name: null },
        details: { message_preview: message, workspace_name: null, computer_name: 'Laptop', in_home: true },
      },
      'Start a thread with your Chief of Staff?',
      'The analyst in “NVDA” asked in “Earnings prep” to start a thread with your Chief of Staff on “Laptop”.',
      message,
      'Start',
    ],
    [
      'a new automation',
      {
        action: 'automation_change',
        target: { id: null, name: 'Morning brief' },
        details: { kind: 'create', automation_name: 'Morning brief', prompt_preview: prompt, workspace_name: 'AMD', computer_name: 'Laptop', in_home: false },
      },
      'Create automation “Morning brief”?',
      'The analyst in “NVDA” asked in “Earnings prep” to create this automation, which runs in “AMD” on “Laptop”.',
      prompt,
      'Create',
    ],
    [
      'a change to an automation in Home',
      {
        action: 'automation_change',
        target: { id: 'a-1', name: 'Morning brief' },
        details: { kind: 'edit', automation_name: 'Morning brief', prompt_preview: prompt, workspace_name: null, computer_name: 'Laptop', in_home: true },
      },
      'Change automation “Morning brief”?',
      'The analyst in “NVDA” asked in “Earnings prep” to change this automation, which runs with your Chief of Staff on “Laptop”.',
      prompt,
      'Save',
    ],
    [
      'a run of an automation',
      {
        action: 'automation_change',
        target: { id: 'a-1', name: 'Morning brief' },
        details: { kind: 'trigger', automation_name: 'Morning brief', prompt_preview: null, workspace_name: 'AMD', computer_name: 'Laptop', in_home: false },
      },
      'Run automation “Morning brief”?',
      'The analyst in “NVDA” asked in “Earnings prep” to run this automation now, in “AMD” on “Laptop”.',
      null,
      'Run',
    ],
  ])('%s', async (_name, over, title, body, preview, label) => {
    api.getPendingCliApprovals.mockResolvedValue([approval({ ...over, requester: analyst })]);
    renderHost();
    expect(await screen.findByRole('heading', { name: title }, LOAD)).toBeInTheDocument();
    expect(await sentence()).toBe(body);
    const box = await dialog();
    if (preview) expect(within(box).getByTestId('cli-approval-preview').textContent).toBe(preview);
    else expect(within(box).queryByTestId('cli-approval-preview')).not.toBeInTheDocument();
    expect(within(box).getByRole('button', { name: label })).toHaveAttribute('data-variant', 'default');
    expect(within(box).queryByText("This can't be undone.")).not.toBeInTheDocument();
    expect(within(box).queryByRole('button', { name: 'Always allow' })).not.toBeInTheDocument();
  });
});

describe('CliApprovalHost: answering', () => {
  it('approves, closing at once', async () => {
    api.getPendingCliApprovals.mockResolvedValueOnce([approval({ approval_id: 'ap-a' })]).mockResolvedValue([]);
    renderHost();
    const remove = within(await dialog()).getByRole('button', { name: 'Delete' });
    expect(remove).toHaveAttribute('data-variant', 'destructive');
    fireEvent.click(remove);
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(api.decideCliApproval).toHaveBeenCalledWith('ap-a', true);
  });

  it('declines', async () => {
    api.getPendingCliApprovals.mockResolvedValueOnce([approval({ approval_id: 'ap-d' })]).mockResolvedValue([]);
    renderHost();
    const decline = within(await dialog()).getByRole('button', { name: 'Decline' });
    expect(decline).toHaveFocus();
    fireEvent.click(decline);
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(api.decideCliApproval).toHaveBeenCalledWith('ap-d', false);
  });

  it('puts an action this version does not know as a plain question that can still be answered', async () => {
    const future = approval({ approval_id: 'ap-new', action: 'drive_purge_all', target: { id: 'x', name: 'Everything' }, details: {} } as unknown as Partial<CliApproval>);
    api.getPendingCliApprovals.mockResolvedValueOnce([future]).mockResolvedValue([]);
    renderHost();
    const shown = await dialog();
    expect(within(shown).getByRole('heading').textContent).toBe('Allow “Everything”?');
    expect(await sentence()).toBe('Your Chief of Staff asked in “Morning brief” to do something this version of the app cannot describe. Reload the page to see what it is.');
    fireEvent.click(within(shown).getByRole('button', { name: 'Allow' }));
    await waitFor(() => expect(api.decideCliApproval).toHaveBeenCalledWith('ap-new', true));
  });

  it('creates a workspace, or creates it and every later one', async () => {
    api.getPendingCliApprovals.mockResolvedValue([
      approval({
        approval_id: 'ap-c',
        action: 'workspace_create',
        target: { id: null, name: 'NVDA' },
        details: { description: 'Track Nvidia', computer_id: null, computer_name: null },
      }),
    ]);
    renderHost();
    const box = await dialog();
    expect(within(box).getByText('Track Nvidia')).toBeInTheDocument();
    expect(within(box).queryByText("This can't be undone.")).not.toBeInTheDocument();
    expect(within(box).getByRole('button', { name: 'Create' })).toHaveAttribute('data-variant', 'default');
    fireEvent.click(within(box).getByRole('button', { name: 'Always allow' }));
    expect(approveAlways).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(api.decideCliApproval).toHaveBeenCalledWith('ap-c', true));
  });

  it('brings a failed answer back with a toast', async () => {
    api.getPendingCliApprovals.mockResolvedValue([approval({ approval_id: 'ap-f' })]);
    api.decideCliApproval.mockRejectedValueOnce({ response: { status: 500, data: {} } });
    renderHost();
    fireEvent.click(within(await dialog()).getByRole('button', { name: 'Delete' }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith(expect.objectContaining({ variant: 'destructive' })));
    expect(await dialog()).toHaveAttribute('data-cli-approval', 'ap-f');
  });

  it('reads the list again, with no toast, when it was answered elsewhere', async () => {
    api.getPendingCliApprovals.mockResolvedValueOnce([approval({ approval_id: 'ap-x' })]).mockResolvedValue([]);
    api.decideCliApproval.mockRejectedValueOnce({ response: { status: 409, data: { detail: { type: 'approval_decided' } } } });
    renderHost();
    fireEvent.click(within(await dialog()).getByRole('button', { name: 'Delete' }));
    await waitFor(() => expect(api.getPendingCliApprovals).toHaveBeenCalledTimes(2));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(toast).not.toHaveBeenCalled();
  });

  it('closed without an answer, sends none and stays closed', async () => {
    api.getPendingCliApprovals.mockResolvedValue([approval()]);
    renderHost();
    fireEvent.keyDown(await dialog(), { key: 'Escape' });
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(api.decideCliApproval).not.toHaveBeenCalled();
  });
});

describe('CliApprovalHost: the queue', () => {
  it('shows the oldest first with how many wait behind it, then the next', async () => {
    api.getPendingCliApprovals.mockResolvedValue([
      approval({ approval_id: 'ap-1', target: { id: 'w-1', name: 'First' } }),
      approval({ approval_id: 'ap-2', target: { id: 'w-2', name: 'Second' } }),
      approval({ approval_id: 'ap-3', target: { id: 'w-3', name: 'Third' } }),
    ]);
    renderHost();
    expect(await screen.findByRole('heading', { name: 'Delete workspace “First”?' })).toBeInTheDocument();
    expect(screen.getByTestId('cli-approval-more')).toHaveTextContent('+2 more waiting');
    fireEvent.click(screen.getByRole('button', { name: 'Decline' }));
    expect(await screen.findByRole('heading', { name: 'Delete workspace “Second”?' })).toBeInTheDocument();
    expect(screen.getByTestId('cli-approval-more')).toHaveTextContent('+1 more waiting');
  });

  it('counts down to the expiry and leaves once the server no longer lists it', async () => {
    api.getPendingCliApprovals
      .mockResolvedValueOnce([
        approval({ approval_id: 'ap-soon', expires_at: new Date(Date.now() + 1_500).toISOString() }),
      ])
      .mockResolvedValue([]);
    renderHost();
    expect(await screen.findByTestId('cli-approval-expiry')).toHaveTextContent(/^Expires in 0:0[12]$/);
    expect(screen.queryByTestId('cli-approval-more')).not.toBeInTheDocument();
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument(), { timeout: 3_000 });
  });

  it('shows minutes and seconds left', async () => {
    api.getPendingCliApprovals.mockResolvedValue([approval({ expires_at: new Date(Date.now() + 90_000).toISOString() })]);
    renderHost();
    expect(await screen.findByTestId('cli-approval-expiry')).toHaveTextContent('Expires in 1:30');
  });

  it('keeps a request the server still lists though this clock says it expired', async () => {
    // A browser clock ahead of the server's must not hide what still waits.
    api.getPendingCliApprovals.mockResolvedValue([approval({ expires_at: new Date(Date.now() - 1_000).toISOString() })]);
    renderHost();
    expect(await screen.findByTestId('cli-approval-expiry')).toHaveTextContent('Expires in 0:00');
    await waitFor(() => expect(api.getPendingCliApprovals).toHaveBeenCalledTimes(2));
    expect(screen.getByRole('dialog')).toBeInTheDocument();
  });
});

describe('CliApprovalHost: secrets', () => {
  const command = requester({ kind: 'command', computer_name: 'My Mac', thread_id: 't-3', thread_title: 'Release' });
  function secretRequest(over: Partial<{ approval_id: string; name: string; exists: boolean; description: string; reason: string }> = {}) {
    const { approval_id = 'ap-s', name = 'GITHUB_TOKEN', exists = false, description = 'GitHub PAT for the deploy script', reason = 'To push the release tag' } = over;
    return approval({
      approval_id,
      action: 'secret_request',
      target: { name, exists },
      details: { description, reason },
      requester: command,
    });
  }
  const field = () => screen.getByTestId('cli-approval-secret-value') as HTMLInputElement;
  const SECRET = 'ghp_s3cret';

  it('asks for the value: who asked and why, the name, what it is for, the field focused', async () => {
    api.getPendingCliApprovals.mockResolvedValue([secretRequest()]);
    renderHost();
    expect(await screen.findByRole('heading', { name: 'Add secret “GITHUB_TOKEN”?' }, LOAD)).toBeInTheDocument();
    expect(await sentence()).toBe('A command from “Release” on “My Mac” asked to add this secret to Secrets.');
    const box = await dialog();
    expect(within(box).getByTestId('cli-approval-preview').textContent).toBe('To push the release tag');
    expect(within(box).getByText('GitHub PAT for the deploy script')).toBeInTheDocument();
    const input = within(box).getByLabelText('GITHUB_TOKEN');
    expect(input).toHaveAttribute('type', 'password');
    expect(input).toHaveAttribute('autocomplete', 'off');
    await waitFor(() => expect(input).toHaveFocus());
    expect(within(box).queryByText('This replaces the value saved now.')).not.toBeInTheDocument();
    expect(
      within(box).getByText('Code on any of your computers can read this value. Save it only if you expected this request.'),
    ).toBeInTheDocument();
  });

  it('says when the value replaces one saved now', async () => {
    api.getPendingCliApprovals.mockResolvedValue([secretRequest({ exists: true })]);
    renderHost();
    expect(await screen.findByRole('heading', { name: 'Replace secret “GITHUB_TOKEN”?' }, LOAD)).toBeInTheDocument();
    expect(within(await dialog()).getByText('This replaces the value saved now.')).toBeInTheDocument();
  });

  it('saves the value to its route on Enter, closes and reads the vault again', async () => {
    api.getPendingCliApprovals.mockResolvedValueOnce([secretRequest()]).mockResolvedValue([]);
    const queryClient = createTestQueryClient();
    // Read before, and kept unobserved, so the save can be seen to read them again.
    for (const key of [queryKeys.userVault.secrets(), queryKeys.mcp.all]) {
      queryClient.setQueryDefaults(key, { gcTime: Infinity });
      queryClient.setQueryData(key, {});
    }
    renderHost(queryClient);
    const box = await dialog();
    const save = within(box).getByRole('button', { name: 'Save' });
    expect(save).toBeDisabled();
    fireEvent.change(field(), { target: { value: '   ' } });
    expect(save).toBeDisabled();
    fireEvent.change(field(), { target: { value: SECRET } });
    expect(save).toBeEnabled();
    fireEvent.submit(field().closest('form')!);
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(api.submitCliApprovalSecret).toHaveBeenCalledWith('ap-s', SECRET, false);
    expect(api.decideCliApproval).not.toHaveBeenCalled();
    expect(queryClient.getQueryState(queryKeys.userVault.secrets())?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.mcp.all)?.isInvalidated).toBe(true);
    // The value reached the route and nothing else the app keeps.
    const kept = JSON.stringify([
      queryClient.getQueryCache().getAll().map((q) => q.state),
      queryClient.getMutationCache().getAll().map((m) => m.state),
    ]);
    expect(kept).not.toContain(SECRET);
    expect(toast).not.toHaveBeenCalled();
  });

  it('keeps a request dismissed since a save started hidden when that save settles late', async () => {
    const a = secretRequest({ approval_id: 'ap-a', name: 'KEY_A' });
    const c = secretRequest({ approval_id: 'ap-c', name: 'KEY_C' });
    // Only A waits as its save starts; C arrives while the save is in flight,
    // so the save's own render never listed it.
    api.getPendingCliApprovals.mockResolvedValue([a]);
    let settle!: (v: { delivered: boolean }) => void;
    api.submitCliApprovalSecret.mockReturnValueOnce(new Promise((resolve) => (settle = resolve)));
    const queryClient = createTestQueryClient();
    renderHost(queryClient);
    expect(await screen.findByRole('heading', { name: 'Add secret “KEY_A”?' }, LOAD)).toBeInTheDocument();
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.submit(field().closest('form')!);
    await waitFor(() => expect(api.submitCliApprovalSecret).toHaveBeenCalledWith('ap-a', SECRET, false));

    api.getPendingCliApprovals.mockResolvedValue([a, c]);
    await act(() => queryClient.invalidateQueries({ queryKey: queryKeys.cliApprovals.pending() }));

    // A is closed while its save is in flight, so C shows; C is closed unanswered.
    fireEvent.keyDown(await dialog(), { key: 'Escape' });
    expect(await screen.findByRole('heading', { name: 'Add secret “KEY_C”?' }, LOAD)).toBeInTheDocument();
    fireEvent.keyDown(await dialog(), { key: 'Escape' });
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());

    const reads = api.getPendingCliApprovals.mock.calls.length;
    await act(async () => settle({ delivered: true }));
    await waitFor(() => expect(api.getPendingCliApprovals.mock.calls.length).toBeGreaterThan(reads));
    await new Promise((r) => setTimeout(r, 50));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('says when the value was saved but the request had ended, so the agent was not told', async () => {
    api.getPendingCliApprovals.mockResolvedValueOnce([secretRequest()]).mockResolvedValue([]);
    api.submitCliApprovalSecret.mockResolvedValueOnce({ delivered: false });
    renderHost();
    await dialog();
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(toast).toHaveBeenCalledWith({ description: "Saved. The request had already ended, so the agent wasn't told." });
  });

  it('declines through the decision route, sending no value', async () => {
    api.getPendingCliApprovals.mockResolvedValueOnce([secretRequest({ approval_id: 'ap-no' })]).mockResolvedValue([]);
    renderHost();
    const box = await dialog();
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.click(within(box).getByRole('button', { name: 'Decline' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(api.decideCliApproval).toHaveBeenCalledWith('ap-no', false);
    expect(api.submitCliApprovalSecret).not.toHaveBeenCalled();
  });

  it('drops the typed value when it closes, so the next request starts empty', async () => {
    api.getPendingCliApprovals.mockResolvedValue([
      secretRequest({ approval_id: 'ap-1', name: 'FIRST_KEY' }),
      secretRequest({ approval_id: 'ap-2', name: 'SECOND_KEY' }),
    ]);
    renderHost();
    await screen.findByRole('heading', { name: 'Add secret “FIRST_KEY”?' }, LOAD);
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.keyDown(await dialog(), { key: 'Escape' });
    expect(await screen.findByRole('heading', { name: 'Add secret “SECOND_KEY”?' })).toBeInTheDocument();
    expect(field().value).toBe('');
    expect(screen.queryByDisplayValue(SECRET)).not.toBeInTheDocument();
    expect(api.submitCliApprovalSecret).not.toHaveBeenCalled();
  });

  // Nothing was saved, so the dialog closing must not read as a save.
  it.each<[string, { status: number; data: unknown }]>([
    ['answered elsewhere (409)', { status: 409, data: { detail: { type: 'approval_decided' } } }],
    ['run out (404)', { status: 404, data: { detail: 'Not found' } }],
  ])('closes and says the key was not saved when the request was %s', async (_label, response) => {
    api.getPendingCliApprovals.mockResolvedValueOnce([secretRequest()]).mockResolvedValue([]);
    api.submitCliApprovalSecret.mockRejectedValueOnce({ response });
    renderHost();
    await dialog();
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(api.getPendingCliApprovals).toHaveBeenCalledTimes(2);
    expect(toast).toHaveBeenCalledWith({
      variant: 'destructive',
      description: "This request is no longer waiting, so the key wasn't saved.",
    });
  });

  it('says the vault is full and keeps the dialog open', async () => {
    api.getPendingCliApprovals.mockResolvedValue([secretRequest()]);
    api.submitCliApprovalSecret.mockRejectedValueOnce({
      response: { status: 409, data: { detail: { type: 'secret_limit', message: 'Secret limit reached', max: 50 } } },
    });
    renderHost();
    await dialog();
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith({
        variant: 'destructive',
        description: 'Secrets holds 50 of 50. Delete a key you no longer use, then save this one.',
      }),
    );
    expect(await dialog()).toHaveAttribute('data-cli-approval', 'ap-s');
    expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled();
  });

  it('puts a deletion as an ordinary question', async () => {
    api.getPendingCliApprovals
      .mockResolvedValueOnce([approval({ approval_id: 'ap-del', action: 'secret_delete', target: { name: 'OLD_KEY' }, details: {}, requester: command })])
      .mockResolvedValue([]);
    renderHost();
    expect(await screen.findByRole('heading', { name: 'Delete secret “OLD_KEY”?' }, LOAD)).toBeInTheDocument();
    expect(await sentence()).toBe('A command from “Release” on “My Mac” asked to delete this secret.');
    const box = await dialog();
    expect(within(box).getByText("This can't be undone.")).toBeInTheDocument();
    expect(within(box).queryByTestId('cli-approval-secret-value')).not.toBeInTheDocument();
    const remove = within(box).getByRole('button', { name: 'Delete' });
    expect(remove).toHaveAttribute('data-variant', 'destructive');
    fireEvent.click(remove);
    await waitFor(() => expect(api.decideCliApproval).toHaveBeenCalledWith('ap-del', true));
  });

  function secretImport(over: Partial<{ secrets: { name: string; exists: boolean }[]; source: string; reason: string; skipped: { name: string; reason: string }[] }> = {}) {
    const {
      secrets = [
        { name: 'ALPHA_KEY', exists: false },
        { name: 'GITHUB_TOKEN', exists: true },
        { name: 'OPENAI_API_KEY', exists: false },
      ],
      source = '/home/workspace/proj/.env',
      reason = 'To run the backtest',
      skipped = [],
    } = over;
    return approval({ approval_id: 'ap-imp', action: 'secret_import', target: { secrets }, details: { source, reason, skipped }, requester: command } as Partial<CliApproval>);
  }

  it('puts an import as a plain question: the file, who asked and why, replacements first', async () => {
    api.getPendingCliApprovals.mockResolvedValueOnce([secretImport()]).mockResolvedValue([]);
    renderHost();
    expect(await screen.findByRole('heading', { name: 'Import 3 secrets from “.env”?' }, LOAD)).toBeInTheDocument();
    expect(await sentence()).toBe('A command from “Release” on “My Mac” asked to import these secrets into Secrets.');
    const box = await dialog();
    expect(within(box).getByTestId('cli-approval-import-source').textContent).toBe('/home/workspace/proj/.env');
    expect(within(box).getByTestId('cli-approval-preview').textContent).toBe('To run the backtest');
    // The replacement is listed first, under its warning; the new ones after.
    const replacing = within(box).getByTestId('secret-import-replacing');
    expect(within(replacing).getByText('Replaces the value already saved')).toBeInTheDocument();
    expect(within(replacing).getAllByRole('listitem').map((li) => li.textContent)).toEqual(['GITHUB_TOKEN']);
    const added = within(box).getByTestId('secret-import-new');
    expect(within(added).getByText('New')).toBeInTheDocument();
    expect(within(added).getAllByRole('listitem').map((li) => li.textContent)).toEqual(['ALPHA_KEY', 'OPENAI_API_KEY']);
    expect(replacing.compareDocumentPosition(added) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(within(box).queryByRole('checkbox')).not.toBeInTheDocument();
    expect(within(box).queryByTestId('secret-import-skipped')).not.toBeInTheDocument();
    expect(
      within(box).getByText(
        'These values come from a file on the computer, which the agent can write. Code on any of your computers can read them.',
      ),
    ).toBeInTheDocument();
    expect(within(box).queryByTestId('cli-approval-secret-value')).not.toBeInTheDocument();
    await waitFor(() => expect(within(box).getByRole('button', { name: 'Decline' })).toHaveFocus());
    fireEvent.click(within(box).getByRole('button', { name: 'Import' }));
    await waitFor(() => expect(api.decideCliApproval).toHaveBeenCalledWith('ap-imp', true));
    expect(api.submitCliApprovalSecret).not.toHaveBeenCalled();
  });

  it('says which lines an import leaves out, and declines', async () => {
    api.getPendingCliApprovals
      .mockResolvedValueOnce([
        secretImport({
          secrets: [{ name: 'ONLY_KEY', exists: false }],
          source: '',
          skipped: [
            { name: 'EMPTY', reason: 'no_value' },
            { name: '1BAD', reason: 'invalid_name' },
            { name: 'line 7', reason: 'unparsed' },
            { name: 'PATH', reason: 'reserved_name' },
            { name: 'GITHUB_TOKEN', reason: 'already_saved' },
            { name: '12 more', reason: 'omitted' },
          ],
        }),
      ])
      .mockResolvedValue([]);
    renderHost();
    expect(await screen.findByRole('heading', { name: 'Import 1 secret?' }, LOAD)).toBeInTheDocument();
    const box = await dialog();
    expect(within(box).queryByTestId('cli-approval-import-source')).not.toBeInTheDocument();
    expect(within(box).queryByTestId('secret-import-replacing')).not.toBeInTheDocument();
    expect(within(box).getByTestId('secret-import-skipped').textContent).toBe(
      "Not imported: EMPTY (no value), 1BAD (invalid name), line 7 (couldn't be read), PATH (reserved name), GITHUB_TOKEN (already saved), 12 more",
    );
    fireEvent.click(within(box).getByRole('button', { name: 'Decline' }));
    await waitFor(() => expect(api.decideCliApproval).toHaveBeenCalledWith('ap-imp', false));
  });
});
