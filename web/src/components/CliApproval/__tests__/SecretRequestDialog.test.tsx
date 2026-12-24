/**
 * A request for a secret whose name was saved elsewhere after the dialog
 * opened: the save says whether the user saw a replacement, and a refusal
 * turns the dialog into one, keeping the value typed.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';
import i18n from '@/i18n';
import type { CliApproval } from '@/api/cliApprovals';

const api = vi.hoisted(() => ({ submitCliApprovalSecret: vi.fn() }));
vi.mock('@/api/cliApprovals', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/cliApprovals')>()),
  ...api,
}));

const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));

import SecretRequestDialog from '../SecretRequestDialog';

type SecretRequest = Extract<CliApproval, { action: 'secret_request' }>;

function request(exists: boolean): SecretRequest {
  return {
    approval_id: 'ap-s',
    status: 'pending',
    action: 'secret_request',
    target: { name: 'GITHUB_TOKEN', exists },
    details: { description: 'GitHub PAT', reason: 'To push the tag' },
    requester: { kind: 'command', thread_id: null, thread_title: null, workspace_id: null, workspace_name: null, computer_name: 'My Mac' },
    created_at: new Date().toISOString(),
    expires_at: new Date(Date.now() + 5 * 60_000).toISOString(),
  };
}

const SECRET = 'ghp_s3cret';
const TAKEN = {
  response: {
    status: 409,
    data: { detail: { type: 'secret_taken', message: 'Saved since you looked, so this would replace them: GITHUB_TOKEN', names: ['GITHUB_TOKEN'] } },
  },
};

function renderDialog(approval: SecretRequest, queryClient = createTestQueryClient()) {
  const onAnswered = vi.fn();
  renderWithProviders(
    <SecretRequestDialog approval={approval} more={0} now={Date.now()} onDismiss={vi.fn()} onDecline={vi.fn()} onAnswered={onAnswered} />,
    { queryClient },
  );
  return { onAnswered, queryClient };
}

const field = () => screen.getByTestId('cli-approval-secret-value') as HTMLInputElement;

beforeEach(() => {
  api.submitCliApprovalSecret.mockReset();
  toast.mockReset();
});

afterEach(async () => {
  await act(() => i18n.changeLanguage('en-US'));
});

describe('SecretRequestDialog', () => {
  it('sends whether it showed a replacement', async () => {
    api.submitCliApprovalSecret.mockResolvedValue({ delivered: true });
    const { onAnswered } = renderDialog(request(true));
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(onAnswered).toHaveBeenCalled());
    expect(api.submitCliApprovalSecret).toHaveBeenCalledWith('ap-s', SECRET, true);
  });

  it('turns into a replacement when the name was saved elsewhere meanwhile, and replaces only on the next save', async () => {
    api.submitCliApprovalSecret.mockRejectedValueOnce(TAKEN).mockResolvedValueOnce({ delivered: true });
    const { onAnswered, queryClient } = renderDialog(request(false));
    expect(screen.getByRole('heading', { name: 'Add secret “GITHUB_TOKEN”?' })).toBeInTheDocument();
    fireEvent.change(field(), { target: { value: SECRET } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));

    const box = screen.getByRole('dialog');
    expect(await within(box).findByRole('alert')).toHaveTextContent(
      '“GITHUB_TOKEN” was saved somewhere else while this was open. Saving now replaces it.',
    );
    expect(api.submitCliApprovalSecret).toHaveBeenCalledWith('ap-s', SECRET, false);
    // Still open, reading as a replacement, with the value kept; no toast, nothing closed.
    expect(within(box).getByRole('heading', { name: 'Replace secret “GITHUB_TOKEN”?' })).toBeInTheDocument();
    expect(within(box).getByText('This replaces the value saved now.')).toBeInTheDocument();
    expect(field().value).toBe(SECRET);
    expect(onAnswered).not.toHaveBeenCalled();
    expect(toast).not.toHaveBeenCalled();

    await act(() => i18n.changeLanguage('zh-CN'));
    expect(within(box).getByRole('alert').textContent).toBe('在此期间，“GITHUB_TOKEN”已在别处保存，现在保存会替换它。');
    await act(() => i18n.changeLanguage('en-US'));

    fireEvent.click(within(box).getByRole('button', { name: 'Save' }));
    await waitFor(() => expect(onAnswered).toHaveBeenCalled());
    expect(api.submitCliApprovalSecret).toHaveBeenLastCalledWith('ap-s', SECRET, true);
    // The value went to the route and into nothing the app keeps.
    expect(JSON.stringify(queryClient.getMutationCache().getAll().map((m) => m.state))).not.toContain(SECRET);
  });
});
