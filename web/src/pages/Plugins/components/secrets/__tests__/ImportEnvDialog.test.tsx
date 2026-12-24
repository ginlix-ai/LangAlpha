import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import type { QueryClient } from '@tanstack/react-query';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';
import i18n from '@/i18n';
import { queryKeys } from '@/lib/queryKeys';
import type { UserVaultSecret } from '@/pages/ChatAgent/utils/api';
import { SecretsManager } from '../SecretsManager';

/**
 * Plugins → Secrets → Import .env, opened from the page's header: the text
 * goes to a dry run, the names it holds are listed for the user to pick from
 * (never a value), and the import sends the text with the names left out.
 */

const vault = vi.hoisted(() => ({
  previewUserVaultImport: vi.fn(),
  importUserVaultSecrets: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api/userVault', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api/userVault')>()),
  ...vault,
}));

const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));

const ENV = 'GITHUB_TOKEN=ghp_s3cret\nALPHA_KEY=alpha-v4lue\nOPENAI_API_KEY=sk-v4lue\nEMPTY=\n';
const PREVIEW = {
  secrets: [
    { name: 'ALPHA_KEY', exists: false },
    { name: 'GITHUB_TOKEN', exists: true },
    { name: 'OPENAI_API_KEY', exists: false },
  ],
  skipped: [{ name: 'EMPTY', reason: 'no_value' }],
  remaining_slots: 10,
};

const secret = (name: string): UserVaultSecret => ({
  user_vault_secret_id: `uvs-${name}`,
  name,
  description: '',
  masked_value: 'ghp-…9f21',
  created_at: '2026-01-01T00:00:00Z',
  updated_at: '2026-01-01T00:00:00Z',
});

/** A client holding the vault and MCP reads unobserved, so a test can see whether an import read them again. */
function clientWithReads() {
  const queryClient = createTestQueryClient();
  for (const key of [queryKeys.userVault.secrets(), queryKeys.mcp.all]) {
    queryClient.setQueryDefaults(key, { gcTime: Infinity });
    queryClient.setQueryData(key, {});
  }
  return queryClient;
}
const invalidated = (queryClient: QueryClient, key: readonly unknown[]) => queryClient.getQueryState(key)?.isInvalidated;

function renderPage(queryClient = createTestQueryClient(), onReveal = vi.fn()) {
  return renderWithProviders(
    <SecretsManager
      secrets={[secret('GITHUB_TOKEN')]}
      maxSecrets={20}
      blueprints={[]}
      readers={undefined}
      deepLink={null}
      onDeepLinkConsumed={() => {}}
      onCreate={vi.fn()}
      onUpdate={vi.fn()}
      onDelete={vi.fn()}
      onReveal={onReveal}
    />,
    { queryClient },
  );
}

const dialog = () => screen.findByTestId('import-env-dialog');

async function openAndPaste(text = ENV) {
  fireEvent.click(screen.getByRole('button', { name: 'Import .env' }));
  const box = await dialog();
  fireEvent.change(within(box).getByLabelText('Or paste its contents'), { target: { value: text } });
  return box;
}

beforeEach(() => {
  vault.previewUserVaultImport.mockReset();
  vault.importUserVaultSecrets.mockReset();
  toast.mockReset();
});

afterEach(async () => {
  await act(() => i18n.changeLanguage('en-US'));
});

describe('Import .env', () => {
  it('previews the names, imports all but those unchecked, and closes', async () => {
    vault.previewUserVaultImport.mockResolvedValue(PREVIEW);
    vault.importUserVaultSecrets.mockResolvedValue({ created: ['ALPHA_KEY'], replaced: ['GITHUB_TOKEN'], skipped: [] });
    const queryClient = clientWithReads();
    renderPage(queryClient);

    const box = await openAndPaste();
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    expect(await within(box).findByRole('heading', { name: 'Import 3 keys?' })).toBeInTheDocument();
    expect(vault.previewUserVaultImport).toHaveBeenCalledWith(ENV);

    // Replacements first, under their warning; every name checked; no value shown.
    const replacing = within(box).getByTestId('secret-import-replacing');
    expect(within(replacing).getByText('Replaces the value already saved')).toBeInTheDocument();
    expect(within(replacing).getByRole('checkbox', { name: 'GITHUB_TOKEN' })).toBeChecked();
    const added = within(box).getByTestId('secret-import-new');
    expect(within(added).getAllByRole('checkbox').map((c) => c.closest('label')?.textContent)).toEqual(['ALPHA_KEY', 'OPENAI_API_KEY']);
    expect(within(box).getByTestId('secret-import-skipped').textContent).toBe('Not imported: EMPTY (no value)');
    for (const value of ['ghp_s3cret', 'alpha-v4lue', 'sk-v4lue']) expect(box.textContent).not.toContain(value);

    fireEvent.click(within(box).getByRole('checkbox', { name: 'OPENAI_API_KEY' }));
    fireEvent.click(within(box).getByRole('button', { name: 'Import 2 keys' }));

    await waitFor(() => expect(screen.queryByTestId('import-env-dialog')).not.toBeInTheDocument());
    // It may replace only the saved key the preview showed.
    expect(vault.importUserVaultSecrets).toHaveBeenCalledWith(ENV, ['ALPHA_KEY', 'GITHUB_TOKEN'], ['GITHUB_TOKEN']);
    expect(toast).toHaveBeenCalledWith({ description: 'Imported 2 keys' });
    expect(invalidated(queryClient, queryKeys.userVault.secrets())).toBe(true);
    expect(invalidated(queryClient, queryKeys.mcp.all)).toBe(true);
    // The text reached the two calls and nothing the app keeps.
    const kept = JSON.stringify([
      queryClient.getQueryCache().getAll().map((q) => [q.queryKey, q.state]),
      queryClient.getMutationCache().getAll().map((m) => m.state),
    ]);
    expect(kept).not.toContain('ghp_s3cret');

    // Opened again, it starts empty.
    fireEvent.click(screen.getByRole('button', { name: 'Import .env' }));
    const again = await dialog();
    expect((within(again).getByLabelText('Or paste its contents') as HTMLTextAreaElement).value).toBe('');
  });

  it('reads the text again when a key was saved elsewhere since the preview, and imports it only as a replacement', async () => {
    vault.previewUserVaultImport
      .mockResolvedValueOnce(PREVIEW)
      .mockResolvedValueOnce({
        ...PREVIEW,
        secrets: PREVIEW.secrets.map((s) => (s.name === 'ALPHA_KEY' ? { ...s, exists: true } : s)),
      });
    vault.importUserVaultSecrets
      .mockRejectedValueOnce({
        response: {
          status: 409,
          data: { detail: { code: 'secret_taken', message: 'Saved since you looked, so this would replace them: ALPHA_KEY', names: ['ALPHA_KEY'] } },
        },
      })
      .mockResolvedValueOnce({ created: [], replaced: ['ALPHA_KEY', 'GITHUB_TOKEN'], skipped: [] });
    renderPage();
    const box = await openAndPaste();
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    fireEvent.click(await within(box).findByRole('checkbox', { name: 'OPENAI_API_KEY' }));
    fireEvent.click(within(box).getByRole('button', { name: 'Import 2 keys' }));

    // The same text previewed again: ALPHA_KEY now listed as a replacement, said why, the untick kept.
    expect(await within(box).findByTestId('import-env-taken')).toHaveTextContent(
      'ALPHA_KEY was saved somewhere else meanwhile. Importing now replaces it.',
    );
    expect(vault.previewUserVaultImport).toHaveBeenLastCalledWith(ENV);
    expect(within(within(box).getByTestId('secret-import-replacing')).getByRole('checkbox', { name: 'ALPHA_KEY' })).toBeChecked();
    expect(within(box).getByRole('checkbox', { name: 'OPENAI_API_KEY' })).not.toBeChecked();
    expect(within(box).queryByRole('alert')).not.toBeInTheDocument();
    expect(toast).not.toHaveBeenCalled();

    await act(() => i18n.changeLanguage('zh-CN'));
    expect(within(box).getByTestId('import-env-taken').textContent).toBe('在此期间，ALPHA_KEY 已在别处保存，现在导入会替换已保存的值。');
    await act(() => i18n.changeLanguage('en-US'));

    fireEvent.click(within(box).getByRole('button', { name: 'Import 2 keys' }));
    await waitFor(() => expect(screen.queryByTestId('import-env-dialog')).not.toBeInTheDocument());
    expect(vault.importUserVaultSecrets).toHaveBeenLastCalledWith(ENV, ['ALPHA_KEY', 'GITHUB_TOKEN'], ['ALPHA_KEY', 'GITHUB_TOKEN']);
  });

  it('drops a revealed value the import replaced, so the row never shows the old one', async () => {
    vault.previewUserVaultImport.mockResolvedValue(PREVIEW);
    vault.importUserVaultSecrets.mockResolvedValue({ created: [], replaced: ['GITHUB_TOKEN'], skipped: [] });
    renderPage(createTestQueryClient(), vi.fn().mockResolvedValue('ghp_old-plaintext'));
    fireEvent.click(screen.getByRole('button', { name: 'Reveal value' }));
    expect(await screen.findByText('ghp_old-plaintext')).toBeInTheDocument();

    const box = await openAndPaste();
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    fireEvent.click(await within(box).findByRole('button', { name: 'Import 3 keys' }));

    await waitFor(() => expect(screen.queryByTestId('import-env-dialog')).not.toBeInTheDocument());
    expect(screen.queryByText('ghp_old-plaintext')).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Reveal value' })).toBeInTheDocument();
  });

  it('an import that finishes after its dialog closed leaves a dialog opened since open', async () => {
    vault.previewUserVaultImport.mockResolvedValue(PREVIEW);
    let finish!: (result: unknown) => void;
    vault.importUserVaultSecrets.mockReturnValue(new Promise((resolve) => (finish = resolve)));
    renderPage();

    const first = await openAndPaste();
    fireEvent.click(within(first).getByRole('button', { name: 'Continue' }));
    fireEvent.click(await within(first).findByRole('button', { name: 'Import 3 keys' }));
    fireEvent.keyDown(first, { key: 'Escape' });
    await waitFor(() => expect(screen.queryByTestId('import-env-dialog')).not.toBeInTheDocument());

    const second = await openAndPaste('OTHER_KEY=1');
    await act(async () => finish({ created: ['ALPHA_KEY'], replaced: [], skipped: [] }));

    expect(toast).toHaveBeenCalledWith({ description: 'Imported 1 key' });
    expect(screen.getByTestId('import-env-dialog')).toBe(second);
    expect(within(second).getByLabelText('Or paste its contents')).toHaveValue('OTHER_KEY=1');
  });

  it('says the vault is full in its own words, not the server\'s, reads the list again and stays open', async () => {
    vault.previewUserVaultImport.mockResolvedValue(PREVIEW);
    vault.importUserVaultSecrets.mockRejectedValue({
      response: {
        status: 409,
        data: { detail: { code: 'secret_limit', message: 'Only 1 more secret fits; the user can delete some in the app.', max: 20, remaining_slots: 1 } },
      },
    });
    const queryClient = clientWithReads();
    renderPage(queryClient);
    const box = await openAndPaste();
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    fireEvent.click(await within(box).findByRole('button', { name: 'Import 3 keys' }));

    const alert = await within(box).findByRole('alert');
    expect(alert).toHaveTextContent('Secrets has room for 1 more new key. Uncheck some to continue.');
    expect(alert).not.toHaveTextContent('the user can delete');
    expect(screen.getByTestId('import-env-dialog')).toBeInTheDocument();
    expect(within(box).getByRole('button', { name: 'Import 3 keys' })).toBeEnabled();
    expect(toast).not.toHaveBeenCalled();
    // The list it was checked against may be stale; MCP rows are untouched.
    expect(invalidated(queryClient, queryKeys.userVault.secrets())).toBe(true);
    expect(invalidated(queryClient, queryKeys.mcp.all)).toBe(false);
  });

  it('holds the import while the new keys checked are more than the vault has room for', async () => {
    vault.previewUserVaultImport.mockResolvedValue({ ...PREVIEW, remaining_slots: 1 });
    renderPage();
    const box = await openAndPaste();
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    const submit = await within(box).findByRole('button', { name: 'Import 3 keys' });
    expect(submit).toBeDisabled();
    expect(within(box).getByTestId('import-env-no-room')).toHaveTextContent('Secrets has room for 1 more new key.');
    fireEvent.click(within(box).getByRole('checkbox', { name: 'ALPHA_KEY' }));
    expect(within(box).queryByTestId('import-env-no-room')).not.toBeInTheDocument();
    expect(within(box).getByRole('button', { name: 'Import 2 keys' })).toBeEnabled();
  });

  it('says when the text holds no keys, with the lines it left out', async () => {
    vault.previewUserVaultImport.mockRejectedValue({
      response: {
        status: 400,
        data: { detail: { code: 'nothing_to_import', message: 'Nothing to import', skipped: [{ name: '2FA', reason: 'invalid_name' }] } },
      },
    });
    renderPage();
    const box = await openAndPaste('2FA=x\n');
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    const alert = await within(box).findByRole('alert');
    expect(alert).toHaveTextContent('No keys found in this file.');
    expect(alert).toHaveTextContent('Not imported: 2FA (invalid name)');
    expect(within(box).getByRole('button', { name: 'Continue' })).toBeInTheDocument();
  });

  it('words every reason a line is left out, and names a line or the capped rest in the language shown', async () => {
    vault.previewUserVaultImport.mockResolvedValue({
      ...PREVIEW,
      skipped: [
        { name: 'line 3', reason: 'unparsed' },
        { name: 'PATH', reason: 'reserved_name' },
        { name: 'GITHUB_TOKEN', reason: 'already_saved' },
        { name: 'line 9', reason: 'invalid_name' },
        { name: 'NEWER', reason: 'some_newer_reason' },
        { name: '12 more', reason: 'omitted' },
      ],
    });
    renderPage();
    const box = await openAndPaste();
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    const skipped = await within(box).findByTestId('secret-import-skipped');
    expect(skipped.textContent).toBe(
      "Not imported: line 3 (couldn't be read), PATH (reserved name), GITHUB_TOKEN (already saved), line 9 (invalid name), NEWER (some_newer_reason), 12 more",
    );

    await act(() => i18n.changeLanguage('zh-CN'));
    expect(within(box).getByTestId('secret-import-skipped').textContent).toBe(
      '未导入：第 3 行（无法解析）、PATH（保留名称）、GITHUB_TOKEN（已保存）、第 9 行（名称无效）、NEWER（some_newer_reason）、另有 12 项',
    );
  });

  it('refuses text past 256 KB without sending it', async () => {
    renderPage();
    const box = await openAndPaste(`BIG=${'x'.repeat(256 * 1024)}`);
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    expect(await within(box).findByRole('alert')).toHaveTextContent('This is larger than 256 KB');
    expect(vault.previewUserVaultImport).not.toHaveBeenCalled();
  });

  it('previews a picked file at once, naming it, and never puts its text in the box', async () => {
    let answer: (preview: typeof PREVIEW) => void = () => {};
    vault.previewUserVaultImport.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    renderPage();
    const box = await openAndPaste('TYPED=1\n');
    const file = new File([ENV], '.env.local', { type: '' });
    fireEvent.change(within(box).getByTestId('import-env-file'), { target: { files: [file] } });
    await waitFor(() => expect(vault.previewUserVaultImport).toHaveBeenCalledWith(ENV));
    // While the preview loads, the box holds neither the file nor what was typed.
    expect((within(box).getByLabelText('Or paste its contents') as HTMLTextAreaElement).value).toBe('');
    expect(box.textContent).not.toContain('ghp_s3cret');

    answer(PREVIEW);
    expect(await within(box).findByText('From “.env.local”. Values aren\'t shown.')).toBeInTheDocument();
    // Back leaves an empty box: the file's text was never on screen.
    fireEvent.click(within(box).getByRole('button', { name: 'Back' }));
    expect((within(box).getByLabelText('Or paste its contents') as HTMLTextAreaElement).value).toBe('');
  });

  it('holds the dialog while a picked file is read, so text pasted meanwhile is not previewed and then replaced', async () => {
    vault.previewUserVaultImport.mockResolvedValue(PREVIEW);
    renderPage();
    const box = await openAndPaste('TYPED=1\n');
    let finish!: (text: string) => void;
    const file = new File([ENV], '.env.local', { type: '' });
    file.text = () => new Promise((resolve) => (finish = resolve));
    fireEvent.change(within(box).getByTestId('import-env-file'), { target: { files: [file] } });

    expect(within(box).getByRole('button', { name: 'Continue' })).toBeDisabled();
    expect(vault.previewUserVaultImport).not.toHaveBeenCalled();

    await act(async () => finish(ENV));
    await waitFor(() => expect(vault.previewUserVaultImport).toHaveBeenCalledWith(ENV));
    expect(vault.previewUserVaultImport).toHaveBeenCalledTimes(1);
  });

  it('says so when a picked file cannot be read, and stays open', async () => {
    renderPage();
    const box = await openAndPaste('');
    const file = new File([ENV], '.env', { type: '' });
    file.text = () => Promise.reject(new DOMException('gone', 'NotReadableError'));
    fireEvent.change(within(box).getByTestId('import-env-file'), { target: { files: [file] } });

    expect(
      await within(box).findByText("This couldn't be read as a .env file. Check that it's text and under 256 KB."),
    ).toBeInTheDocument();
    expect(vault.previewUserVaultImport).not.toHaveBeenCalled();
    expect(within(box).getByRole('button', { name: /Choose/ })).toBeEnabled();
  });

  it('goes back to the text as typed', async () => {
    vault.previewUserVaultImport.mockResolvedValue(PREVIEW);
    renderPage();
    const box = await openAndPaste();
    fireEvent.click(within(box).getByRole('button', { name: 'Continue' }));
    fireEvent.click(await within(box).findByRole('button', { name: 'Back' }));
    expect((within(box).getByLabelText('Or paste its contents') as HTMLTextAreaElement).value).toBe(ENV);
  });
});
