/**
 * Adding a machine over SSH, through the New computer dialog: the pairing
 * command by default, the address by hand as the way around it, and the one
 * summary both end on.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';
import type { ComputerProviderOption, SshPairingStatus, SshProbeResult } from '@/types/api';

vi.mock('@/config/hostMode', () => ({
  HOST_MODE: 'oss',
  isPlatformMode: false,
  APP_ENTRY_PATH: '/',
}));

vi.mock('../../utils/api', () => ({
  getComputerProviders: vi.fn(),
  // Read only where this Mac is offered, which it never is here.
  getComputers: vi.fn(),
  getWorkspaceQuota: vi.fn(async () => ({ performance: null, max: null, always_on: null })),
  createSshPairing: vi.fn(),
  getSshPairing: vi.fn(),
  connectSshPairing: vi.fn(),
  probeSsh: vi.fn(),
  getSshKey: vi.fn(),
}));

import {
  connectSshPairing,
  createSshPairing,
  getComputerProviders,
  getComputers,
  getSshKey,
  getSshPairing,
  probeSsh,
} from '../../utils/api';
import CreateComputerDialog from '../CreateComputerDialog';

const claudeCode = vi.hoisted(() => ({ enabled: true }));
vi.mock('@/hooks/useClaudeCode', () => ({ useClaudeCodeStatus: () => ({ enabled: claudeCode.enabled }) }));

const mockProviders = getComputerProviders as Mock;
const mockMint = createSshPairing as Mock;
const mockStatus = getSshPairing as Mock;
const mockConnect = connectSshPairing as Mock;
const mockProbe = probeSsh as Mock;
const mockKey = getSshKey as Mock;
const mockComputers = getComputers as Mock;

const DAYTONA_AND_SSH: ComputerProviderOption[] = [
  { kind: 'daytona', is_default: true, allowed: null, default_name: 'Cloud computer' },
  { kind: 'ssh', is_default: false, allowed: null, default_name: 'SSH computer' },
];

const pairing = (token: string) => ({
  token,
  command: `echo 'url = "https://app.example.com/api/v1/computers/ssh/pairings/${token}/script"' | curl -fsSL -K - | sh`,
  script_url: `https://app.example.com/api/v1/computers/ssh/pairings/${token}/script`,
  expires_at: '2026-10-18T12:15:00Z',
});

const probe = (over: Partial<SshProbeResult> = {}): SshProbeResult => ({
  host_key: 'ssh-ed25519 AAAAC3Nz', fingerprint: 'SHA256:abc123', os: 'linux', arch: 'x86_64',
  distro: 'Ubuntu 24.04', home: '/home/me', shell: '/bin/bash', is_root: false, has_sudo: true,
  disk_free_bytes: null, supported: true, problems: [], suggested_root_dir: '/home/me/langalpha',
  hostname: 'devbox', helper: false, ...over,
});

const MACHINE = { username: 'me', hostname: 'devbox', os: 'Linux', addresses: ['198.51.100.7', '10.0.0.4'] };

const status = (over: Partial<SshPairingStatus>): SshPairingStatus => ({
  status: 'waiting', expires_at: '2026-10-18T12:15:00Z', machine: null, target: null, probe: null, error: null, ...over,
});

const READY = status({
  status: 'ready',
  machine: MACHINE,
  target: { host: '198.51.100.7', port: 22, username: 'me' },
  probe: probe(),
});

/** Shaped as the API client rejects. */
function apiError(code: number, detail: unknown) {
  return Object.assign(new Error(`Request failed with status code ${code}`), { response: { status: code, data: { detail } } });
}

function open(onSubmit = vi.fn()) {
  renderWithProviders(<CreateComputerDialog onClose={() => {}} onSubmit={onSubmit} busy={false} error={null} />);
  return onSubmit;
}

async function pickSsh(user: ReturnType<typeof userEvent.setup>) {
  await user.click(await screen.findByRole('radio', { name: /^Your machine \(SSH\)/ }));
}

beforeEach(() => {
  vi.clearAllMocks();
  mockProviders.mockResolvedValue({ providers: DAYTONA_AND_SSH });
  mockComputers.mockResolvedValue({ computers: [] });
  mockMint.mockResolvedValue(pairing('tok1'));
  mockStatus.mockResolvedValue(status({}));
  mockKey.mockResolvedValue({
    public_key: 'ssh-ed25519 AAAAkey langalpha',
    fingerprint: 'SHA256:key',
    authorized_keys_command: "sh -c 'mkdir -p ~/.ssh && echo key >> ~/.ssh/authorized_keys'",
  });
});

describe('pairing', () => {
  it('offers APT without standalone downloads and keeps the pairing link out of shell commands', async () => {
    const token = pairing('tok1');
    mockMint.mockResolvedValueOnce({ ...token, linux_helper_pairing_code: 'abcd1234' });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    const linux = await screen.findByRole('button', { name: 'Linux / WSL helper' });
    expect(screen.getByTestId('ssh-pairing').innerHTML).not.toContain(token.token);
    await user.click(linux);
    expect(screen.getByText('abcd1234')).toBeVisible();
    expect(screen.queryByText(/Standalone/)).toBeNull();
    expect(screen.queryByRole('link', { name: 'View script' })).toBeNull();
    expect(screen.getByText('langalpha-helper connect')).toBeVisible();
    expect(screen.getByTestId('ssh-pairing').innerHTML).not.toContain(token.token);
    await user.click(screen.getByText('On a restricted network?'));
    expect(screen.getByText(/separate trusted channel/)).toBeVisible();
    const guide = screen.getByRole('link', { name: 'Kit installation instructions' });
    expect(guide).toHaveAttribute('href', 'https://github.com/ginlix-ai/langalpha/blob/main/helper/linux.md#private-ubuntu-2204-installation-kit');
    expect(guide).toHaveAttribute('rel', 'noopener noreferrer');
    expect(screen.getByText(/WebSocket on port 443/)).toBeVisible();
    expect(screen.getByTestId('ssh-pairing').innerHTML).not.toContain(token.token);
    await user.click(screen.getByText('Install with APT'));
    const install = screen.getByText(/source_file=\$\(mktemp\)/).textContent!;
    expect(install).toContain('sha256sum -c - && printf');
    expect(install).toContain("Package: langalpha-helper:any");
    expect(install).toContain("'Package: *:any' 'Pin: origin packages.langalpha.ai' 'Pin-Priority: -1'");
    expect(install).toContain('00-langalpha-helper.pref && sudo install -m 644 "$source_file"');
    expect(install).toContain('sudo apt install langalpha-helper');
    expect(install).not.toContain(token.token);
    await user.click(screen.getByRole('button', { name: 'Show pairing link' }));
    expect(screen.getByText(token.script_url)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Hide pairing link' }));
    expect(screen.getByTestId('ssh-pairing').innerHTML).not.toContain(token.token);
  });

  it.each(['waiting', 'checking', 'tunneling'] as const)('keeps the package link while %s', async (phase) => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), linux_helper_pairing_code: 'abcd1234' });
    mockStatus.mockResolvedValue(status({ status: phase, machine: MACHINE }));
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Linux / WSL helper' }));
    expect(screen.getByText('abcd1234')).toBeVisible();
    expect(screen.queryByRole('button', { name: 'Get a new link and code' })).toBeNull();
  });

  it('replaces a failed package pairing without revealing the new link or switching methods', async () => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), linux_helper_pairing_code: 'abcd1234' })
      .mockResolvedValueOnce({ ...pairing('tok2'), linux_helper_pairing_code: 'eeee5678' });
    mockStatus.mockResolvedValueOnce(status({ status: 'failed', machine: MACHINE,
      error: { code: 'script_failed', message: 'Tunnel failed' } }));
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Linux / WSL helper' }));
    expect(await screen.findByText(/After fixing the problem/)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Show pairing link' }));
    await user.click(screen.getByRole('button', { name: 'Get a new link and code' }));
    expect(await screen.findByText('eeee5678')).toBeVisible();
    expect(screen.getByTestId('ssh-pairing').innerHTML).not.toMatch(/tok1|tok2|abcd1234/);
    await user.click(screen.getByRole('button', { name: 'Show pairing link' }));
    expect(screen.getByText(pairing('tok2').script_url)).toBeVisible();
    expect(mockStatus).toHaveBeenLastCalledWith('tok2');
  });

  const HELPER = { linux_helper_pairing_code: 'abcd1234', linux_helper_command: 'install-helper', cli_command: 'LANGALPHA_CODE=tok1 npx langalpha@latest connect' };

  it('starts on the command for a machine with Node.js and has the script beside it, on one pairing', async () => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), ...HELPER });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    expect(await screen.findByText(HELPER.cli_command)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Without Node.js' }));
    expect(screen.getByText('install-helper')).toBeVisible();
    expect(screen.getByRole('link', { name: 'View script' })).toHaveAttribute('href', pairing('tok1').script_url.replace('/script', '/linux-helper'));
    await user.click(screen.getByRole('button', { name: 'Use SSH instead' }));
    expect(screen.getByText(pairing('tok1').command)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Use the helper instead' }));
    expect(screen.getByText(HELPER.cli_command)).toBeVisible();
    expect(mockMint).toHaveBeenCalledTimes(1);
  });

  it('has the command for a Windows PC beside the ones for Linux', async () => {
    vi.spyOn(navigator, 'platform', 'get').mockReturnValue('Linux x86_64');
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), ...HELPER, windows_command: 'install-on-windows' });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    expect(await screen.findByText(HELPER.cli_command)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Windows' }));
    expect(screen.getByText('install-on-windows')).toBeVisible();
    expect(screen.getByText('Run this in PowerShell on your Windows PC')).toBeVisible();
    expect(screen.getByRole('link', { name: 'View script' })).toHaveAttribute('href', pairing('tok1').script_url.replace('/script', '/windows'));
    await user.click(screen.getByRole('button', { name: 'Linux without Node.js' }));
    expect(screen.getByText('install-helper')).toBeVisible();
  });

  it('ends the npm command on the machine it paired, for the user to add', async () => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), ...HELPER });
    mockStatus.mockResolvedValueOnce(status({})).mockResolvedValue({ ...READY, probe: probe({ helper: true }) });
    const user = userEvent.setup();
    const onSubmit = open();
    await pickSsh(user);
    await screen.findByText(HELPER.cli_command);
    expect(await screen.findByTestId('ssh-ready', {}, { timeout: 5000 })).toBeVisible();
    expect(screen.getByText('as me')).toBeVisible();
    expect(screen.queryByText(/^Host key/)).toBeNull();
    expect(mockStatus).toHaveBeenLastCalledWith('tok1');
    expect(onSubmit).not.toHaveBeenCalled();
  }, 15_000);

  it('blames neither SSH nor a port on a machine the helper connects', async () => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), ...HELPER });
    mockStatus.mockResolvedValueOnce(status({ status: 'tunneling', machine: MACHINE }))
      .mockResolvedValue({ ...status({}), status: 'failed', error: { code: 'timeout', message: 'Timed out.' } });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    expect(await screen.findByText(/checked in\. Connecting/)).toBeVisible();
    expect(await screen.findByRole('alert', {}, { timeout: 5000 })).toHaveTextContent(/awake and online/);
  }, 15_000);

  it('replaces a failed pairing when the user turns to the other way in', async () => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), ...HELPER }).mockResolvedValueOnce({ ...pairing('tok2'), ...HELPER });
    mockStatus.mockResolvedValueOnce({ ...status({}), status: 'failed', error: { code: 'unreachable', message: 'No answer.' } });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    expect(await screen.findByRole('alert')).toBeVisible();
    expect(screen.getByText(HELPER.cli_command)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Use SSH instead' }));
    expect(await screen.findByText(pairing('tok2').command)).toBeVisible();
    expect(mockMint).toHaveBeenCalledTimes(2);
  });

  it('gives a new command where one failed, as the first machine to run it keeps it', async () => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), ...HELPER })
      .mockResolvedValueOnce({ ...pairing('tok2'), ...HELPER, cli_command: HELPER.cli_command.replace('tok1', 'tok2') });
    mockStatus.mockResolvedValueOnce({ ...status({}), status: 'failed', error: null });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Get a new command' }));
    expect(await screen.findByText(HELPER.cli_command.replace('tok1', 'tok2'))).toBeVisible();
    expect(screen.queryByRole('button', { name: 'Get a new command' })).toBeNull();
  });

  it('does not bring back the command being replaced when the form is opened again', async () => {
    mockMint.mockResolvedValueOnce(pairing('tok1')).mockReturnValue(new Promise(() => {}));
    mockStatus.mockResolvedValue(READY);
    const user = userEvent.setup();
    const form = <CreateComputerDialog onClose={() => {}} onSubmit={vi.fn()} busy={false} error={null} />;
    const { unmount, queryClient } = renderWithProviders(form);
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Use a different machine' }));
    unmount();
    renderWithProviders(form, { queryClient });
    await pickSsh(user);
    expect(await screen.findByText('Getting your command...')).toBeVisible();
    expect(screen.queryByText(pairing('tok1').command)).toBeNull();
    expect(screen.queryByTestId('ssh-ready')).toBeNull();
  });

  it('has only the script where this server offers no CLI for it', async () => {
    mockMint.mockResolvedValueOnce({ ...pairing('tok1'), local_only: true, linux_helper_command: 'install-helper' });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    expect(await screen.findByText('install-helper')).toBeVisible();
    expect(screen.queryByRole('button', { name: 'With Node.js' })).toBeNull();
    expect(screen.getByText(/on the computer running/)).toBeInTheDocument();
    // The note above it sends another machine there.
    expect(screen.getByRole('button', { name: 'Set it up by hand' })).toBeVisible();
  });

  it('mints one command once SSH is picked and waits for the machine', async () => {
    const user = userEvent.setup();
    open();
    expect(await screen.findByRole('textbox', { name: /^Name/ })).toBeInTheDocument();
    expect(mockMint).not.toHaveBeenCalled();

    await pickSsh(user);

    // The machine names itself once it answers, so there is nothing to fill in yet.
    expect(screen.queryByRole('textbox', { name: /^Name/ })).toBeNull();
    expect(await screen.findByText(pairing('tok1').command)).toBeInTheDocument();
    const script = screen.getByRole('link', { name: 'View script' });
    expect(script).toHaveAttribute('href', pairing('tok1').script_url);
    expect(script).toHaveAttribute('target', '_blank');
    expect(await screen.findByText('Waiting for your machine...')).toBeInTheDocument();
    expect(mockMint).toHaveBeenCalledTimes(1);
    expect(mockStatus).toHaveBeenCalledWith('tok1');
    expect(screen.getByRole('button', { name: 'Add computer' })).toBeDisabled();
  });

  it('says who checked in while the server connects', async () => {
    mockStatus.mockResolvedValue(status({ status: 'checking', machine: MACHINE }));
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    expect(await screen.findByText('me@devbox checked in. Connecting...')).toBeInTheDocument();
  });

  it('shows the detected savings before opting in and recalculates both profiles', async () => {
    mockStatus.mockResolvedValue({ ...READY, probe: probe({
      runtime_profiles: true,
      runtime_estimate: {
        system_python: true,
        full: { download_bytes: 544577749, reuse_bytes: 430512344, matches: 58 },
        minimal: { download_bytes: 78216932, reuse_bytes: 35076390, matches: 26 },
      },
    }) });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    expect(await screen.findByText(/browser tools\. About 519 MB\./)).toBeVisible();
    await user.click(screen.getByRole('checkbox', { name: /already on this computer \(saves about 109 MB\)/ }));
    expect(screen.getByText(/About 411 MB\./)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Minimal' }));
    expect(screen.getByText(/About 33 MB\./)).toBeVisible();
    expect(screen.getByRole('checkbox', { name: /saves about 41 MB/ })).toBeChecked();
  });

  it('offers reuse only where it saves enough, and keeps it once ticked', async () => {
    mockStatus.mockResolvedValue({ ...READY, probe: probe({
      runtime_profiles: true,
      runtime_estimate: {
        system_python: false,
        full: { download_bytes: 544577749, reuse_bytes: 430512344, matches: 58 },
        minimal: { download_bytes: 78216932, reuse_bytes: 77000000, matches: 1 },
      },
    }) });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Minimal' }));
    expect(screen.queryByRole('checkbox', { name: /already on this computer/ })).toBeNull();
    await user.click(screen.getByRole('button', { name: 'Full' }));
    await user.click(screen.getByRole('checkbox', { name: /already on this computer/ }));
    await user.click(screen.getByRole('button', { name: 'Minimal' }));
    expect(screen.getByRole('checkbox', { name: /already on this computer/ })).toBeChecked();
  });

  it('defaults to Full and submits Minimal, with no word of reuse where the savings are unknown', async () => {
    mockStatus.mockResolvedValue({ ...READY, probe: probe({ runtime_profiles: true }) });
    const user = userEvent.setup();
    const submit = open();
    await pickSsh(user);
    expect(await screen.findByRole('button', { name: 'Full' })).toHaveAttribute('aria-pressed', 'true');
    expect(screen.getByText(/About 520 MB\./)).toBeVisible();
    expect(screen.queryByRole('checkbox', { name: /already on this computer/ })).toBeNull();
    await user.click(screen.getByRole('button', { name: 'Minimal' }));
    await user.click(screen.getByRole('button', { name: 'Add computer' }));
    expect(submit).toHaveBeenCalledWith(expect.objectContaining({
      ssh: expect.objectContaining({ runtime_profile: 'minimal', reuse_dependencies: false }),
    }), null);
  });

  it('shows the machine once ready and adds it with the pinned key, the prefilled name and folder', async () => {
    mockStatus.mockResolvedValue(READY);
    const user = userEvent.setup();
    const onSubmit = open();
    await pickSsh(user);

    const summary = await screen.findByTestId('ssh-ready');
    expect(within(summary).getByText('me@198.51.100.7')).toBeInTheDocument();
    expect(within(summary).getByText('Ubuntu 24.04 · x86_64 · sudo available')).toBeInTheDocument();
    // The summary has no name of its own: the top field holds the hostname, the name it gets.
    expect(within(summary).queryByRole('textbox', { name: /^Name/ })).not.toBeInTheDocument();
    const top = screen.getByRole('textbox', { name: 'Name' });
    expect(top).toHaveValue('devbox');
    expect(within(summary).getByText('Workspaces go in /home/me/langalpha.')).toBeInTheDocument();
    expect(within(summary).getByText('Host key SHA256:abc123')).toBeInTheDocument();

    // The name the field holds is the server's own, so it goes unsent: the
    // server numbers past a computer that took it meanwhile, which a name sent
    // would be refused for.
    await user.click(screen.getByRole('button', { name: 'Add computer' }));
    expect(onSubmit).toHaveBeenCalledWith({
      resource_tier: 'standard',
      kind: 'ssh',
      ssh: {
        host: '198.51.100.7', port: 22, username: 'me',
        host_key: 'ssh-ed25519 AAAAC3Nz', root_dir: '/home/me/langalpha',
      },
      files_backup: true,
    }, null);
  });

  it("says Claude Code models won't run where an organization's Claude Code policy is installed, and still adds the machine", async () => {
    claudeCode.enabled = true;
    mockStatus.mockResolvedValue({ ...READY, probe: probe({ claude_code_blocked: true }) });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    const summary = await screen.findByTestId('ssh-ready');
    expect(within(summary).getByTestId('ssh-claude-code-policy')).toHaveTextContent(
      "Your organization's Claude Code policy is installed on this computer, so Claude Code models won't run here.",
    );
    expect(screen.getByRole('button', { name: 'Add computer' })).toBeEnabled();
  });

  it.each([
    [false, true],
    [true, false],
  ] as const)("says nothing of a Claude Code policy to a user Claude Code is off for, or on a machine with none (on %s, blocked %s)", async (enabled, blocked) => {
    claudeCode.enabled = enabled;
    mockStatus.mockResolvedValue({ ...READY, probe: probe({ claude_code_blocked: blocked }) });
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await screen.findByTestId('ssh-ready');
    expect(screen.queryByTestId('ssh-claude-code-policy')).not.toBeInTheDocument();
    claudeCode.enabled = true;
  });

  it('backs up the workspace files unless the user unticks it', async () => {
    mockStatus.mockResolvedValue(READY);
    const user = userEvent.setup();
    const onSubmit = open();
    await pickSsh(user);

    const summary = await screen.findByTestId('ssh-ready');
    const backup = within(summary).getByRole('checkbox', { name: 'Back up workspace files' });
    expect(backup).toBeChecked();
    expect(backup).toHaveAccessibleDescription(/so a lost folder can be restored/);

    await user.click(backup);
    await user.click(screen.getByRole('button', { name: 'Add computer' }));
    expect(onSubmit).toHaveBeenCalledWith(expect.objectContaining({ kind: 'ssh', files_backup: false }), null);
  });

  it('sends the name and folder the user typed', async () => {
    mockStatus.mockResolvedValue(READY);
    const user = userEvent.setup();
    const onSubmit = open();
    await pickSsh(user);

    const summary = await screen.findByTestId('ssh-ready');
    await user.type(screen.getByRole('textbox', { name: /^Name/ }), 'Lab box');
    await user.click(within(summary).getByRole('button', { name: 'Change' }));
    const folder = within(summary).getByRole('textbox', { name: 'Folder' });
    expect(folder).toHaveFocus();
    expect(folder).toHaveValue('/home/me/langalpha');
    await user.clear(folder);
    await user.type(folder, '/srv/agent');

    await user.click(screen.getByRole('button', { name: 'Add computer' }));
    expect(onSubmit).toHaveBeenCalledWith(expect.objectContaining({
      name: 'Lab box',
      ssh: expect.objectContaining({ root_dir: '/srv/agent' }),
    }), null);
  });

  it('offers to take over a folder another computer marked, and sends the one it named', async () => {
    mockStatus.mockResolvedValue(READY);
    const user = userEvent.setup();
    const onSubmit = vi.fn();
    renderWithProviders(
      <CreateComputerDialog
        onClose={() => {}}
        onSubmit={onSubmit}
        busy={false}
        error="/home/me/langalpha on devbox is the folder of a LangAlpha computer this account does not have."
        takeOver="dd44d9d0ddb144d6b135d767eaecc5b7"
      />,
    );
    await pickSsh(user);
    await screen.findByTestId('ssh-ready');

    await user.click(screen.getByRole('button', { name: 'Take over this folder' }));
    expect(onSubmit).toHaveBeenCalledWith(expect.objectContaining({
      ssh: expect.objectContaining({
        root_dir: '/home/me/langalpha',
        take_over: 'dd44d9d0ddb144d6b135d767eaecc5b7',
      }),
    }), null);
  });

  it('offers no take-over for any other refusal', async () => {
    mockStatus.mockResolvedValue(READY);
    const user = userEvent.setup();
    renderWithProviders(
      <CreateComputerDialog onClose={() => {}} onSubmit={vi.fn()} busy={false} error="/home/me/langalpha on devbox already holds files." />,
    );
    await pickSsh(user);
    await screen.findByTestId('ssh-ready');

    expect(screen.getByRole('alert')).toHaveTextContent('already holds files');
    expect(screen.queryByRole('button', { name: 'Take over this folder' })).not.toBeInTheDocument();
  });

  it('starts a new pairing for a different machine', async () => {
    mockMint.mockResolvedValueOnce(pairing('tok1')).mockResolvedValueOnce(pairing('tok2'));
    mockStatus.mockImplementation(async (token: string) => (token === 'tok1' ? READY : status({})));
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await screen.findByTestId('ssh-ready');

    await user.click(screen.getByRole('button', { name: 'Use a different machine' }));

    expect(screen.getByTestId('ssh-pairing')).toHaveFocus();
    expect(await screen.findByText(pairing('tok2').command)).toBeInTheDocument();
    expect(screen.queryByText(pairing('tok1').command)).not.toBeInTheDocument();
    expect(await screen.findByText('Waiting for your machine...')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Add computer' })).toBeDisabled();
  });

  it('offers the address the machine reported when the server could not reach it, and connects there', async () => {
    mockStatus.mockResolvedValue(status({
      status: 'failed',
      machine: MACHINE,
      error: { code: 'unreachable', message: 'No answer on 198.51.100.7:22.' },
    }));
    mockConnect.mockResolvedValue(status({
      status: 'ready',
      machine: MACHINE,
      target: { host: '198.51.100.7', port: 2222, username: 'me' },
      probe: probe(),
    }));
    const user = userEvent.setup();
    open();
    await pickSsh(user);

    expect(await screen.findByText('We could not reach your machine over SSH. It must accept SSH from the internet.')).toBeInTheDocument();
    const field = screen.getByRole('textbox', { name: 'Host or SSH command' });
    expect(field).toHaveValue('me@198.51.100.7');

    await user.type(field, ':2222');
    await user.click(screen.getByRole('button', { name: 'Connect' }));

    expect(mockConnect).toHaveBeenCalledWith('tok1', { host: '198.51.100.7', port: 2222 });
    expect(await screen.findByText('me@198.51.100.7:2222')).toBeInTheDocument();
  });

  it.each(['key_line_refused', 'key_type_refused'])('offers no address when the machine itself refused the key: %s', async (code) => {
    mockStatus.mockResolvedValue(status({
      status: 'failed',
      machine: MACHINE,
      error: { code, message: 'The machine refused the key line.' },
    }));
    open();
    await pickSsh(userEvent.setup());

    expect(await screen.findByText('The machine refused the key line.')).toBeInTheDocument();
    expect(screen.queryByRole('textbox', { name: 'Host or SSH command' })).not.toBeInTheDocument();
  });

  it('keeps the login the command ran as', async () => {
    mockStatus.mockResolvedValue(status({
      status: 'failed',
      machine: MACHINE,
      error: { code: 'timeout', message: 'Timed out.' },
    }));
    const user = userEvent.setup();
    open();
    await pickSsh(user);

    const field = await screen.findByRole('textbox', { name: 'Host or SSH command' });
    await user.clear(field);
    await user.type(field, 'root@198.51.100.7');
    await user.click(screen.getByRole('button', { name: 'Connect' }));

    expect(await screen.findByText('The command ran as me. To use another login, run it as that user.')).toHaveAttribute('role', 'alert');
    expect(mockConnect).not.toHaveBeenCalled();
  });

  it('replaces an expired pairing without a word', async () => {
    mockMint.mockResolvedValueOnce(pairing('tok1')).mockResolvedValueOnce(pairing('tok2'));
    mockStatus.mockImplementation(async (token: string) => {
      if (token === 'tok1') throw apiError(404, 'This command has expired.');
      return status({});
    });
    const user = userEvent.setup();
    open();
    await pickSsh(user);

    expect(await screen.findByText(pairing('tok2').command)).toBeInTheDocument();
    expect(mockMint).toHaveBeenCalledTimes(2);
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('falls back to setting it up by hand when no pairing can be had', async () => {
    mockMint.mockRejectedValue(apiError(503, 'SSH keys cannot be stored on this server.'));
    const user = userEvent.setup();
    open();
    await pickSsh(user);

    expect(await screen.findByText('The one-line command is not available on this server, so set it up by hand.')).toBeInTheDocument();
    expect(screen.getByRole('textbox', { name: 'Host or SSH command' })).toBeInTheDocument();
  });
});

describe('the SSH computer cap', () => {
  const LIMIT = { code: 'ssh_computer_limit', message: 'server words', limit: 2 };

  it('says why on a refused pairing, in place of the generic note', async () => {
    mockMint.mockRejectedValue(apiError(409, LIMIT));
    const user = userEvent.setup();
    open();
    await pickSsh(user);

    expect(await screen.findByText('You can have up to 2 SSH computers. Remove one to add another.')).toBeInTheDocument();
    expect(screen.queryByText(/one-line command is not available/)).not.toBeInTheDocument();
  });

  it('says why on a refused probe', async () => {
    mockMint.mockRejectedValue(apiError(503, 'SSH keys cannot be stored on this server.'));
    mockProbe.mockRejectedValue(apiError(409, LIMIT));
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.type(await screen.findByRole('textbox', { name: 'Host or SSH command' }), 'me@198.51.100.7');
    await user.click(screen.getByRole('button', { name: 'Connect' }));

    expect(await screen.findByText('You can have up to 2 SSH computers. Remove one to add another.')).toBeInTheDocument();
  });
});

describe('by hand', () => {
  it('asks for the user, shows the key step on a refusal, and adds the machine once it connects', async () => {
    mockProbe
      .mockRejectedValueOnce(apiError(422, { code: 'auth_failed', message: 'Permission denied (publickey).' }))
      .mockResolvedValueOnce(probe({ hostname: '', is_root: true }));
    const user = userEvent.setup();
    const onSubmit = open();
    await pickSsh(user);

    await user.click(await screen.findByRole('button', { name: 'Set it up by hand' }));
    const field = screen.getByRole('textbox', { name: 'Host or SSH command' });
    expect(field).toHaveFocus();
    // No key step before the first Connect.
    expect(screen.queryByTestId('ssh-key-step')).not.toBeInTheDocument();

    await user.type(field, '203.0.113.10{Enter}');
    expect(await screen.findByText('Include the user, like ubuntu@203.0.113.10.')).toBeInTheDocument();
    expect(mockProbe).not.toHaveBeenCalled();

    await user.clear(field);
    await user.type(field, 'ssh -p 2222 me@203.0.113.10');
    await user.click(screen.getByRole('button', { name: 'Connect' }));

    expect(mockProbe).toHaveBeenCalledWith({ host: '203.0.113.10', port: 2222, username: 'me' }, { computerId: null });
    expect(await screen.findByText("Our key isn't on me@203.0.113.10 yet. Run this there as me, then Connect again:")).toBeInTheDocument();
    expect(await screen.findByText("sh -c 'mkdir -p ~/.ssh && echo key >> ~/.ssh/authorized_keys'")).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Connect' }));
    const summary = await screen.findByTestId('ssh-ready');
    expect(within(summary).getByText('me@203.0.113.10:2222')).toBeInTheDocument();
    expect(within(summary).getByText('Connecting as root.')).toBeInTheDocument();
    // No hostname: the name falls back to the host.
    expect(screen.getByRole('textbox', { name: /^Name/ })).toHaveValue('203.0.113.10');

    // The server falls back to the host the same way, so no name is sent.
    await user.click(screen.getByRole('button', { name: 'Add computer' }));
    expect(onSubmit).toHaveBeenCalledWith(expect.objectContaining({
      ssh: expect.objectContaining({ host: '203.0.113.10', port: 2222, username: 'me' }),
    }), null);
    expect(onSubmit.mock.calls[0][0]).not.toHaveProperty('name');
  });

  it('goes back to the form with the address kept when the user picks a different machine', async () => {
    mockProbe.mockResolvedValue(probe());
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Set it up by hand' }));
    await user.type(screen.getByRole('textbox', { name: 'Host or SSH command' }), 'me@box.example.com{Enter}');
    await screen.findByTestId('ssh-ready');

    await user.click(screen.getByRole('button', { name: 'Use a different machine' }));

    const field = screen.getByRole('textbox', { name: 'Host or SSH command' });
    expect(field).toHaveValue('me@box.example.com');
    expect(field).toHaveFocus();
    expect(screen.getByRole('button', { name: 'Add computer' })).toBeDisabled();
  });

  it('blocks an unsupported machine', async () => {
    mockProbe.mockResolvedValue(probe({ supported: false, problems: ['No /bin/bash on this machine.'] }));
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Set it up by hand' }));
    await user.type(screen.getByRole('textbox', { name: 'Host or SSH command' }), 'me@box.example.com{Enter}');

    expect(await screen.findByText('This machine is not supported.')).toBeInTheDocument();
    expect(screen.getByText('No /bin/bash on this machine.')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Add computer' })).toBeDisabled();
  });

  it('says why when the machine refused before it could be probed', async () => {
    mockProbe.mockRejectedValue(apiError(422, { code: 'unsupported', message: 'me@box.example.com could not run bash.' }));
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Set it up by hand' }));
    await user.type(screen.getByRole('textbox', { name: 'Host or SSH command' }), 'me@box.example.com{Enter}');

    expect(await screen.findByText('me@box.example.com could not run bash.')).toBeInTheDocument();
  });

  it('returns to the one-line command', async () => {
    const user = userEvent.setup();
    open();
    await pickSsh(user);
    await user.click(await screen.findByRole('button', { name: 'Set it up by hand' }));
    await user.click(screen.getByRole('button', { name: 'Use the one-line command instead' }));

    expect(screen.getByTestId('ssh-pairing')).toHaveFocus();
    expect(screen.getByText(pairing('tok1').command)).toBeInTheDocument();
    // The pairing minted on the way in is kept, not replaced.
    await waitFor(() => expect(mockMint).toHaveBeenCalledTimes(1));
  });
});


describe('the name it gets', () => {
  it('numbers the hostname past a computer that has it, and follows the source until the user types', async () => {
    mockStatus.mockResolvedValue(READY);
    mockComputers.mockResolvedValue({ computers: [{ computer_id: 'c1', name: 'DevBox' }, { computer_id: 'c2', name: 'Cloud computer' }] });
    const user = userEvent.setup();
    open();
    const field = await screen.findByRole('textbox', { name: 'Name' });
    await waitFor(() => expect(field).toHaveValue('Cloud computer 2'));

    await pickSsh(user);
    await screen.findByTestId('ssh-ready');
    expect(screen.getByRole('textbox', { name: 'Name' })).toHaveValue('devbox 2');
  });

  it('sends a typed name, and none once the field is cleared', async () => {
    mockStatus.mockResolvedValue(READY);
    const user = userEvent.setup();
    const onSubmit = open();
    await pickSsh(user);
    await screen.findByTestId('ssh-ready');
    const field = screen.getByRole('textbox', { name: 'Name' });

    // Focusing selects the suggestion, so typing replaces it.
    await user.click(field);
    await user.keyboard('Lab box');
    expect(field).toHaveValue('Lab box');
    await user.click(screen.getByRole('button', { name: 'Add computer' }));
    expect(onSubmit.mock.calls[0][0]).toHaveProperty('name', 'Lab box');

    await user.clear(field);
    expect(field).toHaveAttribute('placeholder', 'devbox');
    await user.click(screen.getByRole('button', { name: 'Add computer' }));
    expect(onSubmit.mock.calls[1][0]).not.toHaveProperty('name');
  });
});
