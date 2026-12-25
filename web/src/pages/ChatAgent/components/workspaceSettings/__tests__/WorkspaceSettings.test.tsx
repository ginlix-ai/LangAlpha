import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';
import type { SkillInfo } from '../../../utils/api';

const api = vi.hoisted(() => ({
  getSkills: vi.fn(),
  getWorkspaceMcpServers: vi.fn(),
  setWorkspaceSkillEnabled: vi.fn(async () => ({})),
  deleteWorkspaceSkill: vi.fn(async () => undefined),
}));
vi.mock('../../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../../utils/api')>()),
  ...api,
}));

import { WorkspaceSettings } from '../WorkspaceSettings';

const skill = (name: string, over: Partial<SkillInfo> = {}): SkillInfo => ({
  name, description: '', tool_count: 0, tools: [], command: null, origin: 'platform',
  enabled: true, editable: false, deletable: false, confirmed: true, plugin_id: null,
  size_bytes: 0, updated_at: null, disabled_scope: null, shadows_inherited: false, ...over,
});

const draw = () =>
  renderWithProviders(<WorkspaceSettings workspaceId="ws-1" workspaceName="Fund Pitch" onClose={vi.fn()} />);

beforeEach(() => {
  vi.clearAllMocks();
  api.getWorkspaceMcpServers.mockResolvedValue({
    servers: [], sandbox_running: true, max_servers: 20, config_version: 0,
  });
  api.getSkills.mockResolvedValue([
    skill('pitch-style', { origin: 'workspace', workspace_id: 'ws-1', deletable: true }),
    skill('dcf', { plugin_name: 'research' }),
    skill('comps', { plugin_name: 'research', enabled: false, disabled_scope: 'workspace' }),
    skill('account-off', { origin: 'user', enabled: false, disabled_scope: 'user' }),
  ]);
});

describe('WorkspaceSettings', () => {
  it('is named for the workspace, with a tab each for connectors and skills', async () => {
    draw();
    expect(screen.getByRole('dialog', { name: 'Fund Pitch' })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Connectors/ })).toHaveAttribute('aria-selected', 'true');
    expect(await screen.findByRole('tab', { name: 'Skills 4' })).toBeInTheDocument();
  });

  it('moves between the tabs with the arrow keys', async () => {
    draw();
    await userEvent.click(screen.getByRole('tab', { name: /Connectors/ }));
    await userEvent.keyboard('{ArrowRight}');
    expect(screen.getByRole('tab', { name: /Skills/ })).toHaveFocus();
    expect(screen.getByRole('searchbox', { name: 'Search skills' })).toBeInTheDocument();
  });
});

describe('WorkspaceSettings: Skills', () => {
  const open = async () => {
    draw();
    await userEvent.click(screen.getByRole('tab', { name: /Skills/ }));
    await screen.findByTestId('setting-dcf');
  };

  it("marks the workspace's own, and locks what the account switched off", async () => {
    await open();
    expect(within(screen.getByTestId('setting-pitch-style')).getByText('Only in this workspace')).toBeInTheDocument();
    const off = within(screen.getByTestId('setting-account-off'));
    expect(off.getByRole('switch')).toBeDisabled();
    expect(off.getByText('Disabled in Plugins')).toBeInTheDocument();
  });

  it('switches a whole plugin, one write for each skill that differs', async () => {
    await open();
    await userEvent.click(screen.getByRole('checkbox', { name: 'All of research' }));
    await waitFor(() => expect(api.setWorkspaceSkillEnabled.mock.calls).toEqual([['ws-1', 'comps', true]]));
  });

  it('shows a switch as asked, and back when it was refused', async () => {
    let refuse: (err: Error) => void = () => {};
    api.setWorkspaceSkillEnabled.mockReturnValueOnce(new Promise((_, reject) => { refuse = reject; }));
    await open();
    const row = within(screen.getByTestId('setting-dcf'));
    await userEvent.click(row.getByRole('switch'));
    expect(row.getByRole('switch')).not.toBeChecked();
    refuse(new Error('offline'));
    await waitFor(() => expect(row.getByRole('switch')).toBeChecked());
  });

  it("asks under the row before it removes the workspace's own", async () => {
    await open();
    await userEvent.click(screen.getByRole('button', { name: 'Actions for pitch-style' }));
    await userEvent.click(await screen.findByRole('menuitem', { name: 'Remove' }));
    const row = within(screen.getByTestId('setting-pitch-style'));
    await userEvent.click(row.getByRole('button', { name: /^Remove|^Yes/ }));
    await waitFor(() => expect(api.deleteWorkspaceSkill).toHaveBeenCalledWith('ws-1', 'pitch-style'));
  });
});
