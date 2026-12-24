import { beforeEach, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';
import type { ChatMessage } from '@/types/chat';
import { recordPrepareStage, recordRuntimeProgress } from '../../hooks/computerPreparation';
import { upgradeComputerRuntime } from '../../utils/api';
import { RuntimeUpgrade } from '../RuntimeUpgrade';

vi.mock('../../utils/api', () => ({ upgradeComputerRuntime: vi.fn() }));

const computer = {
  computer_id: 'wsl', name: 'Ubuntu WSL', status: 'running', kind: 'ssh',
  ssh: { runtime_profile: 'minimal', reuse_dependencies: true },
} as Computer;
const failure = {
  role: 'assistant', toolCallProcesses: {
    py: { toolName: 'ExecuteCode', order: 1, toolCallResult: {
      artifact: { runtime_upgrade: { module: 'pandas', computer_id: 'wsl' } },
    } },
  },
} as unknown as ChatMessage;

beforeEach(() => {
  vi.resetAllMocks();
  recordRuntimeProgress('wsl');
});

it('offers one explicit restart and shows a busy refusal', async () => {
  vi.mocked(upgradeComputerRuntime).mockRejectedValue({ response: { data: { detail: { code: 'busy' } } } });
  renderWithProviders(<RuntimeUpgrade computer={computer} messages={[failure]} idle />);
  expect(upgradeComputerRuntime).not.toHaveBeenCalled();
  await userEvent.click(screen.getByRole('button', { name: 'Upgrade to Full and restart' }));
  expect(upgradeComputerRuntime).toHaveBeenCalledWith('wsl');
  expect(await screen.findByRole('alert')).toHaveTextContent('Wait for work');
});

it('ignores text, stale turns, active work and another machine', () => {
  const printed = { role: 'assistant', toolCallProcesses: { py: { toolName: 'ExecuteCode',
    toolCallResult: { content: "ModuleNotFoundError: No module named 'pandas'" } } } } as unknown as ChatMessage;
  renderWithProviders(<>
    <RuntimeUpgrade computer={computer} messages={[failure, printed]} idle />
    <RuntimeUpgrade computer={computer} messages={[failure, { role: 'user' } as ChatMessage]} idle />
    <RuntimeUpgrade computer={computer} messages={[failure]} idle={false} />
    <RuntimeUpgrade computer={{ ...computer, computer_id: 'other' }} messages={[failure]} idle />
    <RuntimeUpgrade computer={{ ...computer, ssh: null }} messages={[failure]} idle />
  </>);
  expect(screen.queryByRole('button')).toBeNull();
});

it('shows live byte counts during the restart', () => {
  recordRuntimeProgress('wsl', { phase: 'downloading', downloaded: 12011520, total: 21742244, reused: 50 });
  renderWithProviders(<RuntimeUpgrade computer={{ ...computer, status: 'starting' }} messages={[failure]} idle />);
  expect(screen.getByRole('progressbar')).toHaveAttribute('value', '12011520');
  expect(screen.getByText('Reused 50 packages')).toBeVisible();
});

it('moves past Python installation when the tools stage begins', () => {
  recordPrepareStage('after-python', 'tools');
  renderWithProviders(
    <RuntimeUpgrade computer={{ ...computer, computer_id: 'after-python', status: 'starting' }} messages={[]} idle />,
  );
  expect(screen.getByRole('status')).toHaveTextContent('Installing tools');
  expect(screen.queryByText('Setting up Python…')).toBeNull();
});
