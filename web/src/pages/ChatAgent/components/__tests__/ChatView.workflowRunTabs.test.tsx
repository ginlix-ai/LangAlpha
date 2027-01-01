/**
 * Two concurrent workflow runs are the designed state (max_runs_per_thread
 * defaults to 2), and switching between their tabs renders the same
 * WorkflowRunDetail element position. The detail owns its stop state locally,
 * so ChatView must key it per run — unkeyed, run B inherits run A's
 * "Stopping…" and its Stop button is dead for the rest of the run.
 *
 * Mounts the REAL ChatView (data boundary mocked, same shape as
 * ChatView.mount.test.tsx) so the assertion covers the shipped call site.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import '@testing-library/jest-dom';
import { screen, fireEvent, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';

vi.mock('@/lib/framer', async () => (await import('./chatViewHarness')).framerMock());
vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key, i18n: { language: 'en-US', resolvedLanguage: 'en-US' } }),
}));

vi.mock('@/lib/supabase', () => ({ supabase: null }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'light', setTheme: () => {} }),
}));

vi.mock('../Markdown', async () => (await import('./chatViewHarness')).markdownMock());
vi.mock('../../../../components/ui/chat-input', async () => (await import('./chatViewHarness')).chatInputMock());

// ---------------------------------------------------------------------------
// Data boundary
// ---------------------------------------------------------------------------

vi.mock('../../hooks/useChatMessages', async (importOriginal) =>
  (await import('./chatViewHarness')).chatMessagesMock(await importOriginal()));

/** Two running workflow-run cards, the shape useCardState holds them in. */
function runCard(shortId: string, description: string) {
  return {
    title: 'Subagent',
    subagentData: {
      agentId: `task:${shortId}`,
      taskId: `task:${shortId}`,
      displayId: `Task-${shortId}`,
      description,
      prompt: '',
      type: 'workflow',
      status: 'active',
      messages: [],
      isActive: true,
    },
  };
}

vi.mock('../../hooks/useCardState', () => ({
  useCardState: () => ({
    cards: {
      'subagent-task:wfa': runCard('wfa', 'first run'),
      'subagent-task:wfb': runCard('wfb', 'second run'),
    },
    updateSubagentCard: vi.fn(),
    clearSubagentCards: vi.fn(),
  }),
}));

vi.mock('../../hooks/useWorkspaceFiles', async () => (await import('./chatViewHarness')).workspaceFilesMock());
vi.mock('../../hooks/useNavigationData', async (importOriginal) =>
  (await import('./chatViewHarness')).navigationDataMock(await importOriginal()));

type CancelOutcome = {
  cancelled: boolean;
  task_id: string;
  state?: string;
  message: string;
};

// Default: never settles — a real stop is cleared by the run's terminal frame,
// so the pending promise is what holds "Stopping…" on screen. Tests that need
// the endpoint's no-op answer override it per call.
const cancelSubagentTask = vi.fn(
  (_threadId: string, _taskId: string): Promise<CancelOutcome> =>
    new Promise<CancelOutcome>(() => {}),
);

vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await importOriginal() as Record<string, unknown>),
  getWorkspace: vi.fn().mockResolvedValue({ workspace_id: 'ws-wf', name: 'WF WS', status: 'active' }),
  getThreadShareStatus: vi.fn().mockResolvedValue({ is_shared: false }),
  getSubagentTaskStatus: vi.fn().mockResolvedValue({}),
  cancelSubagentTask: (threadId: string, taskId: string) => cancelSubagentTask(threadId, taskId),
}));

import { THREAD_ID, chatState, resetChatState } from './chatViewHarness';
import ChatView from '../ChatView';

function mountAtRun(initialTaskId: string) {
  return renderWithProviders(
    <ChatView
      workspaceId="ws-wf"
      threadId={THREAD_ID}
      initialTaskId={initialTaskId}
      onBack={vi.fn()}
      workspaceName="WF WS"
    />,
    { route: `/chat/t/${THREAD_ID}/${initialTaskId}` },
  );
}

const stopButton = () => screen.getByTestId('workflow-detail-stop');

beforeEach(() => {
  resetChatState();
  chatState.hasActiveSubagents = true;
  cancelSubagentTask.mockClear();
});

describe('ChatView workflow run tabs', () => {
  it('opens the run detail for the deep-linked run', () => {
    mountAtRun('wfa');
    // Named in the run's detail and as the last step of the header's trail.
    expect(screen.getAllByText('first run')).toHaveLength(2);
    expect(screen.getByRole('heading', { level: 1 })).toHaveTextContent('first run');
    expect(stopButton()).toBeEnabled();
  });

  it('gives the second run its own stop state after a tab switch', () => {
    const { rerender } = mountAtRun('wfa');

    fireEvent.click(stopButton());
    expect(cancelSubagentTask).toHaveBeenCalledWith(THREAD_ID, 'wfa');
    expect(stopButton()).toHaveTextContent('chatView:chat.workflowRun.stopping');
    expect(stopButton()).toBeDisabled();

    rerender(
      <ChatView
        workspaceId="ws-wf"
        threadId={THREAD_ID}
        initialTaskId="wfb"
        onBack={vi.fn()}
        workspaceName="WF WS"
      />,
    );

    expect(screen.getAllByText('second run')).toHaveLength(2);
    expect(stopButton()).toHaveTextContent('chatView:chat.workflowRun.stop');
    expect(stopButton()).toBeEnabled();

    cancelSubagentTask.mockClear();
    fireEvent.click(stopButton());
    expect(cancelSubagentTask).toHaveBeenCalledWith(THREAD_ID, 'wfb');
  });

  it('releases the stop button when the cancel stopped nothing', async () => {
    // The endpoint answers HTTP 200 with cancelled:false for a run the ledger
    // already settled or lost, and no terminal frame follows a stop that was
    // never sent — so nothing else would ever clear the button.
    mountAtRun('wfa');
    cancelSubagentTask.mockResolvedValueOnce({
      cancelled: false,
      task_id: 'wfa',
      state: 'already_finished',
      message: 'Task already completed; nothing to cancel.',
    });

    fireEvent.click(stopButton());
    expect(stopButton()).toBeDisabled();

    await waitFor(() => expect(stopButton()).toBeEnabled());
    expect(stopButton()).toHaveTextContent('chatView:chat.workflowRun.stop');
  });

  it('does not carry a stop back to the run the user came from', () => {
    const { rerender } = mountAtRun('wfa');
    const back = (initialTaskId: string) =>
      rerender(
        <ChatView
          workspaceId="ws-wf"
          threadId={THREAD_ID}
          initialTaskId={initialTaskId}
          onBack={vi.fn()}
          workspaceName="WF WS"
        />,
      );

    back('wfb');
    fireEvent.click(stopButton());
    expect(stopButton()).toBeDisabled();

    back('wfa');
    expect(screen.getAllByText('first run')).toHaveLength(2);
    expect(stopButton()).toBeEnabled();
  });
});
