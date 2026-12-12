/**
 * A received agent message's tab reads its row off the transcript: the whole
 * text under the sender's name, and a plain note once the row is gone.
 */
import { describe, it, expect, vi } from 'vitest';
import { act, fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { ActiveTabBody } from '../ActiveTabBody';
import { createTranscriptStore } from '../transcriptStore';
import { LinkActionsContext, NO_LINK_ACTIONS } from '../../../contexts/LinkActionsContext';
import type { FileTab, FileTabsApi } from '../useFileTabs';
import type { MessageProvenance } from '@/types/chat';

const THREAD = '3f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b';
const provenance: MessageProvenance = {
  kind: 'agent_message',
  threadId: THREAD,
  workspaceId: 'ws-1',
  workspaceName: 'Research',
  senderKind: 'workspace',
  senderName: null,
  messageId: 'msg-1',
  text: '## Findings\n\nThe margin story holds.',
};

const tab = (messageId: string): FileTab => ({ id: 'tab-1', kind: 'message', preview: true, messageId });

function renderBody(store: ReturnType<typeof createTranscriptStore>, messageId: string, openThread = vi.fn()) {
  const props = {
    activeTab: tab(messageId),
    tabs: {} as FileTabsApi,
    workspaceId: 'ws',
    apiAdapter: null,
    target: null,
    onOpenFile: null,
    onOpenSubagentTask: null,
    transcript: store.reader,
    onAddContext: null,
    onOpenPage: null,
    file: {},
    onPageCount: vi.fn(),
    canUpload: false,
    browser: null,
    browserComputer: null,
    commentUi: null,
    active: true,
  } as unknown as Parameters<typeof ActiveTabBody>[0];
  return renderWithProviders(
    <LinkActionsContext value={{ ...NO_LINK_ACTIONS, threads: true, openThread }}>
      <ActiveTabBody {...props} />
    </LinkActionsContext>,
  );
}

describe('message tab body', () => {
  it('shows the sender and the whole message, and opens the sender\'s thread', async () => {
    const store = createTranscriptStore({ messages: [{ id: 'row-1', provenance }] });
    const openThread = vi.fn();
    renderBody(store, 'msg-1', openThread);
    expect(await screen.findByText('Research sent a message')).toBeInTheDocument();
    expect(screen.getByText('The margin story holds.')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /Open conversation/ }));
    expect(openThread).toHaveBeenCalledWith(THREAD, 'ws-1');
  });

  it('says so when the message is no longer in the transcript', async () => {
    const store = createTranscriptStore({ messages: [{ id: 'row-1', provenance }] });
    renderBody(store, 'msg-1');
    await screen.findByText('The margin story holds.');
    act(() => store.publish({ messages: [] }));
    expect(await screen.findByText(/no longer in the chat/)).toBeInTheDocument();
    expect(screen.queryByText('The margin story holds.')).toBeNull();
  });

  it('says so for a message that was never there', () => {
    renderBody(createTranscriptStore({ messages: [] }), 'msg-9');
    expect(screen.getByText(/no longer in the chat/)).toBeInTheDocument();
  });
});
