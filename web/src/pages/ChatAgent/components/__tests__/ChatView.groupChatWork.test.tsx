/**
 * A workspace bot's work for one group chat, opened as a thread: read under
 * the bot's header, with a line to that group chat where the composer sits
 * and nothing that would change it.
 */
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import '@testing-library/jest-dom';
import { fireEvent, screen } from '@testing-library/react';
import { useLocation } from 'react-router';
import { renderWithProviders } from '@/test/utils';

vi.mock('@/lib/framer', async () => (await import('./chatViewHarness')).framerMock());
vi.mock('@/lib/supabase', () => ({ supabase: null }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light', setTheme: () => {} }) }));
vi.mock('../Markdown', async () => (await import('./chatViewHarness')).markdownMock());
vi.mock('../../../../components/ui/chat-input', async () => (await import('./chatViewHarness')).chatInputMock());
vi.mock('../../hooks/useChatMessages', async (importOriginal) =>
  (await import('./chatViewHarness')).chatMessagesMock(await importOriginal()));
vi.mock('../../hooks/useWorkspaceFiles', async () => (await import('./chatViewHarness')).workspaceFilesMock());
vi.mock('../../hooks/useNavigationData', async (importOriginal) =>
  (await import('./chatViewHarness')).navigationDataMock(await importOriginal()));
const handed = vi.hoisted(() => ({ actions: null as Record<string, unknown> | null, addContext: undefined as unknown, beside: undefined as unknown }));
vi.mock('../messageList/MessageActionsContext', async (importOriginal) => {
  const real = await importOriginal<typeof import('../messageList/MessageActionsContext')>();
  return {
    ...real,
    MessageActionsProvider: (props: Parameters<typeof real.MessageActionsProvider>[0]) => {
      handed.actions = props.actions as Record<string, unknown>;
      return <real.MessageActionsProvider {...props} />;
    },
  };
});
vi.mock('../FilePanel', () => ({
  default: function FilePanelStub({ onAddContext }: { onAddContext: unknown }) {
    handed.addContext = onAddContext;
    handed.beside = useArtifactCommentSender().beside;
    return <div data-testid="file-panel" />;
  },
}));
const thread = vi.hoisted(() => ({ record: {} as Record<string, unknown> }));
vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await import('./chatViewHarness')).apiMock(await importOriginal()),
  getThread: vi.fn(async () => thread.record),
}));

import { useArtifactCommentSender } from '../artifactComments/sendContext';
import { THREAD_ID, WORKSPACE_ID, chatState, resetChatState } from './chatViewHarness';
import ChatView from '../ChatView';

beforeAll(() => {
  Element.prototype.scrollTo ??= (() => {}) as typeof Element.prototype.scrollTo;
  Element.prototype.scrollIntoView ??= (() => {}) as typeof Element.prototype.scrollIntoView;
});

function Where() {
  const { pathname, state } = useLocation();
  return <output data-testid="where" data-state={JSON.stringify(state)}>{pathname}</output>;
}

beforeEach(() => {
  resetChatState();
  chatState.messages = [
    { id: 'u1', role: 'user', content: 'Close the month', contentType: 'text', timestamp: new Date(), isStreaming: false, turnIndex: 0 },
    { id: 'a1', role: 'assistant', content: 'Closed.', contentType: 'text', timestamp: new Date(), isStreaming: false, turnIndex: 0,
      contentSegments: [{ type: 'text', content: 'Closed.', order: 0 }] },
  ];
});

const mount = () => renderWithProviders(
  <>
    <ChatView workspaceId={WORKSPACE_ID} threadId={THREAD_ID} onBack={vi.fn()} workspaceName="Acme" isActive />
    <Where />
  </>,
  { route: `/chat/t/${THREAD_ID}` },
);

const RECORD = { thread_id: THREAD_ID, workspace_id: WORKSPACE_ID, title: 'Sage' };

describe("a workspace bot's work for a group chat", () => {
  it('has a line to the group chat in place of the composer, and no way to change the thread', async () => {
    thread.record = {
      ...RECORD, bot_id: 'b-sage', bot_role: 'conversation',
      bot_chat: { thread_id: 't-chat', title: 'Month end', workspace_id: 'ws-desk', workspace_name: 'Desk' },
    };
    mount();
    const foot = await screen.findByTestId('read-only-foot');
    expect(foot).toHaveTextContent("This is the bot's work for a group chat. Write to it there.");
    expect(screen.queryByTestId('chat-input-stub')).toBeNull();
    for (const name of [/regenerate/i, /^edit/i, /fork/i, /share conversation/i]) {
      expect(screen.queryByRole('button', { name })).toBeNull();
    }
    fireEvent.click(screen.getByRole('button', { name: 'Open Month end' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-chat');
    expect(screen.getByTestId('where')).toHaveAttribute('data-state', JSON.stringify({ workspaceId: 'ws-desk', groupChat: true }));
  });

  it('hands the transcript and the panel nothing that sends or drafts a message, and keeps the rating', async () => {
    const sends = ['widgetPrompts', 'onThumbDownFollowUp', 'onEditMessage', 'onRegenerate', 'onRetry', 'onForkFromTurn'];
    thread.record = { ...RECORD, bot_id: 'b-sage', bot_role: 'conversation', bot_chat: { thread_id: 't-chat', title: 'Month end', workspace_id: 'ws-desk', workspace_name: 'Desk' } };
    Object.assign(chatState, { handleThumbDownFollowUp: vi.fn() });
    const { unmount } = mount();
    await screen.findByTestId('read-only-foot');
    expect(sends.filter((name) => handed.actions![name])).toEqual([]);
    expect(handed.actions!.onThumbDown).toBeTypeOf('function');
    fireEvent.click(screen.getByRole('button', { name: 'Workspace Files' }));
    await screen.findByTestId('file-panel');
    expect(handed.addContext).toBeNull();
    // A file's comments have no chat here to go to.
    expect(handed.beside).toBeNull();
    unmount();

    thread.record = { ...RECORD, bot_chat: null };
    mount();
    await screen.findByTestId('chat-input-stub');
    expect(sends.filter((name) => handed.actions![name])).toEqual(sends);
    fireEvent.click(screen.getByRole('button', { name: 'Workspace Files' }));
    await screen.findByTestId('file-panel');
    expect(handed.addContext).toBeTypeOf('function');
    expect(handed.beside).toEqual({ threadId: THREAD_ID });
  });

  it('keeps the composer on every other thread', async () => {
    thread.record = { ...RECORD, bot_chat: null };
    mount();
    expect(await screen.findByTestId('chat-input-stub')).toBeInTheDocument();
    expect(screen.queryByTestId('read-only-foot')).toBeNull();
    expect(await screen.findByRole('button', { name: /regenerate/i })).toBeInTheDocument();
  });
});
