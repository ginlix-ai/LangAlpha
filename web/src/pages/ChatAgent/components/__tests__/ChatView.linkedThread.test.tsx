/**
 * Another thread a message or a link names opens from the chat linked back to
 * it. A link to the thread in view only takes the jump to its turn, with no
 * way back to itself; a view kept mounted behind another opens nothing; and a
 * turn's end rereads the automations saved from the thread.
 */
import { describe, it, expect, vi, beforeAll, beforeEach } from 'vitest';
import '@testing-library/jest-dom';
import React from 'react';
import { act, screen } from '@testing-library/react';
import { useLocation } from 'react-router';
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
// The composer sits inside the chat's link actions, so it reads them for the test.
const links = vi.hoisted(() => ({ openThread: null as null | ((id: string, ws?: string | null, turn?: number, place?: { search?: string; hash?: string }) => void) }));
vi.mock('../../../../components/ui/chat-input', async () => {
  const { useLinkActions } = await import('../../contexts/LinkActionsContext');
  return {
    default: function ComposerStub() {
      links.openThread = useLinkActions().openThread;
      return <textarea data-testid="chat-input-stub" />;
    },
  };
});
// It renders on a task's view too, where the composer is the task's own.
vi.mock('../selectionQuote/MessageSelectionQuote', async () => {
  const { useLinkActions } = await import('../../contexts/LinkActionsContext');
  return {
    MessageSelectionQuote: function QuoteStub() {
      links.openThread = useLinkActions().openThread;
      return null;
    },
  };
});
vi.mock('../../hooks/useChatMessages', async (importOriginal) =>
  (await import('./chatViewHarness')).chatMessagesMock(await importOriginal()));
vi.mock('../../hooks/useWorkspaceFiles', async () => (await import('./chatViewHarness')).workspaceFilesMock());
vi.mock('../../hooks/useNavigationData', async (importOriginal) =>
  (await import('./chatViewHarness')).navigationDataMock(await importOriginal()));
vi.mock('../../utils/api', async (importOriginal) => (await import('./chatViewHarness')).apiMock(await importOriginal()));

import { THREAD_ID, WORKSPACE_ID, chatState, resetChatState } from './chatViewHarness';
import ChatView from '../ChatView';
import { queryKeys } from '@/lib/queryKeys';
import type { LocationState } from '../chatView/types';

beforeAll(() => {
  if (!Element.prototype.scrollTo) {
    Element.prototype.scrollTo = (() => {}) as typeof Element.prototype.scrollTo;
  }
  if (!Element.prototype.scrollIntoView) {
    Element.prototype.scrollIntoView = (() => {}) as typeof Element.prototype.scrollIntoView;
  }
});

// Every place the router went, with the state it carried.
const seen: { path: string; search: string; hash: string; key: string; state: LocationState | null }[] = [];
function Where() {
  const location = useLocation();
  seen.push({ path: location.pathname, search: location.search, hash: location.hash, key: location.key, state: location.state as LocationState | null });
  return null;
}

beforeEach(() => {
  resetChatState();
  seen.length = 0;
  links.openThread = null;
});

function mount(isActive = true, taskId?: string) {
  const ui = (active: boolean) => (
    <>
      <ChatView workspaceId={WORKSPACE_ID} threadId={THREAD_ID} initialTaskId={taskId} onBack={vi.fn()} workspaceName="Harness WS" isActive={active} />
      <Where />
    </>
  );
  const view = renderWithProviders(ui(isActive), { route: taskId ? `/chat/t/${THREAD_ID}/${taskId}` : `/chat/t/${THREAD_ID}` });
  return { ...view, setActive: (active: boolean) => view.rerender(ui(active)) };
}

const open = (...args: [string, (string | null)?, number?, { search?: string; hash?: string }?]) => act(() => links.openThread!(...args));

describe('ChatView: opening a linked thread', () => {
  it('opens another thread linked back to this one', () => {
    mount();
    open('thread-other', 'ws-other', 5);
    const last = seen.at(-1)!;
    expect(last.path).toBe('/chat/t/thread-other');
    expect(last.state).toMatchObject({ workspaceId: 'ws-other', fromThreadId: THREAD_ID, fromWorkspaceId: WORKSPACE_ID });
  });

  it('keeps the link\'s query and fragment, and the way back, when it opens another thread', () => {
    mount();
    open('thread-other', undefined, undefined, { search: '?note=1', hash: '#turn-3' });
    const last = seen.at(-1)!;
    expect(last.path).toBe('/chat/t/thread-other');
    expect(last.search).toBe('?note=1');
    expect(last.hash).toBe('#turn-3');
    expect(last.state).toMatchObject({ fromThreadId: THREAD_ID, fromWorkspaceId: WORKSPACE_ID });
  });

  it('moves to the query of a link to this thread, in place', () => {
    mount();
    open(THREAD_ID, undefined, undefined, { search: '?note=1' });
    const last = seen.at(-1)!;
    expect(last.path).toBe(`/chat/t/${THREAD_ID}`);
    expect(last.search).toBe('?note=1');
    expect(last.state?.fromThreadId).toBeUndefined();
  });

  it('takes a link to this thread to its turn, with no way back to itself', () => {
    mount();
    const before = seen.at(-1)!.key;
    open(THREAD_ID, undefined, 3);
    const after = seen.filter((s) => s.key !== before);
    expect(after.length).toBeGreaterThan(0);
    expect(after.every((s) => s.path === `/chat/t/${THREAD_ID}`)).toBe(true);
    expect(after.some((s) => s.state?.focusTurn === 3)).toBe(true);
    expect(after.some((s) => s.state?.fromThreadId !== undefined)).toBe(false);
  });

  it('does nothing for a plain link to this thread', () => {
    mount();
    const before = seen.at(-1)!.key;
    open(THREAD_ID);
    expect(seen.at(-1)!.key).toBe(before);
  });

  it('shows the main conversation for a plain link to this thread from one of its tasks', () => {
    mount(true, 'task-x');
    expect(seen.at(-1)!.path).toBe(`/chat/t/${THREAD_ID}/task-x`);
    open(THREAD_ID);
    const last = seen.at(-1)!;
    expect(last.path).toBe(`/chat/t/${THREAD_ID}`);
    expect(last.state?.fromThreadId).toBeUndefined();
  });

  it('opens nothing from a view kept mounted behind another', () => {
    const { setActive } = mount();
    const openThread = links.openThread!;
    setActive(false);
    const before = seen.at(-1)!.key;
    act(() => openThread('thread-other', 'ws-other', 5));
    expect(seen.at(-1)!.key).toBe(before);
    expect(seen.at(-1)!.path).toBe(`/chat/t/${THREAD_ID}`);
  });
});

describe('ChatView: a turn ending', () => {
  it('rereads the automations saved from the thread', () => {
    const { queryClient, rerender } = renderWithProviders(
      <ChatView workspaceId={WORKSPACE_ID} threadId={THREAD_ID} onBack={vi.fn()} workspaceName="Harness WS" />,
      { route: `/chat/t/${THREAD_ID}` },
    );
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    const ui = () => <ChatView workspaceId={WORKSPACE_ID} threadId={THREAD_ID} onBack={vi.fn()} workspaceName="Harness WS" />;
    chatState.isLoading = true;
    act(() => rerender(ui()));
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: queryKeys.automations.list({ savedFromThreadId: THREAD_ID }) });
    chatState.isLoading = false;
    act(() => rerender(ui()));
    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.automations.list({ savedFromThreadId: THREAD_ID }) });
    expect(screen.getByTestId('chat-input-stub')).toBeInTheDocument();
  });
});
