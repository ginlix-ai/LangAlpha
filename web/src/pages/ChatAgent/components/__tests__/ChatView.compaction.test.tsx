/** A `/compact` stopped and started again: the first request settling late must not free the composer. */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act } from '@testing-library/react';

const mocks = vi.hoisted(() => ({ summarizeThread: vi.fn() }));

vi.mock('@/lib/framer', async () => (await import('./chatViewHarness')).framerMock());
vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));
vi.mock('@/lib/supabase', () => ({ supabase: null }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: null }) }));
vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'light', setTheme: () => {} }),
}));
vi.mock('../Markdown', async () => (await import('./chatViewHarness')).markdownMock());
vi.mock('../../../../components/ui/chat-input', async () => (await import('./chatViewHarness')).chatInputMock());
vi.mock('../../hooks/useChatMessages', async (importOriginal) =>
  (await import('./chatViewHarness')).chatMessagesMock(await importOriginal()));
vi.mock('../../hooks/useWorkspaceFiles', async () => (await import('./chatViewHarness')).workspaceFilesMock());
vi.mock('../../hooks/useNavigationData', async (importOriginal) =>
  (await import('./chatViewHarness')).navigationDataMock(await importOriginal()));
vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await import('./chatViewHarness')).apiMock(await importOriginal()),
  summarizeThread: mocks.summarizeThread,
}));

import { chatInput, chatState, mountChatView, resetChatState } from './chatViewHarness';
import ChatView from '../ChatView';

beforeEach(() => resetChatState());

const press = (prop: string, ...args: unknown[]) => act(async () => {
  (chatInput.props![prop] as (...a: unknown[]) => void)(...args);
});

describe('ChatView: a compaction started after another was stopped', () => {
  it.each(['resolves', 'rejects'] as const)('keeps the composer busy when the stopped one %s late', async (ending) => {
    const requests: { resolve: (data: object) => void; reject: (err: Error) => void }[] = [];
    mocks.summarizeThread.mockImplementation(() => new Promise((resolve, reject) => { requests.push({ resolve, reject }); }));
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const view = mountChatView(ChatView);
    // The hook's own state, which the harness keeps outside React.
    Object.assign(chatState, {
      forThread: () => ({ insertNotification: vi.fn(), landCompaction: vi.fn() }),
      setIsCompacting: (isCompacting: never) => view.update({ isCompacting }),
      stopCompaction: () => view.update({ isCompacting: false }),
    });
    view.update({});
    const busy = () => chatInput.props!.isCompacting;

    await press('onAction', { name: 'compact' });
    expect(busy()).toBe(true);
    await press('onStop');
    expect(busy()).toBe(false);
    await press('onAction', { name: 'compact' });
    expect(requests).toHaveLength(2);

    await act(async () => { if (ending === 'resolves') requests[0].resolve({}); else requests[0].reject(new Error('stopped')); });
    expect(busy()).toBe(true);
    await act(async () => { requests[1].resolve({}); });
    expect(busy()).toBe(false);
  });
});
