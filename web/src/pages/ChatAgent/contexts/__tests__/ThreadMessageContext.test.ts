import { renderHook } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { toast } from '@/components/ui/use-toast';
import { useThreadMessageAction } from '../ThreadMessageContext';

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

const chat = { threadId: 'here', isLoadingHistory: false, pendingInterrupt: null, isCompacting: false as const };

describe('standalone thread messages', () => {
  it.each([
    { workspaceId: 'other' },
    { chat: { ...chat, threadId: 'elsewhere' } },
    { chat: { ...chat, isLoadingHistory: true } },
    { chat: { ...chat, isCompacting: 'summarize' } },
    { workspaceId: null },
  ])('reports a deferred send that cannot proceed if its destination becomes unavailable (%o)', (change) => {
    const leave = vi.fn<(go: () => void) => void>();
    const reveal = vi.fn();
    const handleSendMessage = vi.fn();
    const initialProps: Parameters<typeof useThreadMessageAction>[0] = {
      workspaceId: 'ws', chat, handleSendMessage, leave, reveal, readOptions: () => ({}),
    };
    const { result, rerender } = renderHook(useThreadMessageAction, { initialProps });
    result.current!.send('Fix the page');
    expect(leave).toHaveBeenCalledOnce();
    vi.mocked(toast).mockClear();
    rerender({ ...initialProps, ...change });
    leave.mock.calls[0][0]();
    expect(toast).toHaveBeenCalledExactlyOnceWith({ description: expect.stringContaining('Message not sent') });
    expect(reveal).not.toHaveBeenCalled();
    expect(handleSendMessage).not.toHaveBeenCalled();
  });
});
