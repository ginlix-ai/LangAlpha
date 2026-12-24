import { afterEach, describe, expect, it } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { setActiveThread } from '@/lib/threadLifecycle/store';
import { groupChatUnread, useGroupChatUnread } from '../useGroupChats';

afterEach(() => act(() => setActiveThread(null)));

describe('groupChatUnread', () => {
  it('is unread when the newest message is past the reader\'s cursor', () => {
    expect(groupChatUnread({ latest_run_seq: 5, last_seen_run_seq: 4 })).toBe(true);
    expect(groupChatUnread({ latest_run_seq: 5 })).toBe(true);
  });

  it('is read when the cursor has caught up', () => {
    expect(groupChatUnread({ latest_run_seq: 5, last_seen_run_seq: 5 })).toBe(false);
    expect(groupChatUnread({ latest_run_seq: 0 })).toBe(false);
  });

  it('lets the cursors win over the server\'s unseen once both are there', () => {
    expect(groupChatUnread({ unseen: true, latest_run_seq: 5, last_seen_run_seq: 5 })).toBe(false);
  });

  it('falls back to unseen without the seq fields', () => {
    expect(groupChatUnread({ unseen: true })).toBe(true);
    expect(groupChatUnread({ unseen: false })).toBe(false);
    expect(groupChatUnread({})).toBe(false);
  });
});

describe('useGroupChatUnread', () => {
  const chat = { thread_id: 't1', latest_run_seq: 5, last_seen_run_seq: 4 };

  it('shows the mark for a chat that is not open', () => {
    const { result } = renderHook(() => useGroupChatUnread(chat));
    expect(result.current).toBe(true);
  });

  it('never shows the mark on the chat open on screen', () => {
    act(() => setActiveThread('t1'));
    const { result } = renderHook(() => useGroupChatUnread(chat));
    expect(result.current).toBe(false);
  });

  it('shows the mark for a chat when another one is open', () => {
    act(() => setActiveThread('t2'));
    const { result } = renderHook(() => useGroupChatUnread(chat));
    expect(result.current).toBe(true);
  });
});
