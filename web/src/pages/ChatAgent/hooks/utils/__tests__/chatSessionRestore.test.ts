import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { getChatSession, saveChatSession } from '../chatSessionRestore';

describe('the chat to go back to', () => {
  beforeEach(() => sessionStorage.clear());
  afterEach(() => { vi.useRealTimers(); });

  it('is the last one saved, for five minutes', () => {
    vi.useFakeTimers({ now: 1_000_000 });
    saveChatSession({ workspaceId: 'ws-1', threadId: 'th-1' });
    expect(getChatSession()).toMatchObject({ workspaceId: 'ws-1', threadId: 'th-1' });
    vi.advanceTimersByTime(5 * 60 * 1000 + 1);
    expect(getChatSession()).toBeNull();
  });

  // Read while the chat page renders, so throwing here blanks the app.
  it.each(['null', '{bad', '5', '{}', '{"workspaceId": 7, "ts": 1}'])('is none when %s was saved', (raw) => {
    sessionStorage.setItem('chat_session_restore', raw);
    expect(getChatSession()).toBeNull();
  });
});
