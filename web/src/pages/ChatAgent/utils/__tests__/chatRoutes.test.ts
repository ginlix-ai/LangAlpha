// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { botCallsPath, botChatPath } from '../chatRoutes';

const shared = (may_edit: boolean) => ({ workspace_id: 'ws', workspace_name: 'Acme', may_edit });

describe('chat routes', () => {
  it("opens a bot at the viewer's chat with it, or its page while there is none", () => {
    expect(botChatPath({ bot_id: 'b', thread_id: 't', shared: shared(false) })).toBe('/chat/t/t');
    expect(botChatPath({ bot_id: 'b', thread_id: null, shared: shared(false) })).toBe('/chat/bots/b');
    expect(botCallsPath('b')).toBe('/chat/bots/b/calls');
  });
});
