import { describe, expect, it } from 'vitest';
import { threadHandleOfRoute, threadIdOfRoute, threadLinkId } from '../threadLinks';

const ID = '3f2b8c1e-4d5a-4b6c-9e7f-0a1b2c3d4e5f';
const ORIGIN = 'https://app.example.com';

describe('threadLinkId', () => {
  it('reads a relative thread route, as the agent writes it', () => {
    expect(threadLinkId(`/chat/t/${ID}`, ORIGIN)).toBe(ID);
  });

  it('reads an absolute address on this origin, as "Copy link" gives it', () => {
    expect(threadLinkId(`${ORIGIN}/chat/t/${ID}`, ORIGIN)).toBe(ID);
    expect(threadLinkId(`${ORIGIN}/chat/t/${ID}/?x=1#end`, ORIGIN)).toBe(ID);
  });

  it('leaves another origin, a task, a workspace and a malformed id alone', () => {
    expect(threadLinkId(`https://elsewhere.example.com/chat/t/${ID}`, ORIGIN)).toBeNull();
    expect(threadLinkId(`/chat/t/${ID}/task-1`, ORIGIN)).toBeNull();
    expect(threadLinkId(`/chat/${ID}`, ORIGIN)).toBeNull();
    expect(threadLinkId('/chat/t/not-a-thread', ORIGIN)).toBeNull();
    expect(threadLinkId(undefined, ORIGIN)).toBeNull();
  });
});

describe('threadIdOfRoute', () => {
  it('reads the path only', () => {
    expect(threadIdOfRoute(`/chat/t/${ID}?focus=3`)).toBe(ID);
    expect(threadIdOfRoute(null)).toBeNull();
  });
});

describe('threadHandleOfRoute', () => {
  it('reads a thread route by handle, with its query and fragment', () => {
    expect(threadHandleOfRoute('/chat/t/nvda-margins-4821')).toBe('nvda-margins-4821');
    expect(threadHandleOfRoute('/chat/t/thread-4821/?x=1#end')).toBe('thread-4821');
  });

  it('reads no id, task route or other segment as a handle', () => {
    expect(threadHandleOfRoute(`/chat/t/${ID}`)).toBeNull();
    expect(threadHandleOfRoute('/chat/t/nvda-margins-4821/task-1')).toBeNull();
    expect(threadHandleOfRoute('/chat/t/__default__')).toBeNull();
    expect(threadHandleOfRoute('/chat/nvda-margins-4821')).toBeNull();
    expect(threadHandleOfRoute(null)).toBeNull();
  });
});
