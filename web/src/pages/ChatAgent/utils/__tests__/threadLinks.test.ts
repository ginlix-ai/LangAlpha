import { describe, expect, it } from 'vitest';
import { threadIdOfRoute, threadLinkId } from '../threadLinks';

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
