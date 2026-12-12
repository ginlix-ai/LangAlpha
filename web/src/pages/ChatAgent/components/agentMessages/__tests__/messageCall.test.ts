// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { threadOfTarget } from '../messageCall';

const ID = '3f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b';
const OTHER = '4f2b8a14-0c1d-4e5f-9a6b-7c8d9e0f1a2b';

// The server's order (`parse_thread_target`, src/tools/agent_messages/target.py):
// a `/chat/t/<id>` anywhere first, else the whole text as an id.
describe('threadOfTarget', () => {
  it('reads a bare id, in its canonical form', () => {
    expect(threadOfTarget(ID)).toBe(ID);
    expect(threadOfTarget(`  <${ID.toUpperCase()}>  `)).toBe(ID);
    expect(threadOfTarget(`{${ID.replaceAll('-', '')}}`)).toBe(ID);
  });

  it('reads a link anywhere in the text', () => {
    expect(threadOfTarget(`https://app.example.com/chat/t/${ID}`)).toBe(ID);
    expect(threadOfTarget(`[Q3 model](/chat/t/${ID}) please`)).toBe(ID);
  });

  it('takes the link over an id written before it', () => {
    expect(threadOfTarget(`${OTHER} or /chat/t/${ID}`)).toBe(ID);
  });

  it('names nothing for an id with prose around it', () => {
    expect(threadOfTarget(`${ID} and the notes`)).toBeNull();
    expect(threadOfTarget(`the thread ${ID}`)).toBeNull();
  });

  it('names nothing for a link whose id runs on', () => {
    expect(threadOfTarget(`/chat/t/${ID}0`)).toBeNull();
    expect(threadOfTarget('')).toBeNull();
    expect(threadOfTarget(42)).toBeNull();
  });
});
