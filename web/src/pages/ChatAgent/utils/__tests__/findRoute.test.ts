import { describe, expect, it } from 'vitest';
import { foundPath, readFind, readPostFind, readSideFind, withFind } from '../findRoute';

const search = (path: string) => path.slice(path.indexOf('?'));

describe('foundPath', () => {
  it('names the turn, and whose words they were', () => {
    const path = foundPath({ threadId: 't', words: 'gross margin', turn: 4, side: 'agent' });
    expect(path).toBe('/chat/t/t?find=gross+margin&turn=4&in=agent');
    expect(readFind(search(path))).toEqual({ words: 'gross margin', turn: 4, side: 'agent' });
  });

  it('names the message, for one sent while the turn ran', () => {
    const path = foundPath({ threadId: 't', words: 'x', turn: 4, side: 'user', message: 'k-1' });
    expect(path).toBe('/chat/t/t?find=x&turn=4&msg=k-1');
    const find = readFind(search(path));
    expect(find).toEqual({ words: 'x', turn: 4, side: 'user', message: 'k-1' });
    expect(withFind('', find)).toBe('?find=x&turn=4&msg=k-1');
    expect(withFind('?find=x&turn=4&msg=k-1', { words: 'x', turn: 5, side: 'user' })).toBe('?find=x&turn=5');
  });

  it('opens a subagent, a group chat message and a side chat where each is shown', () => {
    expect(foundPath({ threadId: 't', words: 'x', turn: 1, taskId: 'k' })).toBe('/chat/t/t/k?find=x');

    const post = foundPath({ threadId: 't', words: 'x', turn: 0, postId: 'p' });
    expect(readPostFind(search(post))).toEqual({ postId: 'p', commentId: null, words: 'x' });
    expect(readPostFind(search(foundPath({ threadId: 't', words: 'x', postId: 'p', commentId: 'c' })))).toEqual({ postId: 'p', commentId: 'c', words: 'x' });
    expect(readFind(search(post))).toBeNull();

    const side = foundPath({ threadId: 's', words: 'x', turn: 2, side: 'user', sideChatOf: 't' });
    expect(side.startsWith('/chat/t/t?')).toBe(true);
    expect(readSideFind(search(side))).toEqual({ threadId: 's', words: 'x', turn: 2, side: 'user' });
    // The parent's own transcript has nothing to find.
    expect(readFind(search(side))).toBeNull();
  });
});

describe('withFind', () => {
  it('takes the place of the find there was and keeps the rest', () => {
    expect(withFind('?file=a.md&find=x&turn=3&in=agent', { words: 'y', turn: 1, side: 'user' })).toBe('?file=a.md&find=y&turn=1');
    expect(withFind('?file=a.md&find=x&turn=3', null)).toBe('?file=a.md');
    expect(withFind('?find=x', null)).toBe('');
  });

  it('reads an empty find as a bar just opened, and a turn that is no number as none', () => {
    expect(readFind(withFind('', { words: '', turn: null, side: 'user' }))).toEqual({ words: '', turn: null, side: 'user' });
    expect(readFind('?find=x&turn=-1')).toEqual({ words: 'x', turn: null, side: 'user' });
    expect(readFind('')).toBeNull();
  });
});
