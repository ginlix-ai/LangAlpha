// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { LinkOpens } from '@/api/linkOpens';
import { placeHref, publicSharePath, readSharedLink, sharedLinkPlace } from '../sharedLinks';

const read = (text: string) => readSharedLink(text, 'app.example.com')?.route ?? null;

describe('readSharedLink', () => {
  it('reads a file, app or chat link of this site as its page in the app', () => {
    expect(read('https://app.example.com/a/TnVftlXfU0nN')).toBe('/shared/TnVftlXfU0nN');
    expect(read('https://app.example.com/s/TnVftlXfU0nN/')).toBe('/shared/TnVftlXfU0nN');
    // A chat shared before short codes: base64url.
    expect(read('https://app.example.com/s/Zk3-_9aQxY7bLmN0pRsTuv')).toBe('/shared/Zk3-_9aQxY7bLmN0pRsTuv');
  });

  it('keeps the page and section the link names', () => {
    expect(read('https://app.example.com/a/TnVftlXfU0nN?path=/#costs')).toBe('/shared/TnVftlXfU0nN?path=/#costs');
  });

  it('takes a link as it is copied: spaces around it, or no scheme', () => {
    expect(read('  https://app.example.com/a/TnVftlXfU0nN\n')).toBe('/shared/TnVftlXfU0nN');
    expect(read('app.example.com/a/TnVftlXfU0nN')).toBe('/shared/TnVftlXfU0nN');
  });

  it('leaves everything else to the search', () => {
    expect(read('https://elsewhere.example.com/a/TnVftlXfU0nN')).toBeNull();
    expect(read('https://app.example.com/chat/t/abc')).toBeNull();
    expect(read('https://app.example.com/a/TnVftlXfU0nN/extra')).toBeNull();
    expect(read('summarize https://app.example.com/a/TnVftlXfU0nN')).toBeNull();
    expect(read('nvda margins')).toBeNull();
    expect(read('https://')).toBeNull();
    expect(read('')).toBeNull();
  });
});

describe('sharedLinkPlace', () => {
  const to = (extra: Partial<LinkOpens>, hasDrive = true) => {
    const place = sharedLinkPlace('codeA', { kind: 'file', name: 'q3.md', audience: 'public', audience_name: null, shared_by: null, place: null, ...extra }, hasDrive);
    return place && placeHref(place);
  };

  it('is where the person reaches it, Drive or no Drive', () => {
    expect(to({ place: { kind: 'drive', space: 'team-research', path: 'a/q3.md', name: 'Research' } }, false)).toBe('/drive?space=team-research&file=a%2Fq3.md');
    expect(to({ place: { kind: 'workspace', workspace_id: 'ws1', path: 'q3.md', name: 'Earnings' } })).toBe('/chat/ws1?file=q3.md');
    expect(to({ kind: 'thread', place: { kind: 'thread', thread_id: 't1' } })).toBe('/chat/t/t1');
  });

  it('opens a file at the section the link names, spelled as each place reads it', () => {
    const at = (place: LinkOpens['place']) => placeHref(place!, { search: '?utm_source=x', hash: '#q3%20costs' });
    expect(at({ kind: 'drive', space: 'team-research', path: 'q3.html', name: 'Research' })).toBe('/drive?space=team-research&file=q3.html&section=q3+costs');
    expect(at({ kind: 'workspace', workspace_id: 'ws1', path: 'q3.html', name: 'Earnings' })).toBe('/chat/ws1?file=q3.html&section=q3%2520costs');
    expect(at({ kind: 'thread', thread_id: 't1' })).toBe('/chat/t/t1');
  });

  it('opens a chat at the file the link names', () => {
    const within = { search: '?file=reports%2Fq3.html', hash: '' };
    expect(placeHref({ kind: 'thread', thread_id: 't1' }, within)).toBe('/chat/t/t1?file=reports%2Fq3.html');
    expect(placeHref({ kind: 'drive', space: 'personal', path: 'a.md', name: null }, within)).toBe('/drive?space=personal&file=a.md');
  });

  it('is beside the files shared with the person for any other file, and nowhere for what no Drive shows', () => {
    expect(to({})).toBe('/drive?shared=1&link=codeA');
    expect(to({}, false)).toBeNull();
    expect(to({ kind: 'app' })).toBeNull();
    expect(to({ kind: 'thread' })).toBeNull();
  });
});

describe('publicSharePath', () => {
  const from = (href: string) => publicSharePath(new URL(href, 'https://app.example.com'));

  it('names the public page of a link opened in the app, with the query and fragment it carried', () => {
    expect(from('/shared/TnVftlXfU0nN')).toBe('/a/TnVftlXfU0nN');
    expect(from('/shared/TnVftlXfU0nN?page=2#risks')).toBe('/a/TnVftlXfU0nN?page=2#risks');
  });

  it('names the public page of one open in the Drive', () => {
    expect(from('/drive?shared=1&link=TnVftlXfU0nN')).toBe('/a/TnVftlXfU0nN');
    expect(from('/drive?shared=1&link=..%2F..%2Fx')).toBe('/a/..%2F..%2Fx');
  });

  it('is null anywhere else', () => {
    for (const href of ['/shared', '/chat/t/abc', '/drive', '/drive?shared=1', '/drive?file=a.md&link=x']) expect(from(href)).toBeNull();
  });
});
