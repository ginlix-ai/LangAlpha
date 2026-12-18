/**
 * A post's files: read through a signed link when there is one, through the
 * API's `/content` as a blob when the link has no URL (its object URL revoked
 * when done), opened in a tab only for types a browser shows, and drawn in
 * the rows, the quote and the call to a bot. The file routes are mocked.
 */
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ThreadPost, ThreadPostFile } from '@/types/bots';
import i18n, { loadCopy } from '@/i18n';
import { SharedThreadContext } from '../../messageList/SharedThreadContext';
import type { SharedThreadView } from '../../../session/sharedThread';

const getPostFileLink = vi.fn();
const getPostFileContent = vi.fn();
vi.mock('@/api/threadPosts', () => ({
  getPostFileLink: (...args: unknown[]) => getPostFileLink(...args),
  getPostFileContent: (...args: unknown[]) => getPostFileContent(...args),
}));
vi.mock('../../../hooks/useOpenLinkedThread', () => ({ useOpenLinkedThread: () => vi.fn() }));

import { PostFiles } from '../PostFiles';
import { CommentRow, ThreadPostRow } from '../ThreadPostRow';
import { MentionBox } from '../MentionBox';
import { fileNamesLine, linkFreshFor, openPostFile, readPostFileBytes, type PostFileRef } from '../postFileLinks';
import { PostFileOpenContext } from '../postFileOpen';
import { SentQuote } from '../../groupChats/postQuote';

const pdf: ThreadPostFile = { file_id: 'f-pdf', name: 'deck.pdf', mime_type: 'application/pdf', size: 3_400_000 };
const xlsx: ThreadPostFile = { file_id: 'f-xlsx', name: 'model.xlsx', mime_type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', size: 2048 };
const png: ThreadPostFile = { file_id: 'f-png', name: 'chart.png', mime_type: 'image/png', size: 1000 };
const svg: ThreadPostFile = { file_id: 'f-svg', name: 'logo.svg', mime_type: 'image/svg+xml', size: 300 };

const inMinutes = (m: number) => new Date(Date.now() + m * 60_000).toISOString();
const ref = (file: ThreadPostFile): PostFileRef => ({ threadId: 't1', postId: 'p1', file });

let qc: QueryClient;
let opened: Array<{ url: string; win: { opener: unknown } }>;
let refuseTabs = false;
let clicks: Array<{ href: string; download: string }>;
const minted: string[] = [];
const revoked: string[] = [];

beforeEach(() => {
  qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  getPostFileLink.mockReset();
  getPostFileContent.mockReset();
  opened = [];
  refuseTabs = false;
  clicks = [];
  minted.length = 0;
  revoked.length = 0;
  vi.spyOn(window, 'open').mockImplementation(((url: string) => {
    if (refuseTabs) return null;
    const win = { opener: window as unknown };
    opened.push({ url, win });
    return win as unknown as Window;
  }) as typeof window.open);
  vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
    clicks.push({ href: this.getAttribute('href') ?? '', download: this.download });
  });
  let n = 0;
  URL.createObjectURL = vi.fn(() => { const url = `blob:test/${++n}`; minted.push(url); return url; });
  URL.revokeObjectURL = vi.fn((url: string) => { revoked.push(url); });
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe('linkFreshFor', () => {
  it('keeps a link until a minute before it expires, a link with no URL for good', () => {
    expect(linkFreshFor(undefined)).toBe(0);
    expect(linkFreshFor({ url: null, expires_at: null })).toBe(Infinity);
    const left = linkFreshFor({ url: 'https://files.example.com/a', expires_at: inMinutes(5) });
    expect(left).toBeGreaterThan(3.9 * 60_000);
    expect(left).toBeLessThanOrEqual(4 * 60_000);
    expect(linkFreshFor({ url: 'https://files.example.com/a', expires_at: inMinutes(0.5) })).toBe(0);
  });
});

describe('openPostFile', () => {
  it('opens a PDF in a new tab cut off from this page, and again from the link it read', async () => {
    getPostFileLink.mockResolvedValue({ url: 'https://files.example.com/deck', expires_at: inMinutes(10) });
    await openPostFile(qc, ref(pdf));
    expect(getPostFileLink).toHaveBeenCalledWith('t1', 'p1', 'f-pdf', expect.objectContaining({ download: false }));
    expect(opened.map((o) => o.url)).toEqual(['https://files.example.com/deck']);
    expect(opened[0].win.opener).toBeNull();

    // Pressed again while the link is fresh: no read, the tab opens in the press.
    await openPostFile(qc, ref(pdf));
    expect(getPostFileLink).toHaveBeenCalledTimes(1);
    expect(opened).toHaveLength(2);
  });

  it('saves a file a browser would not show, through its download link', async () => {
    getPostFileLink.mockResolvedValue({ url: 'https://files.example.com/model?dl', expires_at: inMinutes(10) });
    await openPostFile(qc, ref(xlsx));
    expect(getPostFileLink).toHaveBeenCalledWith('t1', 'p1', 'f-xlsx', expect.objectContaining({ download: true }));
    expect(opened).toHaveLength(0);
    expect(clicks).toEqual([{ href: 'https://files.example.com/model?dl', download: 'model.xlsx' }]);
  });

  it('saves instead when the browser refuses the tab', async () => {
    refuseTabs = true;
    getPostFileLink.mockImplementation(async (_t: string, _p: string, _f: string, { download }: { download: boolean }) => (
      { url: download ? 'https://files.example.com/deck?dl' : 'https://files.example.com/deck', expires_at: inMinutes(10) }));
    await openPostFile(qc, ref(pdf));
    expect(clicks).toEqual([{ href: 'https://files.example.com/deck?dl', download: 'deck.pdf' }]);
  });

  it('reads the bytes through the API when the link has no URL, and lets go of the object URL', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout'] });
    getPostFileLink.mockResolvedValue({ url: null, expires_at: null });
    getPostFileContent.mockResolvedValue(new Blob(['%PDF'], { type: 'application/pdf' }));
    await openPostFile(qc, ref(pdf));
    expect(getPostFileContent).toHaveBeenCalledWith('t1', 'p1', 'f-pdf', expect.anything());
    expect(opened.map((o) => o.url)).toEqual(['blob:test/1']);
    expect(revoked).toEqual([]);
    vi.advanceTimersByTime(60_000);
    expect(revoked).toEqual(['blob:test/1']);
  });

  it('saves bytes read through the API for a file a browser would not show, never as a page here', async () => {
    getPostFileLink.mockResolvedValue({ url: null, expires_at: null });
    getPostFileContent.mockResolvedValue(new Blob(['<svg/>'], { type: 'image/svg+xml' }));
    await openPostFile(qc, ref(svg));
    expect(opened).toHaveLength(0);
    expect(clicks).toHaveLength(1);
    expect(clicks[0].download).toBe('logo.svg');
    expect((URL.createObjectURL as ReturnType<typeof vi.fn>).mock.calls[0][0].type).toBe('application/octet-stream');
  });

  it('opens a file sent from here from the copy this browser holds, reading nothing', async () => {
    await openPostFile(qc, { ...ref(pdf), local: new File(['%PDF'], 'deck.pdf', { type: 'application/pdf' }) });
    expect(getPostFileLink).not.toHaveBeenCalled();
    expect(opened.map((o) => o.url)).toEqual(['blob:test/1']);
  });
});

describe('fileNamesLine', () => {
  it('lists the names and says how many more there are', async () => {
    await loadCopy(['bots']);
    expect(fileNamesLine(['a.pdf', 'b.png'], 2, i18n.t, 'en-US')).toBe('a.pdf, b.png');
    expect(fileNamesLine(['a.pdf', 'b.png', 'c.csv'], 5, i18n.t, 'en-US')).toBe('a.pdf, b.png, c.csv and 2 more');
  });
});

const view: SharedThreadView = {
  me: { userId: 'u-alan', name: null }, avatars: {}, names: { 'u-alan': 'Alan', 'u-bo': 'Bo' }, lastOthersTurn: -1, ownTurns: new Set(),
};

function draw(node: React.ReactNode) {
  return render(
    <QueryClientProvider client={qc}>
      <MemoryRouter><SharedThreadContext.Provider value={view}>{node}</SharedThreadContext.Provider></MemoryRouter>
    </QueryClientProvider>,
  );
}

const posted = (files: ThreadPostFile[], text = '', user = 'u-bo'): ThreadPost => ({
  post_id: 'p1', thread_id: 't1', text, to_bot: null, created_at: '2026-12-15T10:00:00Z', files,
  author: { kind: 'member', user_id: user, name: user === 'u-bo' ? 'Bo' : 'Alan' },
});

describe('PostFiles in the rows', () => {
  beforeAll(() => loadCopy(['bots']));

  it('draws an image from its signed link, and a file as a chip named for opening it', async () => {
    getPostFileLink.mockResolvedValue({ url: 'https://files.example.com/chart', expires_at: inMinutes(10) });
    draw(<ThreadPostRow post={posted([png, pdf], 'numbers attached')} />);
    await waitFor(() => expect(screen.getByRole('img', { name: 'chart.png' })).toHaveAttribute('src', 'https://files.example.com/chart'));
    expect(screen.getByRole('button', { name: 'Preview chart.png' })).toBeTruthy();
    const chip = screen.getByRole('button', { name: 'Open deck.pdf' });
    expect(chip.textContent).toContain('PDF');
    expect(chip.textContent).toContain('MB');
    // The words keep their bubble.
    expect(document.querySelector('.pf-bubble')?.textContent).toContain('numbers attached');
  });

  it('draws an image whose link has no URL from the bytes, through an object URL', async () => {
    getPostFileLink.mockResolvedValue({ url: null, expires_at: null });
    getPostFileContent.mockResolvedValue(new Blob(['png'], { type: 'image/png' }));
    const { unmount } = draw(<ThreadPostRow post={posted([png])} />);
    await waitFor(() => expect(screen.getByRole('img', { name: 'chart.png' })).toHaveAttribute('src', 'blob:test/1'));
    unmount();
    expect(revoked).toContain('blob:test/1');
  });

  it('draws no empty bubble for a message of files alone', () => {
    getPostFileLink.mockReturnValue(new Promise(() => {}));
    draw(<ThreadPostRow post={posted([xlsx], '', 'u-alan')} />);
    expect(document.querySelector('.pf-bubble')).toBeNull();
    expect(screen.getByRole('button', { name: 'Open model.xlsx' })).toBeTruthy();
    // The reader's own message: the files keep the right edge.
    expect(document.querySelector('[data-post-files]')?.className).toContain('items-end');
  });

  it('draws an SVG as a file to save, not a picture', () => {
    getPostFileLink.mockReturnValue(new Promise(() => {}));
    draw(<ThreadPostRow post={posted([svg])} />);
    expect(screen.queryByTestId('post-image')).toBeNull();
    expect(screen.getByRole('button', { name: 'Open logo.svg' })).toBeTruthy();
  });

  it('draws a file a send from here still holds from that copy, before the server has it', () => {
    const local = new File(['png'], 'chart.png', { type: 'image/png' });
    const pending = { ...posted([png], '', 'u-alan'), post_id: '' };
    draw(<PostFiles threadId="t1" postId={null} files={pending.files} localFiles={new Map([['f-png', local]])} end />);
    expect(screen.getByRole('img', { name: 'chart.png' })).toHaveAttribute('src', 'blob:test/1');
    expect(getPostFileLink).not.toHaveBeenCalled();
  });

  it('draws the files of a comment under its words', () => {
    getPostFileLink.mockReturnValue(new Promise(() => {}));
    draw(<CommentRow post={{ ...posted([pdf], 'revised'), parent_id: 'p0' }} />);
    const files = document.querySelector('[data-post-files]')!;
    expect(within(files as HTMLElement).getByRole('button', { name: 'Open deck.pdf' })).toBeTruthy();
  });

  it('reads a link ahead once a chip comes near the view, and opens it on a press', async () => {
    let fire: (() => void) | null = null;
    vi.stubGlobal('IntersectionObserver', class {
      constructor(cb: (entries: Array<{ isIntersecting: boolean }>) => void) { fire = () => cb([{ isIntersecting: true }]); }
      observe() {}
      disconnect() {}
    });
    getPostFileLink.mockResolvedValue({ url: 'https://files.example.com/deck', expires_at: inMinutes(10) });
    draw(<ThreadPostRow post={posted([pdf], 'deck')} />);
    expect(getPostFileLink).not.toHaveBeenCalled();
    await act(async () => fire?.());
    await waitFor(() => expect(getPostFileLink).toHaveBeenCalledTimes(1));
    await userEvent.setup().click(screen.getByRole('button', { name: 'Open deck.pdf' }));
    expect(opened.map((o) => o.url)).toEqual(['https://files.example.com/deck']);
    expect(getPostFileLink).toHaveBeenCalledTimes(1);
    vi.unstubAllGlobals();
  });
});

describe('PostFiles in a group chat with a panel', () => {
  beforeAll(() => loadCopy(['bots']));

  it('opens a file chip in the panel, and leaves an image to its lightbox', async () => {
    getPostFileLink.mockReturnValue(new Promise(() => {}));
    const openInPanel = vi.fn();
    const post = posted([png, pdf], 'deck');
    draw(<PostFileOpenContext value={openInPanel}><ThreadPostRow post={post} /></PostFileOpenContext>);
    await userEvent.setup().click(screen.getByRole('button', { name: 'Open deck.pdf' }));
    expect(openInPanel).toHaveBeenCalledWith(post, pdf);
    expect(opened).toEqual([]);
    await userEvent.setup().click(screen.getByRole('button', { name: 'Preview chart.png' }));
    expect(openInPanel).toHaveBeenCalledTimes(1);
  });
});

describe('readPostFileBytes', () => {
  it('reads through the API, never the store, whose origin this page may not read', async () => {
    getPostFileContent.mockResolvedValue(new Blob(['from the server']));
    const bytes = await readPostFileBytes(qc, ref(pdf));
    expect(new TextDecoder().decode(bytes)).toBe('from the server');
    expect(getPostFileLink).not.toHaveBeenCalled();
  });
});

describe('a message of files alone, quoted', () => {
  beforeAll(() => loadCopy(['bots']));

  it('reads as its files in the quote', () => {
    draw(<SentQuote quote={{ post_id: 'p1', author: { kind: 'member', user_id: 'u-bo', name: 'Bo' }, text: '', whole: true, file_names: ['deck.pdf', 'chart.png'] }} />);
    expect(screen.getByTestId('post-quote-files').textContent).toBe('deck.pdf, chart.png');
  });
});

describe('MentionBox files', () => {
  beforeAll(() => loadCopy(['bots']));
  const provenance = {
    kind: 'mention' as const, threadId: 't1', threadHandle: 'memory', threadTitle: 'Memory', workspaceId: 'w1', workspaceName: 'Semis',
    postId: 'p1', senderName: 'Alan', text: '@ada read these', files: [pdf, png],
  };

  it("shows the post's files under the call, read from that post", async () => {
    getPostFileLink.mockResolvedValue({ url: 'https://files.example.com/x', expires_at: inMinutes(10) });
    draw(<MentionBox provenance={provenance} />);
    expect(screen.getByRole('button', { name: 'Open deck.pdf' })).toBeTruthy();
    await waitFor(() => expect(getPostFileLink).toHaveBeenCalledWith('t1', 'p1', 'f-png', expect.objectContaining({ download: false })));
  });

  it('shows the names alone where the reader cannot open them', () => {
    draw(<MentionBox provenance={provenance} readOnly />);
    expect(screen.queryByRole('button', { name: 'Open deck.pdf' })).toBeNull();
    expect(screen.getByText('deck.pdf')).toBeTruthy();
    expect(screen.getByText('chart.png')).toBeTruthy();
    expect(getPostFileLink).not.toHaveBeenCalled();
  });
});
