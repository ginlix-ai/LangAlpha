/**
 * A post's file in its tab: the line naming its message, Save to workspace
 * and Download, and the file drawn by its name's viewer. HTML is framed
 * inert, with the bridge where the server serves the page so, and as its
 * own text where it does not.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import '@testing-library/jest-dom';
import { applyPostFileEvent, postsKey, type PostsWindow } from '@/lib/threadPosts';
import type { ThreadPost, ThreadPostFile } from '@/types/bots';
import type { FileTab } from '../../filePanel/useFileTabs';
import { GroupChatPanelContext, type GroupChatPanelHost } from '../groupChatPanel';
import PostFileTabBody from '../PostFileTabBody';
import { heldFileMode } from '../../filePanel/heldFile';
import { saveFailure } from '../postFileBody';

const api = vi.hoisted(() => ({
  getPostFileLink: vi.fn(),
  getPostFileContent: vi.fn(),
  getPostFilePage: vi.fn(),
  savePostFile: vi.fn(),
}));
vi.mock('@/api/threadPosts', () => api);
const toast = vi.hoisted(() => vi.fn());
vi.mock('@/components/ui/use-toast', () => ({ toast }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));

const file = (name: string, mime: string, size = 40): ThreadPostFile => ({ file_id: `f-${name}`, name, mime_type: mime, size });
const tab = (f: ThreadPostFile, extra: Partial<Extract<FileTab, { kind: 'postFile' }>> = {}): Extract<FileTab, { kind: 'postFile' }> => ({
  id: 't1', kind: 'postFile', preview: true, threadId: 'g1', postId: 'p1', messageId: 'p1', file: f,
  byName: 'Kit', mine: false, at: '2026-12-16T15:57:00Z', comment: false, ...extra,
});
const message = { post_id: 'p1', comments: { count: 2 } } as unknown as ThreadPost;

/** One map for every read, as the real store keeps until it changes. */
const NONE_SENT = new Map();

function host(extra: Partial<GroupChatPanelHost> = {}): GroupChatPanelHost {
  return {
    threadId: 'g1', workspaceId: 'ws', me: { user_id: 'u1', name: 'Alan' }, bots: [],
    sender: { send: vi.fn(), sent: { subscribe: () => () => {}, read: () => NONE_SENT } },
    overlay: false, active: true, onShowing: vi.fn(),
    leavePost: vi.fn(), openMessage: vi.fn(), openPostFile: vi.fn(), openWorkspaceFile: vi.fn(), refreshFiles: vi.fn(),
    describeAway: () => null, ...extra,
  };
}

function show(t: Extract<FileTab, { kind: 'postFile' }>, h: GroupChatPanelHost | null = host(), chat: ThreadPost[] = [message]) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData<PostsWindow>(postsKey('g1', null), { posts: chat, hasMore: false });
  const out = render(
    <QueryClientProvider client={client}>
      <GroupChatPanelContext value={h}>
        <PostFileTabBody tab={t} tabs={{ patchTab: vi.fn() }} />
      </GroupChatPanelContext>
    </QueryClientProvider>,
  );
  return { ...out, client };
}

const notFound = () => Object.assign(new Error('Request failed with status code 404'), { response: { status: 404, data: { detail: 'Not Found' }, headers: {} } });

beforeEach(() => {
  api.getPostFileLink.mockResolvedValue({ url: null, expires_at: null });
  api.getPostFileContent.mockImplementation(async () => new Blob(['# Capacity\n\nCoWoS **grows**.']));
  api.getPostFilePage.mockRejectedValue(notFound());
});
afterEach(() => vi.clearAllMocks());

describe('a post file tab', () => {
  it('names the message it came on with its comments, and that line opens the message', async () => {
    const h = host();
    show(tab(file('brief.md', 'text/markdown')), h);
    const line = screen.getByTestId('post-file-message');
    expect(line).toHaveTextContent(/On Kit's message, .+·2 comments/);
    fireEvent.click(line);
    expect(h.openMessage).toHaveBeenCalledWith('p1');
  });

  it('says whose comment a file came on, and the reader\'s own', () => {
    show(tab(file('brief.md', 'text/markdown'), { comment: true, mine: true, messageId: 'p0' }));
    expect(screen.getByTestId('post-file-message')).toHaveTextContent(/^On your comment, /);
  });

  it('draws a document with the viewer its name picks, from the bytes the post holds', async () => {
    show(tab(file('brief.md', 'text/markdown')));
    expect(await screen.findByText('grows')).toBeInTheDocument();
    expect(api.getPostFileContent).toHaveBeenCalledWith('g1', 'p1', 'f-brief.md', expect.anything());
  });

  it('gives the file a box of its own, so a pin sits on its words and not a bar\'s height above', async () => {
    show(tab(file('brief.md', 'text/markdown')));
    // The comment layer fills the scroller's parent (`ViewerComments`).
    const box = (await screen.findByText('grows')).closest('.overflow-auto')!.parentElement!;
    expect(box).not.toContainElement(screen.getByTestId('post-file-bar'));
  });

  it('frames an HTML page with its comments bridge, inert and never on the app\'s origin', async () => {
    api.getPostFilePage.mockResolvedValue('<html><head><script>/*bridge*/</script></head><body>hi</body></html>');
    const { container } = show(tab(file('note.html', 'text/html')));
    await waitFor(() => expect(container.querySelector('iframe')).not.toBeNull());
    const frame = container.querySelector('iframe')!;
    expect(frame.getAttribute('srcdoc')).toContain('/*bridge*/');
    expect(frame.getAttribute('sandbox')).not.toContain('allow-same-origin');
    expect(frame.getAttribute('referrerpolicy')).toBe('no-referrer');
    expect(api.getPostFilePage).toHaveBeenCalledWith('g1', 'p1', 'f-note.html', expect.objectContaining({ inject: 'comments' }));
  });

  it('reads the page with no comments where no chat holds the panel', async () => {
    api.getPostFilePage.mockResolvedValue('<html><body>hi</body></html>');
    const { container } = show(tab(file('note.html', 'text/html')), null);
    await waitFor(() => expect(container.querySelector('iframe')).not.toBeNull());
    expect(api.getPostFilePage).toHaveBeenCalledWith('g1', 'p1', 'f-note.html', expect.objectContaining({ inject: 'view' }));
  });

  it('frames an HTML file\'s own text, with no bridge, where the page is not served', async () => {
    api.getPostFileContent.mockImplementation(async () => new Blob(['<p>raw page</p>']));
    const { container } = show(tab(file('note.html', 'text/html')));
    await waitFor(() => expect(container.querySelector('iframe')?.getAttribute('srcdoc')).toBe('<p>raw page</p>'));
    expect(container.querySelector('iframe')!.getAttribute('sandbox')).not.toContain('allow-same-origin');
    expect(container.querySelector('.bridged-frame')).toBeNull();
  });

  it('offers a download in place of a file too large to show, reading none of it', () => {
    show(tab(file('big.md', 'text/markdown', 40 * 1024 * 1024)));
    expect(screen.getByText('Too large to preview')).toBeInTheDocument();
    expect(api.getPostFileContent).not.toHaveBeenCalled();
  });

  it('says so when the download offered in place of the file fails', async () => {
    api.getPostFileLink.mockRejectedValue(notFound());
    show(tab(file('big.md', 'text/markdown', 40 * 1024 * 1024)));
    const inBar = screen.getByTestId('post-file-bar');
    const offered = screen.getAllByRole('button', { name: /Download/ }).filter((b) => !inBar.contains(b));
    fireEvent.click(offered[0]);
    await waitFor(() => expect(toast).toHaveBeenCalledExactlyOnceWith({ variant: 'destructive', title: "Couldn't open big.md. Try again." }));
  });

  it('saves to the workspace, says where it went, and opens it from there', async () => {
    api.savePostFile.mockResolvedValue({ path: 'brief (1).md' });
    const h = host();
    show(tab(file('brief.md', 'text/markdown')), h);
    fireEvent.click(screen.getByTestId('post-file-save'));
    await waitFor(() => expect(toast).toHaveBeenCalled());
    expect(api.savePostFile).toHaveBeenCalledWith('g1', 'p1', 'f-brief.md');
    expect(h.refreshFiles).toHaveBeenCalled();
    const said = toast.mock.calls[0][0];
    expect(said.title).toBe('Saved to brief (1).md');
    render(said.action);
    fireEvent.click(screen.getByText('Open'));
    expect(h.openWorkspaceFile).toHaveBeenCalledWith('brief (1).md');
  });

  it('offers no second save once saved, though no list read here holds its message', async () => {
    api.savePostFile.mockResolvedValue({ path: 'brief (1).md' });
    show(tab(file('brief.md', 'text/markdown'), { comment: true, messageId: 'p0', postId: 'c1' }), host(), []);
    fireEvent.click(screen.getByTestId('post-file-save'));
    await waitFor(() => expect(screen.getByTestId('post-file-placed')).toBeInTheDocument());
    expect(screen.queryByTestId('post-file-save')).toBeNull();
  });

  it('takes the place a save from elsewhere tells, by the file', async () => {
    const { client } = show(tab(file('brief.md', 'text/markdown'), { postId: 'p9', messageId: 'p9' }), host(), []);
    act(() => applyPostFileEvent(client, { file_id: 'f-brief.md', workspace_path: 'brief (3).md' }));
    await waitFor(() => expect(screen.queryByTestId('post-file-save')).toBeNull());
    expect(screen.getByTestId('post-file-placed')).toBeInTheDocument();
  });

  it('opens the workspace\'s own file once it is there, and offers no save', () => {
    const h = host();
    show(tab({ ...file('brief.md', 'text/markdown'), workspace_path: 'brief (2).md' }), h);
    expect(screen.queryByTestId('post-file-save')).toBeNull();
    fireEvent.click(screen.getByTestId('post-file-placed'));
    expect(h.openWorkspaceFile).toHaveBeenCalledWith('brief (2).md');
  });

  it('says why a save was refused, in the words an upload uses', async () => {
    const refused = Object.assign(new Error('Request failed with status code 409'), {
      response: { status: 409, data: { detail: 'Cannot upload files: the workspace is stopped. Wait for it to be running.' }, headers: {} },
    });
    api.savePostFile.mockRejectedValue(refused);
    show(tab(file('brief.md', 'text/markdown')));
    fireEvent.click(screen.getByTestId('post-file-save'));
    await waitFor(() => expect(toast).toHaveBeenCalled());
    expect(toast.mock.calls[0][0]).toMatchObject({
      variant: 'destructive',
      title: "Couldn't save brief.md to the workspace.",
      description: 'Cannot upload files: the workspace is stopped. Wait for it to be running.',
    });
  });
});

describe('how a post file is read', () => {
  it('reads text by name only where its type does not say otherwise', () => {
    expect(heldFileMode(file('a.md', 'text/markdown'))).toBe('text');
    expect(heldFileMode(file('a.md', ''))).toBe('text');
    expect(heldFileMode(file('a.md', 'application/zip'))).toBe('none');
    expect(heldFileMode(file('a.pdf', 'application/pdf'))).toBe('buffer');
    expect(heldFileMode(file('a.html', 'text/html'))).toBe('html');
  });

  it('words a save refusal by the computer first, then the server\'s sentence', () => {
    const err = { response: { status: 409, data: { detail: 'Stopped.' } } };
    expect(saveFailure(err, () => 'The computer is off.')).toBe('The computer is off.');
    expect(saveFailure(err, null)).toBe('Stopped.');
    expect(saveFailure(new Error('boom'), null)).toBeNull();
  });
});
