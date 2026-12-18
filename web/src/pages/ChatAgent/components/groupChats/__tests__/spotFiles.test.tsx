/**
 * A spot's thread in a file's comment card draws each post's files as the
 * chat does: a bot's answer of files alone shows its file, which opens where
 * the chat's file chip opens it, and a message of words alone shows no file
 * area.
 */
import { fireEvent, screen, within } from '@testing-library/react';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import { loadCopy } from '@/i18n';
import { renderWithProviders } from '@/test/utils';
import type { ThreadPost } from '@/types/bots';
import { CommentCard } from '../../viewers/html/comments/CommentCard';
import { CommentLayerContext } from '../../viewers/html/comments/commentLayerContext';
import { CommentStoreContext } from '../../viewers/html/comments/commentStore';
import { PostFileOpenContext } from '../../threadPosts/postFileOpen';
import { spotComments } from '../postSpots';
import { spotStore } from '../spotStores';

vi.mock('@/api/threadPosts', () => ({ listPostFileSpots: vi.fn(), getPostFileLink: vi.fn(), getPostFileContent: vi.fn() }));
vi.mock('@/lib/threadLifecycle/store', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useThreadFlags: () => ({ isRunning: false, status: 'idle' }),
}));

const ANCHOR = { kind: 'text', quote: 'the quote', prefix: '', suffix: '' } as never;
const ON = { file_id: 'f1', name: 'brief.md', mime_type: 'text/markdown', size: 10 };
const PDF = { file_id: 'f-pdf', name: 'notes.pdf', mime_type: 'application/pdf', size: 3000 };
const spotOf = (anchor: never | null) => ({ root_post_id: 'c1', file: ON, file_on: null, label: null, quote: 'the quote', anchor });
const post = (id: string, minute: number, extra: Partial<ThreadPost>): ThreadPost => ({
  post_id: id, thread_id: 'g1', text: 'words', to_bot: null, parent_id: id === 'c1' ? null : 'c1',
  created_at: `2026-12-16T15:0${minute}:00Z`,
  author: { kind: 'member', user_id: 'u1', name: 'Pat' },
  spot: spotOf(id === 'c1' ? ANCHOR : null),
  ...extra,
});
const BOT = { kind: 'bot', user_id: 'u1', name: 'Pat', bot_id: 'b1', bot_name: 'Helper', bot_handle: 'helper' } as const;

const answer = post('c2', 2, { author: BOT, text: '', files: [PDF] });
const [chain] = spotComments([
  post('c1', 1, { text: 'look here' }),
  answer,
  post('c3', 3, { text: 'thanks' }),
], 'm1/f1');

function draw() {
  const open = vi.fn();
  renderWithProviders(
    <PostFileOpenContext value={open}>
      <CommentStoreContext value={spotStore({ threadId: 'g1', postId: 'm1', fileId: 'f1' })}>
        <CommentLayerContext value={{ calls: { Composer: () => null, create: vi.fn() } }}>
          <CommentCard comment={chain} outdated={false} open onDeleted={vi.fn()} place={{ kind: 'over' }} />
        </CommentLayerContext>
      </CommentStoreContext>
    </PostFileOpenContext>,
  );
  return { open };
}

describe('a spot\'s thread in a file\'s comment card', () => {
  beforeAll(() => loadCopy(['bots']));

  it('shows a bot\'s files-only answer\'s file, in its words\' place, opened as the chat opens it', () => {
    const { open } = draw();
    const [botAnswer] = screen.getAllByRole('listitem');
    expect(botAnswer).toHaveTextContent('Helper');
    const chip = within(botAnswer).getByRole('button', { name: 'Open notes.pdf' });
    // The name line, then the files: no empty words between them.
    expect(botAnswer.children).toHaveLength(2);
    expect(botAnswer.lastElementChild).toContainElement(chip);
    fireEvent.click(chip);
    expect(open).toHaveBeenCalledWith(answer, PDF);
  });

  it('shows no file area for a message of words alone', () => {
    draw();
    const [, words] = screen.getAllByRole('listitem');
    expect(words).toHaveTextContent('thanks');
    expect(words.querySelector('[data-post-files]')).toBeNull();
    // Only the answer carries files; the opening message names none.
    expect(document.querySelectorAll('[data-post-files]')).toHaveLength(1);
  });
});
