/**
 * What a store draws under a message's words (`afterWords`): with none given,
 * as on an owner's file, the card draws words only, an empty one included,
 * as it always has; given one, it sits under the words, and in their place
 * where a message has none, with no empty paragraph above it.
 */
import { screen } from '@testing-library/react';
import { useState } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import type { ArtifactComment, ArtifactCommentMessage } from '@/types/api';
import { CommentCard } from '../CommentCard';
import { CommentLayerContext, type CommentLayerValue, type LayerShared } from '../commentLayerContext';
import { CommentStoreContext, type CommentStore } from '../commentStore';

vi.mock('@/lib/threadLifecycle/store', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useThreadFlags: () => ({ isRunning: false, status: 'idle' }),
}));

const message = (id: string, author: 'user' | 'agent', body: string): ArtifactCommentMessage => ({
  message_id: id, seq: 1, author, body, sent_at: null, request_key: null, thread_id: null, created_at: '2026-11-01T00:00:00Z',
} as ArtifactCommentMessage);

const comment = (messages: ArtifactCommentMessage[]) => ({
  comment_id: 'c-1',
  artifact_id: 'a-1',
  number: 1,
  kind: 'drive',
  status: 'open',
  delivery: 'note',
  thread_id: null,
  unread: 0,
  read_through: 0,
  created_at: '2026-11-01T00:00:00Z',
  anchor: { kind: 'text', quote: 'the margin' },
  messages,
}) as unknown as ArtifactComment;

const OWNER_LAYER = {
  actions: { sendState: () => ({ sending: false, pending: null, refusal: null }), edit: vi.fn() },
  besideThreadId: null,
  destinations: { targetFor: () => null },
  runningFor: () => false,
} as unknown as CommentLayerValue;

function draw(c: ArtifactComment, store: CommentStore | null = null, layer: LayerShared = OWNER_LAYER) {
  const card = (
    <CommentLayerContext value={layer}>
      <CommentCard comment={c} outdated={false} open onDeleted={vi.fn()} place={{ kind: 'over' }} />
    </CommentLayerContext>
  );
  return renderWithProviders(store ? <CommentStoreContext value={store}>{card}</CommentStoreContext> : card);
}

/** A store whose messages named `with-*` carry an extra, drawn as a tag. */
function storeWithExtras(): CommentStore {
  return {
    key: 'extras',
    drafts: 'extras',
    pictures: false,
    useComments: () => ({ comments: [], loaded: true, fetching: false, failed: false, retry: () => {} }),
    useTally: () => ({ comments: [], failed: false }),
    useSending: () => ({ calls: { Composer: () => null, create: vi.fn() } }),
    useReplyDraft: () => useState(''),
    afterWords: (m) => (m.message_id.startsWith('with-') ? <span data-testid={`extra-${m.message_id}`}>extra</span> : null),
  };
}
const STORE_LAYER: LayerShared = { calls: { Composer: () => null, create: vi.fn() } };

describe('a comment card with no store slot', () => {
  it('draws every message\'s words, an empty one too, and nothing under them', () => {
    draw(comment([message('m1', 'user', 'Check the margin'), message('m2', 'agent', 'Done'), message('m3', 'user', '')]));
    const first = screen.getByText('Check the margin');
    expect(first.tagName).toBe('P');
    expect(first).toHaveClass('pt-1');
    const [answer, empty] = screen.getAllByRole('listitem');
    // The name line, then the words: no third part.
    expect(answer.children).toHaveLength(2);
    expect(answer).toHaveTextContent('Done');
    expect(empty.children).toHaveLength(2);
    expect(empty.lastElementChild!.tagName).toBe('P');
    expect(empty.lastElementChild).toHaveTextContent('');
  });
});

describe('a comment card whose store draws under the words', () => {
  it('puts it under a message\'s words, and in their place where there are none', () => {
    draw(comment([
      message('with-1', 'user', ''),
      message('with-2', 'agent', ''),
      message('with-3', 'user', 'see the sheet'),
      message('plain', 'agent', 'words only'),
    ]), storeWithExtras(), STORE_LAYER);

    // The first message, files alone: no empty paragraph, the extra at the words' room.
    const first = screen.getByTestId('extra-with-1').parentElement!;
    expect(first).toHaveClass('pt-1');
    expect(first.previousElementSibling).toBeNull();

    const [alone, withWords, plain] = screen.getAllByRole('listitem');
    expect(alone.children).toHaveLength(2);
    expect(alone.lastElementChild).toContainElement(screen.getByTestId('extra-with-2'));
    expect(alone.lastElementChild).not.toHaveClass('pt-1');

    expect(withWords.children).toHaveLength(3);
    expect(withWords.children[1]).toHaveTextContent('see the sheet');
    expect(withWords.lastElementChild).toHaveClass('pt-1');
    expect(withWords.lastElementChild).toContainElement(screen.getByTestId('extra-with-3'));

    expect(plain.children).toHaveLength(2);
    expect(plain).toHaveTextContent('words only');
  });
});
