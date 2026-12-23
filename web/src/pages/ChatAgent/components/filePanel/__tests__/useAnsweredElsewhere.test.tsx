import { describe, expect, it, vi } from 'vitest';
import { renderHook } from '@testing-library/react';
import type { ArtifactComment } from '@/types/api';
import { useAnsweredElsewhere } from '../useAnsweredElsewhere';

let comments: ArtifactComment[] | undefined;
vi.mock('@/hooks/useArtifact', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useArtifact')>()),
  useArtifactRecord: (_ws: string | null, target: { path: string } | null) => ({ data: target ? { artifact_id: target.path } : undefined }),
  useArtifactComments: (id: string | null) => ({ data: id ? comments : undefined }),
}));

const READ = Date.parse('2026-12-23T10:00:00Z');
const answered = (id: string, at: string, threadId = 'th-bot') => ([{
  messages: [{ message_id: id, author: 'agent', thread_id: threadId, created_at: `2026-12-23T${at}Z` }],
}] as unknown as ArtifactComment[]);

function watch() {
  const onAnswer = vi.fn();
  const hook = renderHook(
    ({ path }) => useAnsweredElsewhere({ workspaceId: 'ws', path, threadId: 'th-here', readAt: READ, onAnswer }),
    { initialProps: { path: 'a.html' } },
  );
  return { onAnswer, ...hook };
}

describe('an answer from another chat', () => {
  it('is told once, and one there before the file was read never', () => {
    comments = answered('m1', '09:00:00');
    const { onAnswer, rerender } = watch();
    expect(onAnswer).not.toHaveBeenCalled();

    comments = answered('m2', '10:05:00');
    rerender({ path: 'a.html' });
    rerender({ path: 'a.html' });
    expect(onAnswer.mock.calls).toEqual([['a.html']]);
  });

  it('is told of one that came after the bytes were read, though the comments load later', () => {
    comments = answered('m1', '10:01:00');
    expect(watch().onAnswer).toHaveBeenCalledTimes(1);
  });

  it('is told of one that came while the bytes were on their way', () => {
    comments = answered('m1', '09:59:58');
    expect(watch().onAnswer).toHaveBeenCalledTimes(1);
  });

  it('leaves the chat beside to its own write log', () => {
    comments = [];
    const { onAnswer, rerender } = watch();
    comments = answered('m1', '10:05:00', 'th-here');
    rerender({ path: 'a.html' });
    expect(onAnswer).not.toHaveBeenCalled();
  });
});
