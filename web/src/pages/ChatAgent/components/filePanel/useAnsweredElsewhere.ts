import { useEffect, useEffectEvent, useRef } from 'react';
import { useArtifactComments, useArtifactRecord } from '@/hooks/useArtifact';
import { targetFor } from '@/lib/artifactTarget';
import type { ArtifactComment, ArtifactCommentMessage } from '@/types/api';
import { useWorkspaceFolders } from '../../contexts/WorkspaceContext';

/**
 * How long before `readAt` an answer still counts as after the read. `readAt`
 * is when the bytes arrived; they were read earlier, by the server, and the
 * answer is stamped by the server's clock. Too long costs one more read, too
 * short leaves the old text on screen.
 */
const READ_MS = 10_000;

/** The latest answer on `comments` that came from a chat other than `threadId`. */
function newestAnswer(comments: readonly ArtifactComment[], threadId: string | null): ArtifactCommentMessage | null {
  return comments
    .flatMap((c) => c.messages)
    .filter((m) => m.author === 'agent' && m.thread_id !== threadId)
    .reduce<ArtifactCommentMessage | null>((a, m) => (a && a.created_at >= m.created_at ? a : m), null);
}

/**
 * Calls `onAnswer` once per answer that another chat's agent gives on the
 * file in front: a bot the file is assigned to edits it from its own chat, so
 * the write is in no log this panel reads (`useChangedFiles`), and its answer
 * is the one word of it that arrives here. The chat beside is left out, its
 * writes being in that log.
 *
 * An answer already there when a file is first looked at counts only if it
 * came after the bytes shown were read, by `readAt`.
 */
export function useAnsweredElsewhere({ workspaceId, path, threadId, readAt, onAnswer }: {
  workspaceId: string;
  /** The file in front, where the owner's comments are on it; null elsewhere. */
  path: string | null;
  threadId: string | null;
  readAt: number | null;
  onAnswer: (path: string) => void;
}): void {
  const root = useWorkspaceFolders()?.rootDir;
  const record = useArtifactRecord(path ? workspaceId : null, path ? targetFor('file', path, root) : null);
  const artifactId = record.data?.artifact_id ?? null;
  const { data: comments } = useArtifactComments(artifactId);
  const seen = useRef(new Map<string, string | null>());

  const newest = comments ? newestAnswer(comments, threadId) : null;
  const newestId = newest?.message_id ?? null;
  const settle = useEffectEvent(() => {
    if (!path || !artifactId || !comments || readAt === null) return;
    const before = seen.current.get(artifactId);
    seen.current.set(artifactId, newestId);
    if (!newest || before === newestId) return;
    if (before === undefined && Date.parse(newest.created_at) <= readAt - READ_MS) return;
    onAnswer(path);
  });
  const ready = !!comments && readAt !== null;
  useEffect(() => {
    if (ready) settle();
  }, [ready, artifactId, path, newestId]);
}
