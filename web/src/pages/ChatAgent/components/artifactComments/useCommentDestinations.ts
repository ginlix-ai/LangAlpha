import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { useArtifactDestinations, useArtifactRecord, useDestinationThread } from '@/hooks/useArtifact';
import { queryKeys } from '@/lib/queryKeys';
import type { ArtifactDestinations, ArtifactTarget, DestinationBot, DestinationThread } from '@/types/api';
import type { CommentTarget } from '../../utils/api/artifacts';
import { useArtifactCommentSender } from './sendContext';
import {
  commentDestinations, targetKey, threadLabel, threadOf,
  type CommentDestinations, type CommentIntent, type CommentRoute, type DestinationChoice,
} from './destinations';

/**
 * Where the comments on `target` (as `targetFor` keys it) go, beside the chat
 * this view sits next to, if any. Every control that sends a comment reads it
 * here (`commentDestinations`).
 */
export function useCommentDestinations(
  workspaceId: string | null | undefined,
  target: ArtifactTarget | null,
): CommentDestinations & {
  /** The record the destinations were read for; null until it is read. */
  artifactId: string | null;
  /** The server's answer, for a control that says why comments go where they go. */
  answer: ArtifactDestinations | undefined;
  /** The read failed with nothing to show: the "To:" line says so, and this tries again. Null otherwise. */
  retry: (() => void) | null;
} {
  const { t } = useTranslation();
  const { beside } = useArtifactCommentSender();
  const record = useArtifactRecord(workspaceId, target);
  const artifactId = record.data?.artifact_id ?? null;
  const read = useArtifactDestinations(artifactId, threadOf(beside));
  const { data } = read;
  const shown = useMemo(() => commentDestinations(t, data, beside), [t, data, beside]);
  // The record is read first: a failure there leaves the destinations unasked.
  const failed = !data && (read.isError || (record.isError && !record.data));
  const again = record.isError && !record.data ? record.refetch : read.refetch;
  return useMemo(
    () => ({ ...shown, artifactId, answer: data, retry: failed ? () => void again() : null }),
    [shown, artifactId, data, failed, again],
  );
}

/** How the "To:" line of a comment being written stands. */
export type DestinationStatus =
  /** The chats are still being read: nothing to name yet. */
  | { kind: 'loading' }
  /** They, or the chat picked outside the menu, could not be read: the line says so, and `retry` tries again. */
  | { kind: 'failed'; retry: () => void }
  /** A chat picked outside the menu is being checked: the line waits rather than naming a default it may not be. */
  | { kind: 'checking' }
  /** The key of the choice the comment goes to. */
  | { kind: 'ready'; selected: string };

export interface DraftDestination {
  /** The menu: the server's choices, then a pick outside them while it still takes the comments. */
  choices: DestinationChoice[];
  status: DestinationStatus;
  /** Where the words go for `intent`; null while that is not known, except a note, which needs no chat. */
  draftRoute: (intent: CommentIntent) => CommentRoute | null;
  onPick: (choice: DestinationChoice) => void;
  /** Binding the file to the thread beside would change where its comments go. */
  canBind: boolean;
  /** The record, while it is bound, and the name of the bot whose conversation that is; null for a chat, or one that takes no comments now (archived). */
  bound: { artifactId: string; bot: string | null } | null;
  /** "Another chat…": a search over every bot and chat the record's comments could go to; null where not offered. */
  search: DestinationSearch | null;
}

/** What "Another chat…" searches, and what it does with a pick. */
export interface DestinationSearch {
  artifactId: string;
  bots: readonly DestinationBot[];
  /** The conversation comments go to now, which the list marks. */
  current: string | null;
  onPick: (thread: DestinationThread) => void;
  onPickBot: (bot: DestinationBot) => void;
}

/**
 * Where a comment being written on `target` goes: the default, or the chat
 * the owner picked (`to`, held with the draft; null for the default). A pick
 * of the default is held as a pick too: the default can move while the comment
 * is written, as when the file is assigned to another bot, and the pick stays.
 *
 * A chat picked outside the server's choices (found through "Another
 * chat…", `anyChat` or once there are bots, whose menu lists only a few of
 * them, or kept with the draft from an earlier visit) counts
 * while the server says it still takes the comments, and until it has said,
 * the draft goes nowhere rather than to the default; nor does it while the
 * server could not be asked, since only its answer that the chat takes none
 * moves the draft to the default. A chat found by the
 * search is one the server has just said takes them, so its answer is put
 * where that check reads it, and found and kept are one path.
 */
export function useDraftDestination(
  workspaceId: string,
  target: ArtifactTarget,
  { to, onTo, anyChat }: { to: CommentTarget | null; onTo: (to: CommentTarget | null) => void; anyChat: boolean },
): DraftDestination {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const beside = threadOf(useArtifactCommentSender().beside);
  const read = useCommentDestinations(workspaceId, target);
  const { artifactId } = read;
  const searchable = anyChat || read.bots.length > 0;
  const offers = (choices: readonly DestinationChoice[], pick: CommentTarget) => choices.some((c) => c.key === targetKey(pick));
  const outside = searchable && to && 'threadId' in to && read.choices.length > 0 && !offers(read.choices, to) ? to.threadId : null;
  const check = useDestinationThread(artifactId, outside);
  const checking = outside !== null && check.data === undefined && !check.isError;
  const checkFailed = outside !== null && check.data === undefined && check.isError;
  // The menu lists a new thread in the file's workspace only while it is the
  // default; picked, it stays when something else becomes that.
  const fresh = to && 'newThreadIn' in to && to.newThreadIn === read.answer?.default.workspace_id && !offers(read.choices, to) ? to : null;
  const kept = outside && check.data
    ? { target: { threadId: outside }, label: threadLabel(t, check.data, beside) }
    : fresh && { target: fresh, label: read.nameOf(fresh) };
  const choices = kept ? [...read.choices, { ...kept, key: targetKey(kept.target), isDefault: false }] : read.choices;
  // A pick counts while the menu offers it. One that no longer takes
  // comments (the chat beside it since moved on, or its thread archived)
  // goes nowhere the "To:" line does not name: the default instead.
  const offered = to && offers(choices, to) ? to : null;
  const picked = offered ?? read.fallback;

  const status: DestinationStatus = choices.length === 0
    ? (read.retry ? { kind: 'failed', retry: read.retry } : { kind: 'loading' })
    : checkFailed
      ? { kind: 'failed', retry: () => void check.refetch() }
      : checking
        ? { kind: 'checking' }
        : { kind: 'ready', selected: targetKey(picked ?? choices[0].target) };

  const pickFound = (thread: DestinationThread) => {
    const found = { threadId: thread.thread_id };
    if (artifactId && !offers(read.choices, found)) queryClient.setQueryData(queryKeys.artifacts.destinationThread(artifactId, thread.thread_id), thread);
    onTo(found);
  };

  return {
    choices,
    status,
    draftRoute: (intent) => ((checking || checkFailed) && intent !== 'note' ? null : read.targetFor(null, intent, offered)),
    onPick: (choice) => onTo(choice.target),
    canBind: read.canBind,
    bound: artifactId && read.answer?.bound
      ? { artifactId, bot: read.answer.default.rule === 'bound' ? read.holder?.name ?? null : null }
      : null,
    search: searchable && artifactId
      ? { artifactId, bots: read.bots, current: threadOf(picked), onPick: pickFound, onPickBot: (bot) => onTo({ threadId: bot.thread_id }) }
      : null,
  };
}
