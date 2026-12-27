import { createContext, use, type ComponentType, type Dispatch, type ReactNode, type SetStateAction } from 'react';
import type { TFunction } from 'i18next';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { Artifact, ArtifactComment, ArtifactCommentAnchor, ArtifactCommentMessage, TargetKind, ArtifactTarget } from '@/types/api';
import { targetFor } from '@/lib/artifactTarget';
import type { OtherTimeframes } from '../../../artifactComments/useOtherTimeframes';
import type { ComposerMode } from './CommentComposer';
import type { CommentUi } from './useCommentUi';
import type { LayerSending } from './useLayerSending';
import type { CommentTarget } from '../../../../utils/api/artifacts';

/**
 * What a layer's comments are on. An artifact's kinds name a record
 * (`ArtifactTarget`); `post` is a file on a group chat's message, named by
 * the store that keeps its comments, which nothing else reads.
 */
export type CommentPlaceKind = TargetKind | 'post';

export interface CommentPlace {
  kind: CommentPlaceKind;
  path: string;
}

/** A place as its comments are keyed: a workspace file's path in the spelling its routes answer for, any other as given. */
export function placeFor(kind: CommentPlaceKind, path: string, root?: string | null): CommentPlace {
  return kind === 'post' ? { kind, path } : targetFor(kind, path, root);
}

export interface CommentsAsk {
  workspaceId: string;
  path: string;
  /** Make the record if there is none yet, as a tab that opens a file does; else only read it. */
  ensure: boolean;
  /** A chart's other timeframes, listed after its own; null where none are. */
  others: { listed: boolean } | null;
}

/** The comments on one document, as the layer draws them. */
export interface StoredComments {
  /** Every comment on it, the surface's filter not yet applied; undefined until read. */
  comments: readonly ArtifactComment[] | undefined;
  /** Read, or known to have none, or given up on: a card asked for can open. */
  loaded: boolean;
  /** A read is out: a reply pulses only once it is in. */
  fetching: boolean;
  /** Could not be read, and nothing earlier stands in. */
  failed: boolean;
  retry: () => void;
  /** The owner's record they are kept on, which only the owner's store has. */
  record?: {
    artifact: Artifact | undefined;
    /** A new comment carries the live file's hash. */
    hashable: boolean;
    /** A chart's other timeframes. */
    elsewhere: OtherTimeframes;
  };
}

/** What a toolbar counts. */
export interface CommentTally {
  /** The comments it counts, the surface's filter not yet applied; undefined until read. */
  comments: readonly ArtifactComment[] | undefined;
  failed: boolean;
  /** The owner's record, which Send all reads, and a chart's other timeframes: their open and unread comments, and whether any holds a comment. */
  record?: { artifact: Artifact | null | undefined; target: ArtifactTarget; extraOpen: number; extraUnread: number; elsewhere: boolean };
}

export interface SendingAsk {
  workspaceId: string;
  /** What the frame holds: its comments are the layer's. */
  path: string;
  /** What the comment being written is on. */
  draftPath: string;
  ui: CommentUi;
  to: CommentTarget | null;
  onTo: (to: CommentTarget | null) => void;
}

/** What a store's own box submits: the words to post and the bots they call, empty for none. */
export interface CommentCall {
  text: string;
  bots: readonly MentionBot[];
}

/** Props a store's own box takes: the layer's (`CommentComposer`), and the comment a reply is under. */
export interface StoreComposerProps {
  value: string;
  onChange: (value: string) => void;
  placeholder: string;
  onSubmit: (call: CommentCall) => Promise<void>;
  mode: ComposerMode;
  /** The comment a reply is under; null for a new comment. */
  replyTo: ArtifactComment | null;
}

/** A store's own box and what it writes: a new comment at a spot, and a reply where it lists comments to reply to. */
export interface CommentCalls {
  Composer: ComponentType<StoreComposerProps>;
  create: (at: { path: string; anchor: ArtifactCommentAnchor }, call: CommentCall) => Promise<ArtifactComment>;
  reply?: (comment: ArtifactComment, call: CommentCall) => Promise<unknown>;
}

/**
 * How a layer writes: the owner's records' moves (queue, send, resolve, edit,
 * delete and where a comment goes, `useLayerSending`) on a record of `kind`,
 * or a store's own box. Without the moves a comment is written and replied
 * to, and that is all.
 */
export type StoreSending = { moves: OwnerMoves; calls?: never } | { calls: CommentCalls; moves?: never };

export type OwnerMoves = LayerSending & { kind: TargetKind };

/** How a card names who wrote a message, where a store's writers are not only the owner and the agent. */
export interface CommentWriter {
  /** The name over an answer that is not the owner's. */
  answerName: (t: TFunction, message: ArtifactCommentMessage) => string;
  /** The picture beside that name. */
  answerMark: (message: ArtifactCommentMessage) => ReactNode;
}

/**
 * Where a comment layer's comments come from and go to. The layer, its pins,
 * cards and list, the toolbar and a PDF's page strip read and write only
 * through this, so one layer draws an owner's file comments and a group
 * chat's spots alike. Its hooks are called as hooks: a surface provides one
 * store for its whole life, and a layer is keyed by `key`, so they never
 * change under a mounted one.
 */
export interface CommentStore {
  readonly key: string;
  /** Where drafts kept in the browser are filed apart from the owner's, on the same files; null for the owner's. */
  readonly drafts: string | null;
  /** A box's pictures go with its comment, for the agent to see; false where the words and the anchor alone go. */
  readonly pictures: boolean;
  useComments: (ask: CommentsAsk) => StoredComments;
  useTally: (ask: { workspaceId: string; path: string; chart: boolean }) => CommentTally;
  useSending: (ask: SendingAsk) => StoreSending;
  /** The words of a reply being written under `comment`, and where they are kept. */
  useReplyDraft: (comment: ArtifactComment) => [string, Dispatch<SetStateAction<string>>];
  /** Who wrote an answer, where not the agent; left out, the agent. */
  writer?: CommentWriter;
  /** The words a comment is on, said when its spot cannot be found; left out, the anchor's own quote. */
  quoteOf?: (comment: ArtifactComment) => string | null;
  /** What a card draws under a message's words, where a store's messages
   *  carry more than words; nothing for one that carries none. A message of
   *  that alone draws it in its words' place. Left out, words only. */
  afterWords?: (message: ArtifactCommentMessage) => ReactNode;
}

export const CommentStoreContext = createContext<CommentStore | null>(null);

/** The store provided around this surface; null for the owner's, which `useCommentStore` in its own module resolves. */
export function useProvidedCommentStore(): CommentStore | null {
  return use(CommentStoreContext);
}
