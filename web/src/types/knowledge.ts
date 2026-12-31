/** Shapes of the knowledge base API (`/api/v1/knowledge`). A knowledge
 *  base is a Drive space (`purpose: 'knowledge'`): `/drive/spaces` lists it,
 *  and its files are read through the Drive's routes with its id. */

/** A Drive file, folder or memo an entry was published from. */
export interface KnowledgeDriveSource {
  kind: 'drive';
  space_id: string;
  /** Its id in that space, which a move or rename keeps. */
  entry_id: string | null;
  /** Its path there when it was published. */
  path: string | null;
}

/** A conversation an entry was published from. */
export interface KnowledgeThreadSource {
  kind: 'thread';
  thread_id: string;
}

/** Where an entry was published from; shown only to who published its latest version. */
export type KnowledgeSource = KnowledgeDriveSource | KnowledgeThreadSource;

/** One entry of a knowledge base: a published file, folder, memo or thread, at its latest publish. */
export interface KnowledgeEntry {
  root_entry_id: string;
  /** Its file or folder in the knowledge base. */
  path: string;
  kind: 'file' | 'folder';
  /** Its top is a memo, published as one. */
  memo: boolean;
  title: string;
  summary: string;
  /** Who published it first. */
  publisher_id: string;
  publisher_name: string | null;
  yours: boolean;
  /** The caller may publish an update of it or unpublish it. */
  may_change: boolean;
  /** Its number of publishes: its version. */
  seq: number;
  published_at: string;
  first_published_at: string;
  source: KnowledgeSource | null;
  /** For that publisher: the source differs from the entry now. Null where it cannot be told (a thread, a source gone). */
  source_changed: boolean | null;
}

export interface KnowledgeEntriesPage {
  entries: KnowledgeEntry[];
  next_cursor: string | null;
}

/** A file one publish left in the entry, at the version it stood at. */
export interface KnowledgePublishedFile {
  entry_id: string;
  /** Its path in the knowledge base now; null once purged. */
  path: string | null;
  seq: number;
  /** Still in the entry. */
  live: boolean;
}

export interface KnowledgePublication {
  publication_id: string;
  seq: number;
  title: string;
  summary: string;
  note: string | null;
  publisher_id: string;
  publisher_name: string | null;
  yours: boolean;
  published_at: string;
  source: KnowledgeSource | null;
  files: KnowledgePublishedFile[];
}

/** What one source was last published as in one knowledge base (`/published-as`). */
export interface KnowledgePublishedIn {
  space_id: string;
  folder: string;
  name: string | null;
  entries: KnowledgeEntry[];
}

/** What a publish reads, as the server takes it: a Drive item by its space ref and path, or a thread. */
export type KnowledgeSourceIn =
  /** `entry_id` is the item picked: published from where it is now, refused once it is gone. */
  | { kind: 'drive'; space: string; path: string; entry_id: string }
  | { kind: 'thread'; thread_id: string };

export interface PublishBody {
  /** Left out with `entry`: an update from the source the entry was last published from. */
  source?: KnowledgeSourceIn;
  title?: string;
  summary?: string;
  /** What changed, for an update. */
  note?: string;
  /** An entry to publish an update of, by its id, in place of a new one. */
  entry?: string;
}

/**
 * What the publish dialog is opened on: a Drive item, or a thread, with
 * what it shows of it (a name) and what finds it among published entries
 * (its Drive entry id, or the thread).
 */
export type KnowledgeTarget =
  | { kind: 'drive'; space: string; path: string; entryId: string; name: string; entryKind: 'file' | 'folder' }
  /** A thread's name where the caller knows it; without one the server names the entry from the thread's title. */
  | { kind: 'thread'; threadId: string; name?: string };

export interface PublishResult {
  entry: KnowledgeEntry;
  /** A new entry, as against an update. */
  created: boolean;
}

/** The server's longest title, summary and note. */
export const KNOWLEDGE_TITLE_MAX = 200;
export const KNOWLEDGE_SUMMARY_MAX = 1000;
export const KNOWLEDGE_NOTE_MAX = 500;
