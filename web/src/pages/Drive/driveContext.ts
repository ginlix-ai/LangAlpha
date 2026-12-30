import type React from 'react';
import { createContext, use } from 'react';
import type { SharedFileRef } from '@/api/sharedWithMe';
import type { DriveLocation } from '@/lib/driveLinks';
import type { DriveEntry } from '@/types/drive';
import type { SpaceInView } from './driveSpaces';
import type { DriveActions } from './useDriveActions';

/** Where the Drive is shown: its own page, or a tab of the chat's panel. */
export type DriveHost = 'page' | 'panel';

/** What the list shows: the space's files by folder, its memos, or the files others shared with the person. */
export type DriveListView = 'files' | 'memos' | 'shared';

/** A folder or file the view is held to, such as a knowledge base entry, and the name its crumbs start with. */
export interface DriveWithin {
  path: string;
  name: string;
}

export interface DriveContextValue {
  /** The space in view: `here.ref` addresses it, the rest says what the page names and offers by it. */
  here: SpaceInView;
  actions: DriveActions;
  /** Goes to a place on the page; leaving a file with unsaved edits asks first. */
  go: (next: DriveLocation, opts?: { replace?: boolean }) => void;
  /**
   * Leaves the open file for where it was opened from: the memo list when it
   * was opened from there, else its folder.
   */
  back: () => void;
  backTo: 'memos' | 'shared' | 'folder';
  /** Shows another of the list's views; an open file of the space stays open beside its files and memos. */
  showView: (view: DriveListView) => void;
  /** Opens an app address: a Drive place in this view, any other in the app. */
  openRoute: (route: string, opts?: { replace?: boolean }) => void;
  /** Opens an entry: a folder in the list, a file beside it. */
  open: (entry: DriveEntry) => void;
  /** Moves an entry to the trash, leaving the open file when it went with it. */
  trash: (entry: DriveEntry) => void;
  /** Closes the editor, asking first when it holds unsaved text; `then` runs once it is closed. */
  leaveEditor: (then?: () => void) => void;
  host: DriveHost;
  /** An action of the host's in each pane's header, such as leaving the panel for the page. */
  pageAction?: React.ReactNode;
  /** The open file's header names the folders it sits in, each a way back to it. */
  fileCrumbs: boolean;
  /**
   * The place the view is held to: its crumbs start there, and the space's
   * title, views, trash and usage are left out, as they are the space's and
   * not the place's. Absent, the view is the whole space.
   */
  within?: DriveWithin;
  ask: {
    rename: (entry: DriveEntry) => void;
    /** Asks where to move an entry: a folder in this space or, with several, in another. */
    move: (entry: DriveEntry) => void;
    /** Asks where to put a copy of an entry, in any space. */
    copy: (entry: DriveEntry) => void;
    newFolder: (dir: string) => void;
    /** Marks a file as a memo, changes a memo's details, or takes the mark off. */
    memo: (entry: DriveEntry, kind: 'mark' | 'edit' | 'unmark') => void;
    /** Opens a file's link: who it opens to, what goes with it, and its versions. */
    share: (entry: DriveEntry) => void;
    /** Publishes a file, folder or memo to a knowledge base, or an update of what it was published as. */
    publish: (entry: DriveEntry) => void;
    /** Asks where to save a copy of a file shared by link. */
    saveShared: (file: SharedFileRef) => void;
  };
}

export const DriveContext = createContext<DriveContextValue | null>(null);

export function useDriveContext(): DriveContextValue {
  const value = use(DriveContext);
  if (!value) throw new Error('useDriveContext outside DriveProvider');
  return value;
}
