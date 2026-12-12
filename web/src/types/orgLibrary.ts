import type { ShareAudience } from './api';

/** One item of the organization library: a snapshot of a skill a member
 *  installs into their own account. */
export interface LibraryItem {
  item_id: string;
  kind: 'skill';
  title: string;
  summary: string;
  publisher_name: string | null;
  /** The viewer published it, so may remove it. */
  mine: boolean;
  audience: ShareAudience;
  published_at: string;
  updated_at: string;
  /** The name a skill installs under. */
  skill_name: string;
  /** The viewer installed this skill from the library. */
  installed: boolean;
  /** The viewer's installed copy is older than the library's. */
  update_available: boolean;
}

export interface LibraryPage {
  items: LibraryItem[];
  next_cursor: string | null;
  /** Whether the viewer may publish; the organization may allow only its admins. */
  can_publish: boolean;
}

export interface PublishedLookup {
  item: LibraryItem | null;
  can_publish: boolean;
}
