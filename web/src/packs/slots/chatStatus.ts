import type { ComponentType } from 'react';
import type { ThreadStatus } from '@/pages/ChatAgent/components/chatView/threadStatus';
import type { Anchor } from '../types';

export interface StatusSectionProps {
  status: ThreadStatus;
  /** Something else is in the panel (work in any section, or a plan), so a
   *  section with nothing in it need not say so. */
  hasOther: boolean;
}

/** A section a pack adds to the Status panel, drawing nothing when it has nothing to show. */
export interface PackStatusSection {
  /** Its `data-status-section`, which a tray chip opens the panel at. */
  id: string;
  /** Next to a base section's id (`needs`, `plan`, `working`, `wakeups`, `done`) or an earlier pack's. */
  place: Anchor;
  Section: ComponentType<StatusSectionProps>;
}

/**
 * What a pack adds to the file panel's Status tab, from
 * `src/packs/<name>/slots/chatStatus.ts`. Apart from `chatView`, so a
 * section's code loads with the panel rather than with the chat.
 */
export interface ChatStatusPart {
  sections: readonly PackStatusSection[];
}
