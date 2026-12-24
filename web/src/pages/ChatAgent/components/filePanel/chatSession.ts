import type { TabPlace } from '../chatView/transcriptFollow';

/** Owned by an ephemeral tab. Only its mounted body edits these values.
 * A null draft means closed, an empty string means open and still blank. */
export function createChatSession() {
  let place: TabPlace | null = null;
  let draft: string | null = null;
  return {
    readPlace: () => place,
    savePlace: (next: TabPlace) => { place = next; },
    readDraft: () => draft,
    saveDraft: (next: string | null) => { draft = next; },
  };
}

export type ChatSession = ReturnType<typeof createChatSession>;
