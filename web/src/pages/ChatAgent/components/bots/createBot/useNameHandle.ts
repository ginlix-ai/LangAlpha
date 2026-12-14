/**
 * The New bot dialog's name and handle. Until the person writes a handle it
 * follows the name: a suggested name's own handle (the server checked it is
 * free), else one made from the name.
 */
import { useState } from 'react';
import { BOT_NAME_MAX } from '@/lib/bots';
import { followingHandle } from './draft';
import type { BotNameSuggestion } from '@/types/bots';

interface NameHandle {
  name: string;
  handle: string;
  /** The person wrote the handle, so it no longer follows the name. */
  owned: boolean;
  /** Why the server refused the handle. */
  error: string | null;
}

/** `seen`: every name suggested so far, newest last. */
export function useNameHandle(seen: readonly BotNameSuggestion[]) {
  const [state, setState] = useState<NameHandle>({ name: '', handle: '', owned: false, error: null });
  const following = (name: string) => followingHandle(name, [...seen].reverse());

  return {
    ...state,
    /** A suggestion's name and handle, or empty fields for none. */
    fill: (s: BotNameSuggestion | undefined) => setState({ name: s?.name ?? '', handle: s?.handle ?? '', owned: false, error: null }),
    changeName: (value: string) => {
      const name = value.slice(0, BOT_NAME_MAX);
      setState((prev) => (prev.owned ? { ...prev, name } : { ...prev, name, handle: following(name), error: null }));
    },
    /** A handle as typed (`HandleInput` hands it on so). */
    changeHandle: (handle: string) => {
      // Cleared, it follows the name again: from the next change to the
      // name, or when the field is left empty. Not at once, or clearing the
      // field to write a new handle would put the old one back under the
      // cursor.
      setState((prev) => ({ ...prev, handle, owned: handle !== '', error: null }));
    },
    leaveHandle: () => setState((prev) => (prev.handle ? prev : { ...prev, handle: following(prev.name) })),
    refuseHandle: (error: string | null) => setState((prev) => ({ ...prev, error })),
  };
}
