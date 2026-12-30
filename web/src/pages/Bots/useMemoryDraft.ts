/**
 * The draft of a memory's text, whether a workspace's or one file of a bot's
 * own. The agent writes the same text as it works, so a draft is held apart
 * from the saved text until its save lands or the person drops it, and what
 * was saved since the draft was begun joins the draft before it can be saved
 * over.
 */
import { useState } from 'react';
import { apiErrorObject, apiErrorStatus } from '@/api/errors';
import { mergeLatest } from './mergeLatest';

/** The text as read, and when that was last changed. */
export interface MemoryRead {
  text: string;
  at: string | null;
}

type DraftError = 'moved' | 'changed' | 'gone' | 'tooLarge' | 'failed';

export function useMemoryDraft({ saved, source, save, reread }: {
  saved: MemoryRead;
  /** What the text was read from: a draft of another is left behind. Absent
   *  while nothing has been read. */
  source: string | undefined;
  /** Saves `text` over what was read at `at`, and resolves what is saved now. */
  save: (text: string, at: string | null) => Promise<MemoryRead>;
  /** What is saved now, asked again; null when it can't be read. */
  reread: () => Promise<MemoryRead | null>;
}) {
  const [heldDraft, setHeld] = useState<{ text: string; from: string; read: MemoryRead; opened: object } | null>(null);
  const [error, setError] = useState<DraftError | null>(null);
  const [saving, setSaving] = useState(false);
  const ours = heldDraft && heldDraft.from === source ? heldDraft : null;
  const read = ours?.read ?? saved;
  const draft = ours?.text ?? saved.text;

  const edit = (text: string) => {
    if (source) setHeld({ text, from: source, read, opened: ours?.opened ?? {} });
    setError(null);
  };

  // Read again and bring what was saved into the draft, for the person to look
  // over and save. A text since deleted leaves the draft whole.
  const takeChanges = async () => {
    const latest = await reread();
    if (!latest) {
      setError('failed');
      return;
    }
    const gone = !latest.text.trim();
    setHeld((h) => h && { ...h, text: gone ? h.text : mergeLatest(h.text, h.read.text, latest.text), read: latest });
    setError(gone ? 'gone' : 'changed');
  };

  const refused = async (err: unknown) => {
    const type = apiErrorObject(err)?.type;
    if (type === 'bot_moved') {
      setHeld(null);
      setError('moved');
    } else if (type === 'memory_changed') {
      await takeChanges();
    } else {
      setError(apiErrorStatus(err) === 413 ? 'tooLarge' : 'failed');
    }
  };

  const submit = () => {
    if (!source || saving) return;
    const sent = draft;
    const opened = ours?.opened;
    setError(null);
    setSaving(true);
    void save(sent, read.at)
      // Typed on while it saved: the rest of the draft begins from what was saved.
      // One opened since, after a Cancel, holds none of what was saved.
      .then((now) => setHeld((h) => {
        if (h?.opened !== opened) return h;
        return !h || h.text === sent ? null : { ...h, read: now };
      }), refused)
      .then(() => setSaving(false));
  };

  return {
    draft,
    /** A draft is open, changed yet or not. */
    held: !!ours,
    dirty: !!ours && ours.text !== saved.text,
    error,
    saving,
    /** Opens a draft of the text as it stands. */
    begin: () => edit(draft),
    edit,
    cancel: () => { setHeld(null); setError(null); },
    submit,
  };
}

export type MemoryDraft = ReturnType<typeof useMemoryDraft>;
