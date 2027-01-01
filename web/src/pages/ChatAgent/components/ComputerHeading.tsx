/** A computer's name with its marks and, under it, what it is; the name becomes a field to rename it. */
import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';

import { toast } from '@/components/ui/use-toast';
import { useIsPresent } from '@/lib/framer';
import { isImeComposing } from '@/lib/ime';

import { COMPUTER_NAME_MAX, computerNameTakenMessage } from '../utils/computerName';

/**
 * Enter or blur saves; Escape backs out. A name another of the user's
 * computers has comes back to the field, saying so in place of the facts, or
 * to a toast once the details are leaving: Back and Close blur it, which saves.
 */
export function ComputerHeading({ name, editing, onEditing, onCommit, marks, children }: {
  name: string;
  editing: boolean;
  onEditing: (editing: boolean) => void;
  onCommit: (name: string) => Promise<void>;
  /** Beside the name. */
  marks: ReactNode;
  /** The facts under it. */
  children: ReactNode;
}) {
  const { t } = useTranslation();
  const refusalId = useId();
  // Null while it is the name it has.
  const [draft, setDraft] = useState<string | null>(null);
  // The server refused the draft as it stands; cleared by any edit.
  const [refused, setRefused] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  // Bumped by every save and every keystroke, so a refusal that lands after
  // the user typed another name does not put the refused one back over it.
  const request = useRef(0);
  // Whether the field can still say a refusal: the details fade out on Back
  // or Close while the rename those sent is still out.
  const present = useIsPresent();
  const shown = useRef(false);
  useEffect(() => {
    shown.current = present;
    return () => {
      shown.current = false;
    };
  }, [present]);

  useEffect(() => {
    if (!editing) return;
    inputRef.current?.focus();
    inputRef.current?.select();
  }, [editing]);

  const leave = () => {
    setDraft(null);
    setRefused(false);
    onEditing(false);
  };

  const save = () => {
    const next = (draft ?? name).trim();
    leave();
    if (!next || next === name) return;
    const ticket = ++request.current;
    // Any other refusal is told by the rename's own toast.
    onCommit(next).catch((err: unknown) => {
      const taken = computerNameTakenMessage(err, t);
      if (!taken || ticket !== request.current) return;
      if (!shown.current) {
        toast({ variant: 'destructive', title: t('computer.renameFailed', 'Could not rename computer'), description: taken });
        return;
      }
      setDraft(next);
      setRefused(true);
      onEditing(true);
    });
  };

  return (
    <div className="min-w-0 flex-1">
      <div className="flex flex-wrap items-center gap-2">
        {editing ? (
          <input
            ref={inputRef}
            className="computer-name-field"
            value={draft ?? name}
            maxLength={COMPUTER_NAME_MAX}
            aria-label={t('computers:computer.renameLabel', 'Computer name')}
            aria-invalid={refused || undefined}
            aria-describedby={refused ? refusalId : undefined}
            onChange={(e) => {
              request.current += 1;
              setDraft(e.target.value);
              setRefused(false);
            }}
            // Left with the refused name still standing, the field backs out.
            onBlur={refused ? leave : save}
            onKeyDown={(e) => {
              if (isImeComposing(e)) return;
              if (e.key === 'Enter') {
                e.preventDefault();
                // Enter on a refused name keeps the field and its reason.
                if (!refused) save();
              } else if (e.key === 'Escape') {
                // Claimed here so the dialog around it stays open.
                e.preventDefault();
                leave();
              }
            }}
          />
        ) : <h2>{name}</h2>}
        {marks}
      </div>
      {/* On one line, in the facts' place, so nothing below it moves. */}
      {refused
        ? <p id={refusalId} role="alert" className="computer-name-refusal">{t('computers:computer.renameTaken')}</p>
        : <div className="computer-summary-facts">{children}</div>}
    </div>
  );
}
