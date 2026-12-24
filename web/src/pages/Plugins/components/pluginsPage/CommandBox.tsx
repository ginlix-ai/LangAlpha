import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Check, Pencil, X } from 'lucide-react';
import { isImeComposing } from '@/lib/ime';

/** The command that runs the skill, edited in place: Enter saves, Esc
 *  cancels, and an empty box resets it to the skill's name. */
export function CommandBox({
  command,
  startEditing,
  saving,
  onSave,
}: {
  command: string;
  startEditing: boolean;
  saving: boolean;
  onSave: (command: string | null) => void;
}) {
  const { t } = useTranslation();
  const [editing, setEditing] = useState(startEditing);
  const [value, setValue] = useState(command);
  const inputRef = useRef<HTMLInputElement>(null);

  // Opened from a cell's menu, the menu hands focus back to its trigger as it
  // closes, after this box mounted; take it back once that has happened.
  useEffect(() => {
    if (!startEditing) return;
    const id = window.setTimeout(() => inputRef.current?.focus(), 60);
    return () => window.clearTimeout(id);
  }, [startEditing]);

  function save() {
    const next = value.trim().replace(/^\/+/, '').trim();
    setEditing(false);
    if (next !== command) onSave(next || null);
  }

  function cancel() {
    setValue(command);
    setEditing(false);
  }

  if (!editing) {
    return (
      <>
        <div className="pp-cmdbox">
          <span>/{command}</span>
          <button
            type="button"
            onClick={() => setEditing(true)}
            disabled={saving}
            aria-label={t('plugins:skillsPage.commandEdit')}
            title={t('plugins:skillsPage.commandEdit')}
          >
            <Pencil className="h-3.5 w-3.5" />
          </button>
        </div>
        <p className="pp-note">{t('plugins:skillsPage.commandNote')}</p>
      </>
    );
  }
  return (
    <>
      <div className="pp-cmdbox owns-its-edge">
        <span aria-hidden className="pp-cmd-slash">/</span>
        <input
          ref={inputRef}
          autoFocus
          value={value}
          onChange={(e) => setValue(e.target.value)}
          onKeyDown={(e) => {
            // A key that commits or drops an IME candidate edits the name.
            if (isImeComposing(e)) return;
            if (e.key === 'Enter') save();
            else if (e.key === 'Escape') {
              e.stopPropagation();
              cancel();
            }
          }}
          spellCheck={false}
          aria-label={t('plugins:skills.commandInputAria')}
        />
        <button type="button" onClick={save} aria-label={t('common.save')} title={t('common.save')}>
          <Check className="h-3.5 w-3.5" />
        </button>
        <button type="button" onClick={cancel} aria-label={t('common.cancel')} title={t('common.cancel')}>
          <X className="h-3.5 w-3.5" />
        </button>
      </div>
      <p className="pp-note">{t('plugins:skillsPage.commandResetNote')}</p>
    </>
  );
}
