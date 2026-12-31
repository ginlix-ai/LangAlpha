/**
 * The new bot's look: at the top of the name step beside what it is for, and the studio on a page of
 * its own in the dialog, so opening it swaps the dialog's body instead of
 * growing it. Create stores the look shown.
 */
import { useEffect, useRef, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronRight } from 'lucide-react';
import { BotStudio } from '@/components/botCharacter/BotStudio';
import { cn } from '@/lib/utils';
import { BotAvatar } from '../BotAvatar';
import { QUIET_CONTROL } from './layout';
import type { NewBotLookState } from './lookState';
import { SubPage } from './SubPage';

export function NewBotLook({ look, name, disabled, onEdit, focusEdit, children }: {
  look: NewBotLookState;
  name: string;
  disabled?: boolean;
  onEdit: () => void;
  /** Back from the look page: the button that opened it takes focus again. */
  focusEdit?: boolean;
  /** What it is for, said beside its face. */
  children: ReactNode;
}) {
  const { t } = useTranslation();
  const editRef = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    if (focusEdit) editRef.current?.focus();
  }, [focusEdit]);
  return (
    <div className="flex items-center gap-4">
      <BotAvatar name={name || '?'} look={look.shown} size={64} />
      <div className="flex min-w-0 flex-1 flex-col items-start gap-1.5">
        {children}
        <button
          ref={editRef}
          type="button"
          disabled={disabled}
          onClick={onEdit}
          className={cn(QUIET_CONTROL, 'gap-0.5')}
          style={{ color: 'var(--color-text-secondary)' }}
        >
          {t('bots:create.changeLook')}
          <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
        </button>
      </div>
    </div>
  );
}

/** The look page: the studio, Done keeping what it shows. */
export function NewBotLookPage({ look, name, onCancel, onDone }: {
  look: NewBotLookState;
  name: string;
  onCancel: () => void;
  onDone: () => void;
}) {
  const { t } = useTranslation();
  return (
    <SubPage title={t('bots:create.lookFor', { name: name || '?' })} onCancel={onCancel} onDone={onDone}>
      <BotStudio look={look.shown} name={name || '?'} onChange={look.change} previewSize={120} />
    </SubPage>
  );
}
