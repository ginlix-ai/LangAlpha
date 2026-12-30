import type { KeyboardEvent } from 'react';
import { ArrowUpLeft } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';

/**
 * What a key does to the suggestion on show. Tab or Right Arrow puts it in the
 * box and Escape waves it off, each only bare: Shift+Tab still leaves the
 * field, and so does Tab once the suggestion is waved off.
 */
export function suggestionKeyAction(e: KeyboardEvent): 'accept' | 'dismiss' | null {
  if (e.shiftKey || e.metaKey || e.ctrlKey || e.altKey) return null;
  if (e.key === 'Tab' || e.key === 'ArrowRight') return 'accept';
  return e.key === 'Escape' ? 'dismiss' : null;
}

/** A predicted next message, where the placeholder goes. The words let a press
 *  through to the field; the key at their end is the way to take it by touch. */
export function ComposerSuggestion({ id, text, onAccept, className }: {
  id: string;
  text: string;
  onAccept: () => void;
  className?: string;
}) {
  const { t } = useTranslation();
  return (
    <div className={cn('composer-suggestion', className)}>
      <span id={id} className="composer-suggestion-text">{text}</span>
      <button
        type="button"
        className="composer-suggestion-key tap-target"
        // The field keeps its focus, so the caret is where the words land.
        onMouseDown={(e) => e.preventDefault()}
        onClick={onAccept}
        tabIndex={-1}
        aria-label={t('chatView:chat.composer.useSuggestion')}
        title={t('chatView:chat.composer.useSuggestion')}
      >
        <kbd aria-hidden className="pointer-coarse:hidden">tab</kbd>
        <ArrowUpLeft aria-hidden className="hidden h-4 w-4 pointer-coarse:block" />
      </button>
    </div>
  );
}
