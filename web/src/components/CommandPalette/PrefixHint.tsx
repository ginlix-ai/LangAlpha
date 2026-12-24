import { useTranslation } from 'react-i18next';
import { prefixLabel } from './labels';
import { useServerPacks } from '@/hooks/useServerPacks';
import { KINDS, PREFIXES, kindOffered } from './prefixes';

/**
 * The prefixes that narrow the search, said under an empty field. Text, not
 * a row: it takes no selection, so Enter never lands on it.
 */
export function PrefixHint() {
  const { t } = useTranslation();
  const offered = useServerPacks();
  return (
    <p className="command-palette-prefixes">
      <span className="sr-only">{t('commandPalette:palette.prefixes.label')}</span>
      {KINDS.filter((kind) => kindOffered(kind, offered)).map((kind) => (
        <span key={kind}>
          <kbd>{PREFIXES.get(kind)}</kbd>
          {prefixLabel(kind, t)}
        </span>
      ))}
      <span>
        <kbd>after:7d</kbd>
        <kbd>before:2026</kbd>
        {t('commandPalette:palette.prefixes.dates')}
      </span>
    </p>
  );
}
