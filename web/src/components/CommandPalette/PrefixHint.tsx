import { useTranslation } from 'react-i18next';
import { prefixLabel } from './labels';
import { useNow } from '@/hooks/useNow';
import { useServerPacks } from '@/hooks/useServerPacks';
import { localDateStr } from '@/lib/utils';
import { KINDS, PREFIXES, kindOffered } from './prefixes';

/**
 * The prefixes that narrow the search, said under an empty field. Text, not
 * a row: it takes no selection, so Enter never lands on it. `after:` and
 * `before:` are shown with whole dates, so the two read alike, and `after:7d`
 * apart from them with what it means.
 */
export function PrefixHint() {
  const { t } = useTranslation();
  const offered = useServerPacks();
  const today = new Date(useNow());
  const weekAgo = new Date(today.getFullYear(), today.getMonth(), today.getDate() - 7);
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
        <kbd>after:{localDateStr(weekAgo)}</kbd>
        <kbd>before:{localDateStr(today)}</kbd>
        {t('commandPalette:palette.prefixes.dates')}
      </span>
      <span>
        <kbd>after:7d</kbd>
        {t('commandPalette:palette.prefixes.lastWeek')}
      </span>
    </p>
  );
}
