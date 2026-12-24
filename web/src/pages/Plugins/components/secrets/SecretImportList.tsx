import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { TriangleAlert } from 'lucide-react';
import { useLocale } from '@/hooks/useLocale';
import { formatUnitList } from '@/lib/format';
import type { SecretImportCandidate, SecretImportSkipped } from '@/api/vaultImport';

/** Words for the skip reasons this build knows; the server may send others. */
const REASON_KEY: Partial<Record<string, string>> = {
  invalid_name: 'vault:import.reason.invalidName',
  no_value: 'vault:import.reason.noValue',
  too_long: 'vault:import.reason.tooLong',
  null_byte: 'vault:import.reason.nullByte',
  not_in_file: 'vault:import.reason.notInFile',
  unparsed: 'vault:import.reason.unparsed',
  reserved_name: 'vault:import.reason.reservedName',
  already_saved: 'vault:import.reason.alreadySaved',
};

/**
 * "X (no value)": a reason this build has no words for shows as sent. A line
 * that holds no valid name comes named `line N`, and a capped list ends in an
 * `omitted` entry named `N more`; both are put in the user's language, since
 * no variable name has a space in it.
 */
function skippedItem(t: TFunction, { name, reason }: SecretImportSkipped): string {
  if (reason === 'omitted') {
    const more = /^(\d+) more$/.exec(name);
    return more ? t('vault:import.more', { count: Number(more[1]) }) : name;
  }
  const line = /^line (\d+)$/.exec(name);
  const shown = line ? t('vault:import.line', { line: line[1] }) : name;
  const key = REASON_KEY[reason];
  return t('vault:import.skippedItem', { name: shown, reason: key ? t(key) : reason });
}

/** "Not imported: X (no value), Y (invalid name)"; nothing when every line was taken. */
export function SkippedLine({ skipped }: { skipped: readonly SecretImportSkipped[] }) {
  const { t } = useTranslation();
  const locale = useLocale();
  if (skipped.length === 0) return null;
  return (
    <p data-testid="secret-import-skipped" className="text-xs leading-relaxed break-words" style={{ color: 'var(--color-text-tertiary)' }}>
      {t('vault:import.notImported', { list: formatUnitList(skipped.map((s) => skippedItem(t, s)), locale) })}
    </p>
  );
}

interface Selection {
  selected: ReadonlySet<string>;
  onToggle: (name: string, on: boolean) => void;
  disabled?: boolean;
}

function Names({ names, selection }: { names: readonly SecretImportCandidate[]; selection?: Selection }) {
  return (
    <ul className="space-y-0.5">
      {names.map(({ name }) => (
        <li key={name} className="font-mono text-sm break-all" style={{ color: 'var(--color-text-primary)' }}>
          {selection ? (
            // A whole row is the target, a finger's height under a coarse
            // pointer: rows sit 2px apart, too close for a tap-target box.
            <label className="flex cursor-pointer items-center gap-2 py-0.5 pointer-coarse:min-h-11">
              <input
                type="checkbox"
                className="shrink-0"
                checked={selection.selected.has(name)}
                disabled={selection.disabled}
                onChange={(e) => selection.onToggle(name, e.target.checked)}
              />
              <span className="min-w-0">{name}</span>
            </label>
          ) : (
            name
          )}
        </li>
      ))}
    </ul>
  );
}

/**
 * The names a `.env` import writes, never their values: first those that
 * replace a saved value, under a warning, since swapping a key the user relies
 * on for another is what this list is there to catch; then the new ones; then
 * the lines left out. It scrolls inside its dialog rather than growing it.
 * With `selection`, each name takes a checkbox.
 */
export function SecretImportList({
  secrets,
  skipped,
  selection,
}: {
  secrets: readonly SecretImportCandidate[];
  skipped: readonly SecretImportSkipped[];
  selection?: Selection;
}) {
  const { t } = useTranslation();
  const id = useId();
  const replacing = secrets.filter((s) => s.exists);
  const adding = secrets.filter((s) => !s.exists);

  return (
    <div className="grid gap-3">
      {secrets.length > 0 && (
        <div
          data-testid="secret-import-list"
          className="grid max-h-64 gap-3 overflow-y-auto rounded-lg px-3 py-2.5"
          style={{ border: '1px solid var(--color-border-muted)' }}
        >
          {replacing.length > 0 && (
            <section data-testid="secret-import-replacing" aria-labelledby={`${id}-replacing`} className="grid gap-1">
              <p
                id={`${id}-replacing`}
                className="flex items-center gap-1.5 text-xs font-medium"
                style={{ color: 'var(--color-warning)' }}
              >
                <TriangleAlert className="h-3.5 w-3.5 shrink-0" aria-hidden />
                {t('vault:import.replaces')}
              </p>
              <Names names={replacing} selection={selection} />
            </section>
          )}
          {adding.length > 0 && (
            <section data-testid="secret-import-new" aria-labelledby={`${id}-new`} className="grid gap-1">
              <p id={`${id}-new`} className="text-xs font-medium" style={{ color: 'var(--color-text-tertiary)' }}>
                {t('vault:import.new')}
              </p>
              <Names names={adding} selection={selection} />
            </section>
          )}
        </div>
      )}
      <SkippedLine skipped={skipped} />
    </div>
  );
}
