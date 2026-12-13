import { useEffect, useId, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { ListSkeleton } from '@/components/mcp/McpPrimitives';
import { Select } from '@/components/ui/select';
import { formatApiErrorDetail } from '@/api/errors';
import { useOrgCatalogDiff } from '@/hooks/useOrgCatalog';
import { cn } from '@/lib/utils';
import type { CatalogFileChange, CatalogItemDetail } from '@/types/orgCatalog';
import type { ComparePair } from './catalogText';

function Diff({ text }: { text: string }) {
  return (
    <pre className="org-diff">
      {text.split('\n').map((line, i) => (
        <span
          key={i}
          className={cn(
            'org-diff-line',
            line.startsWith('+') && !line.startsWith('+++') && 'is-add',
            line.startsWith('-') && !line.startsWith('---') && 'is-del',
            line.startsWith('@@') && 'is-hunk',
          )}
        >
          {line || ' '}
        </span>
      ))}
    </pre>
  );
}

// Bare literals, so the locale parity test sees every label.
const CHANGE_KEYS: Record<CatalogFileChange['change'], string> = {
  added: 'plugins:orgCatalog.compare.added',
  removed: 'plugins:orgCatalog.compare.removed',
  changed: 'plugins:orgCatalog.compare.changed',
};

function FileChange({ file }: { file: CatalogFileChange }) {
  const { t } = useTranslation();
  return (
    <details className="org-diff-file" open={file.change === 'changed' && !!file.diff}>
      <summary>
        <span className={cn('org-change', `is-${file.change}`)}>{t(CHANGE_KEYS[file.change])}</span>
        <code>{file.path}</code>
      </summary>
      {file.diff ? (
        <Diff text={file.diff} />
      ) : (
        <p className="pp-note">
          {file.binary ? t('plugins:orgCatalog.compare.binary') : t('plugins:orgCatalog.compare.tooLarge')}
        </p>
      )}
    </details>
  );
}

/** Two versions side by side: what was added, removed or changed between them, file by file. */
export function VersionCompare({
  item,
  pair,
  onChange,
}: {
  item: CatalogItemDetail;
  pair: ComparePair;
  onChange: (pair: ComparePair) => void;
}) {
  const { t } = useTranslation();
  const fromId = useId();
  const toId = useId();
  const ref = useRef<HTMLDivElement>(null);
  // Opened from a version far down the list: bring the comparison into view.
  useEffect(() => {
    const still = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
    ref.current?.scrollIntoView?.({ block: 'nearest', behavior: still ? 'auto' : 'smooth' });
  }, []);
  const diff = useOrgCatalogDiff(item.item_id, pair.from === pair.to ? null : pair);
  const options = item.versions.map((v) => (
    <option key={v.version} value={v.version}>
      {v.live
        ? t('plugins:orgCatalog.compare.optionLive', { v: v.version })
        : v.draft
          ? t('plugins:orgCatalog.compare.optionDraft', { v: v.version })
          : `v${v.version}`}
    </option>
  ));

  let body: React.ReactNode;
  if (pair.from === pair.to) body = <p className="pp-note">{t('plugins:orgCatalog.compare.same')}</p>;
  else if (diff.isLoading) body = <ListSkeleton rows={2} />;
  else if (diff.isError) body = <p className="pp-note">{formatApiErrorDetail(diff.error, t)}</p>;
  else if (diff.data && diff.data.length === 0) body = <p className="pp-note">{t('plugins:orgCatalog.compare.none')}</p>;
  else body = diff.data?.map((file) => <FileChange key={file.path} file={file} />);

  return (
    <div ref={ref} className="org-compare">
      <div className="org-compare-pick">
        <label htmlFor={fromId}>{t('plugins:orgCatalog.compare.from')}</label>
        <Select
          id={fromId}
          className="org-compare-select"
          value={pair.from}
          onChange={(e) => onChange({ ...pair, from: Number(e.target.value) })}
        >
          {options}
        </Select>
        <label htmlFor={toId}>{t('plugins:orgCatalog.compare.to')}</label>
        <Select
          id={toId}
          className="org-compare-select"
          value={pair.to}
          onChange={(e) => onChange({ ...pair, to: Number(e.target.value) })}
        >
          {options}
        </Select>
      </div>
      {body}
    </div>
  );
}
