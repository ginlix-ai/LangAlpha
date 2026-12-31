import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';

export function ListError({
  children,
  onRetry,
}: {
  children: ReactNode;
  /** A load that failed is usually worth one more try, offered where it is read. */
  onRetry?: () => void;
}) {
  const { t } = useTranslation();
  return (
    <div
      className="text-xs p-2 rounded"
      style={{ backgroundColor: 'var(--color-bg-card)', color: 'var(--color-loss)' }}
    >
      {children}
      {onRetry && (
        <>
          {' '}
          <button type="button" onClick={onRetry} className="underline underline-offset-2">
            {t('common.retry')}
          </button>
        </>
      )}
    </div>
  );
}
