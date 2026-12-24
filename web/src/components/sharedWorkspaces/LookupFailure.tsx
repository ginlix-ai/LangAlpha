import { useTranslation } from 'react-i18next';

export function LookupFailure({ message, busy, retry }: {
  message: string;
  busy: boolean;
  retry: () => void;
}) {
  const { t } = useTranslation();
  return (
    <div role="status" className="flex items-center justify-between gap-2 text-xs text-(--color-text-secondary)">
      <span>{message}</span>
      <button type="button" className="tap-target shrink-0 font-medium underline underline-offset-2" disabled={busy} onClick={retry}>
        {t('common.retry')}
      </button>
    </div>
  );
}
