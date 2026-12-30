/** Under a message that waited for its computer and was never sent. */
import { useTranslation } from 'react-i18next';
import { WifiOff } from 'lucide-react';

export function NotSentChip({ onSendAgain }: { onSendAgain: () => void }) {
  const { t } = useTranslation();
  return (
    <div className="mt-1 inline-flex flex-wrap items-center gap-x-1.5 self-start text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
      <WifiOff className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
      {/* Unnamed: the workspace may be on another computer by now. */}
      <span>{t('chatView:computerWait.notSent')}</span>
      <button
        type="button"
        className="tap-target ml-1 cursor-pointer underline-offset-2 hover:underline"
        style={{ color: 'var(--color-text-secondary)' }}
        onClick={onSendAgain}
      >
        {t('chatView:chat.computerUnreachable.sendAgain')}
      </button>
    </div>
  );
}
