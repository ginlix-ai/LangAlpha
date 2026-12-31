import { CircleAlert } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { NoticePanel } from '@/components/ui/notice-panel';
import { apiErrorReason } from '@/pages/ChatAgent/utils/api';

/**
 * A list that could not load: which list, in the page's words, then the
 * server's reason if it gave one, and a retry. The client's own message was
 * all these lists used to show, and to someone who has keys stored
 * "Request failed with status code 500" says neither what failed nor what to do.
 */
export function LoadFailed({
  what,
  error,
  onRetry,
}: {
  what: string;
  error: unknown;
  onRetry: () => void;
}) {
  const { t } = useTranslation();
  return (
    <NoticePanel
      icon={CircleAlert}
      tone="danger"
      role="alert"
      title={what}
      actions={<Button onClick={onRetry}>{t('common.retry')}</Button>}
    >
      {apiErrorReason(error)}
    </NoticePanel>
  );
}
