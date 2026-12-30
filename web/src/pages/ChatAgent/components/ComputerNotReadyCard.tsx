/**
 * A turn whose machine answered but could not be set up to run it: which one,
 * and the server's sentence saying why and what its owner can do. The latest
 * reply's card offers to try again, and to carry the workspace on from its
 * backup on a cloud computer where that is the machine it is on.
 */
import { CircleAlert } from 'lucide-react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { NoticePanel } from '@/components/ui/notice-panel';
import type { StructuredError } from '@/utils/rateLimitError';

import { notReadyTitle } from '../utils/computerAway';
import { useCloudRestore } from './chatView/useCloudRestore';
import { useFailedMachine } from './useFailedMachine';

export function ComputerNotReadyCard({ err, onRetry }: { err: StructuredError; onRetry?: () => void }) {
  const { t } = useTranslation();
  const { workspaceId, own, machine } = useFailedMachine(err);
  const cloud = useCloudRestore(workspaceId, !!onRetry && own);
  return (
    <>
      <NoticePanel
        role="status"
        icon={CircleAlert}
        tone="danger"
        title={notReadyTitle(t, machine)}
        actions={onRetry && (
          <>
            <Button size="sm" className="tap-target" onClick={onRetry}>{t('computers:thisMac.tryAgain')}</Button>
            {cloud.open && (
              <Button size="sm" variant="outline" className="tap-target" onClick={cloud.open}>{t('chatView:computerWait.useCloud')}</Button>
            )}
          </>
        )}
      >
        {err.message}
      </NoticePanel>
      {cloud.dialog}
    </>
  );
}
