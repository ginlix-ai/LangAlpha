import { Suspense, useState } from 'react';
import { Copy } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import type { SharedFileRef } from '@/api/sharedWithMe';
import { SaveSharedCopy } from '@/pages/Drive/LazySaveSharedCopy';
import { ShareTopBarAction } from './ShareTopBar';

/** "Save a copy" over a file shown at `/shared/<code>`, as the Drive's own pane offers it. */
export default function SaveCopyAction({ code, name }: SharedFileRef) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const [asking, setAsking] = useState(false);
  return (
    <>
      <ShareTopBarAction icon={Copy} label={t('drive:saveShared.submit')} onClick={() => setAsking(true)} />
      {asking && (
        <Suspense fallback={null}>
          <SaveSharedCopy code={code} name={name} onClose={() => setAsking(false)} onOpen={(route) => void navigate(route)} />
        </Suspense>
      )}
    </>
  );
}
