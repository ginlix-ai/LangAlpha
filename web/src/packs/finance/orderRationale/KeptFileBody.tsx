/** A kept copy drawn by the viewer its name picks, read only. */
import type { ReactNode } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { apiErrorStatus } from '@/api/errors';
import { DriveLoading } from '@/pages/Drive/components/DriveLoading';
import { HeldFilePage, HeldFileViewer } from '@/pages/ChatAgent/components/filePanel/HeldFileViewer';
import { heldFileMode } from '@/pages/ChatAgent/components/filePanel/heldFile';
import { keptBodyQuery, keptFileId, useKeptDownload, type KeptFile } from './keptFiles';

export default function KeptFileBody({ kept }: { kept: KeptFile }): ReactNode {
  const { t } = useTranslation();
  const qc = useQueryClient();
  const { file } = kept;
  const mode = heldFileMode(file);
  const { save } = useKeptDownload(kept);
  const read = useQuery({ ...keptBodyQuery(qc, kept), enabled: mode !== 'none' });
  if (mode !== 'none' && read.isPending) return <DriveLoading />;
  // Its place was shared with the reader and is not now: nothing to try again, and nothing to download.
  if (apiErrorStatus(read.error) === 403) {
    return <p className="px-6 py-12 text-center text-sm text-(--color-text-secondary)">{t('orders:rationale.noAccess')}</p>;
  }
  if (mode === 'html' && read.data?.content != null) return <HeldFilePage name={file.name} doc={read.data.content} />;
  return (
    <HeldFileViewer
      file={file}
      scope={`kept:${keptFileId(kept)}`}
      body={read.data ?? null}
      failure={read.error}
      onRetry={() => void read.refetch()}
      onDownload={() => void save()}
    />
  );
}
