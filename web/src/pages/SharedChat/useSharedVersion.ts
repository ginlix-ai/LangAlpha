import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from '@/components/ui/use-toast';
import { bodyMode } from '../ChatAgent/components/filePanel/fileBody';
import { buildServeUrl, versionPrefix } from '../ChatAgent/components/viewers/html/wsfilesUrl';
import { downloadServedFile, type SharedPublicFileMetadata } from './api';

/** The version a link's readers see, as whatever shows it needs it: whether it is a page, where its files are, and its download. */
export function useSharedVersion(metadata: SharedPublicFileMetadata, onStale: () => void) {
  const { t } = useTranslation();
  const { name, path, seq, frame_base: base } = metadata;
  const prefix = versionPrefix(base, seq);
  const [downloading, setDownloading] = useState(false);
  const download = () => {
    setDownloading(true);
    downloadServedFile(buildServeUrl(prefix, path), name)
      .catch((err: unknown) => {
        console.error('[useSharedVersion] Download failed:', err);
        toast({ description: t('filePanel:downloadFailed'), variant: 'destructive' });
        // Most likely the version ended under the reader.
        onStale();
      })
      .finally(() => setDownloading(false));
  };
  return { isHtml: bodyMode(path) === 'html', prefix, downloading, download };
}

export type SharedVersionState = ReturnType<typeof useSharedVersion>;
