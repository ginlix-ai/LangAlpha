import { useId } from 'react';
import { ModalShell } from '@/components/ui/ModalShell';
import { KeptFileHeader, KeptFileView } from './KeptFileView';
import type { KeptFile } from './keptFiles';

/** A kept file over the page, where there is no side panel to open it in. */
export function KeptFileDialog({ kept, onClose }: { kept: KeptFile; onClose: () => void }) {
  const labelId = useId();
  return (
    <ModalShell
      labelId={labelId}
      onClose={onClose}
      anchor="side"
      density="page"
      header={<KeptFileHeader kept={kept} labelId={labelId} />}
    >
      <KeptFileView kept={kept} />
    </ModalShell>
  );
}
