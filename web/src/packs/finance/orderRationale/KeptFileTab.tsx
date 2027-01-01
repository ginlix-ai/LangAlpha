import type { PackTabProps } from '@/packs/slots/filePanel';
import { KeptFileBar, KeptFileView } from './KeptFileView';
import { keptFileId, type KeptFile } from './keptFiles';

export function KeptFileTab({ spec, workspaceId }: PackTabProps<KeptFile>) {
  return (
    <div className="flex h-full min-h-0 min-w-0 flex-col" data-testid="kept-file-tab">
      <KeptFileBar kept={spec} workspaceId={workspaceId} />
      <div className="relative flex min-h-0 flex-1 flex-col overflow-auto">
        <KeptFileView key={keptFileId(spec)} kept={spec} />
      </div>
    </div>
  );
}
