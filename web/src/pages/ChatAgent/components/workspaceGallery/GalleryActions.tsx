import { Plus, Users } from 'lucide-react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

interface GalleryActionsProps {
  onNewWorkspace: () => void;
  onNewSharedWorkspace?: () => void;
  /** Fill the row below the title on phones. */
  stacked?: boolean;
}

/** Keep both creation paths in reach even when the shared list is below the fold. */
export function GalleryActions({ onNewWorkspace, onNewSharedWorkspace, stacked }: GalleryActionsProps) {
  const { t } = useTranslation();
  const personal = t(onNewSharedWorkspace ? 'workspaces:sharedWorkspace.newPersonal' : 'workspace.newWorkspace');
  const button = cn('gap-1.5 rounded-lg whitespace-nowrap', stacked ? 'w-full px-2' : 'px-4');
  return (
    <div className={cn('gap-2', stacked ? 'grid grid-flow-col auto-cols-fr' : 'flex')}>
      <Button size="sm" className={button} onClick={onNewWorkspace} aria-label={personal}>
        <Plus aria-hidden size={16} />
        {onNewSharedWorkspace ? (
          <>
            <span className="@min-[39rem]:hidden">{t('workspaces:sharedWorkspace.personal')}</span>
            <span className="hidden @min-[39rem]:inline">{personal}</span>
          </>
        ) : personal}
      </Button>
      {onNewSharedWorkspace && (
        <Button size="sm" variant="outline" className={button} onClick={onNewSharedWorkspace} aria-label={t('workspaces:sharedWorkspace.new')}>
          <Users aria-hidden size={16} className="hidden @min-[39rem]:block" />
          <Plus aria-hidden size={16} className="@min-[39rem]:hidden" />
          <span className="@min-[39rem]:hidden">{t('workspaces:sharedWorkspace.badge')}</span>
          <span className="hidden @min-[39rem]:inline">{t('workspaces:sharedWorkspace.new')}</span>
        </Button>
      )}
    </div>
  );
}

export default GalleryActions;
