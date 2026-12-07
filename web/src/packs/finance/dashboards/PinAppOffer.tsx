import type { ReactNode } from 'react';
import { House } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { DropdownMenuItem } from '@/components/ui/dropdown-menu';
import { usePinAppAsDashboard } from '@/lib/dashboards';
import type { AppActionFaces, AppView } from '@/packs/slots/filePanel';
import { PinDashboardButton } from './PinDashboardButton';

/** Set a running app's link as the dashboard, from its card's menu or the panel's crumb row. */
export function PinAppOffer({ app, children }: { app: AppView; children: (faces: AppActionFaces) => ReactNode }): ReactNode {
  const { t } = useTranslation();
  const { link, title, path, workspaceId, threadId } = app;
  const { pinned, pinIt } = usePinAppAsDashboard(link, title, path, { workspaceId, threadId });
  return children({
    menuItem: (
      <DropdownMenuItem disabled={!link || pinned} onSelect={pinIt}>
        <House className="h-3.5 w-3.5" />
        {pinned ? t('customDashboard:isDashboard') : t('customDashboard:setAsDashboard')}
      </DropdownMenuItem>
    ),
    button: <PinDashboardButton pinned={pinned} onClick={pinIt} disabled={!link} />,
  });
}
