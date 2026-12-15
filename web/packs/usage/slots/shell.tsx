import { ChartColumn } from 'lucide-react';
import type { ShellPart } from '@/packs/slots/shell';

/** Usage opens from the account menu, where a hosted build lists its account portal's usage page. */
const shell: ShellPart = {
  accountMenu: [{ id: 'usage', to: '/settings?tab=usage', icon: ChartColumn, labelKey: 'sidebar.usage' }],
};

export default shell;
