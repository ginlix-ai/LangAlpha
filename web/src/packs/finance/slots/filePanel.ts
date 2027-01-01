import { CandlestickChart } from 'lucide-react';
import { tabBody, type FilePanelPart } from '@/packs/slots/filePanel';
import { ChartTab } from '../chat/ChartTab';
import { chartTabKind, lastChartSymbol } from '../chat/chartTabKind';
import { CHART_TAB } from '../chat/chartTabName';
import { KeptFileTab } from '../orderRationale/KeptFileTab';
import { keptFileTabKind } from '../orderRationale/keptFileTabKind';
import { KEPT_FILE_TAB } from '../orderRationale/keptFileTabName';
import { PinAppOffer } from '../dashboards/PinAppOffer';
import { PinPageButton } from '../dashboards/PinPageButton';

const filePanel: FilePanelPart = {
  tabs: { [CHART_TAB]: chartTabKind, [KEPT_FILE_TAB]: keptFileTabKind },
  bodies: { [CHART_TAB]: tabBody(ChartTab), [KEPT_FILE_TAB]: tabBody(KeptFileTab) },
  launchers: [
    {
      key: 'chart',
      // The first of the live views, ahead of the browser.
      place: 'start',
      kind: CHART_TAB,
      labelKey: 'filePanel:chartTab',
      icon: CandlestickChart,
      ask: ({ workspaceId, persist }) => ({ symbol: lastChartSymbol(workspaceId, { persist }) }),
    },
  ],
  // The dashboard is a page or an app the owner pins from the panel.
  pageActions: [{ key: 'dashboard', Action: PinPageButton }],
  appActions: [{ key: 'dashboard', Offer: PinAppOffer }],
};

export default filePanel;
