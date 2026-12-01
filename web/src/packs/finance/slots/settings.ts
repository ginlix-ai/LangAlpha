import { InvestingProfilePanel } from '@/pages/Settings/panels/InvestingProfilePanel';
import { TradingPermissionSection } from '@/pages/Settings/panels/TradingPermissionSection';
import type { SettingsPart } from '@/packs/slots/settings';

const settings: SettingsPart = {
  panels: {
    preferences: InvestingProfilePanel,
    trading: TradingPermissionSection,
  },
};

export default settings;
