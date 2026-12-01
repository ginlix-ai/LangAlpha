import { CandlestickChart, PieChart } from 'lucide-react';
import { TRADING_PERMISSION_ANCHOR } from '@/lib/tradingPermission';
import type { PackSetting, SettingsMetaPart } from '@/packs/slots/settings';

/** The rows the investing profile and trading permission panels draw, with the words the search finds them by. */
export const FINANCE_SETTINGS = {
  investingAnswers: {
    section: 'preferences', anchor: 'investing-profile', labelKey: 'settings:investingAnswers', descKey: 'settings:preferencesDesc',
    place: { after: 'logout' },
  },
  resetPreferences: {
    section: 'preferences', anchor: 'reset-preferences', labelKey: 'settings:resetPreferences', descKey: 'settings:resetPreferencesDesc',
    place: { after: 'investingAnswers' },
  },
  tradingPermission: {
    section: 'trading', anchor: TRADING_PERMISSION_ANCHOR, labelKey: 'settings:tradingPermission.title', descKey: 'settings:tradingPermission.desc',
    place: { after: 'connectedApps' },
  },
} satisfies Record<string, PackSetting>;

const settingsMeta: SettingsMetaPart = {
  sections: {
    // Keyed `preferences`, as links to the investing profile always have been.
    preferences: {
      labelKey: 'settings:section.preferences', descKey: 'settings:definition.preferences', icon: PieChart,
      group: 'account', place: { after: 'account' }, portalAnchor: true,
    },
    trading: {
      labelKey: 'settings:section.trading', descKey: 'settings:definition.trading', icon: CandlestickChart,
      group: 'agent', place: 'end',
    },
  },
  settings: FINANCE_SETTINGS,
};

export default settingsMeta;
